# ruff: noqa: E402, E501
"""Test the ANWB Energie Account coordinator."""

import functools
import importlib
import sys
import urllib.parse
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
from aiohttp.client_exceptions import ClientResponseError

# Mock homeassistant modules to allow testing without core
sys.modules["homeassistant"] = MagicMock()
sys.modules["homeassistant.core"] = MagicMock()
sys.modules["homeassistant.exceptions"] = MagicMock()
sys.modules["homeassistant.config_entries"] = MagicMock()
sys.modules["homeassistant.components"] = MagicMock()
sys.modules["homeassistant.components.application_credentials"] = MagicMock()
sys.modules["homeassistant.helpers"] = MagicMock()
sys.modules["homeassistant.helpers.aiohttp_client"] = MagicMock()
sys.modules["homeassistant.helpers.config_entry_oauth2_flow"] = MagicMock()
sys.modules["homeassistant.helpers.storage"] = MagicMock()
sys.modules["homeassistant.util"] = MagicMock()
sys.modules["homeassistant.components.recorder"] = MagicMock()
sys.modules["homeassistant.components.recorder.models"] = MagicMock()
sys.modules["homeassistant.components.recorder.statistics"] = MagicMock()
sys.modules["homeassistant.const"] = MagicMock()
sys.modules["homeassistant.const"].CURRENCY_EURO = "€"


class UnitOfEnergy:
    KILO_WATT_HOUR = "kWh"


sys.modules["homeassistant.const"].UnitOfEnergy = UnitOfEnergy


class UnitOfVolume:
    CUBIC_METERS = "m³"


sys.modules["homeassistant.const"].UnitOfVolume = UnitOfVolume


class ConfigEntryMeta(type):
    def __getitem__(cls, val):
        return cls


class ConfigEntry(metaclass=ConfigEntryMeta):
    pass


sys.modules["homeassistant.config_entries"].ConfigEntry = ConfigEntry


class ConfigEntryAuthFailed(Exception):
    pass


sys.modules["homeassistant.exceptions"].ConfigEntryAuthFailed = ConfigEntryAuthFailed


class DataUpdateCoordinatorMeta(type):
    def __getitem__(cls, val):
        return cls


class DataUpdateCoordinator(metaclass=DataUpdateCoordinatorMeta):
    def __init__(self, *args, **kwargs):
        self.data = None


class UpdateFailed(Exception):
    pass


sys.modules["homeassistant.helpers.update_coordinator"] = MagicMock()
sys.modules[
    "homeassistant.helpers.update_coordinator"
].DataUpdateCoordinator = DataUpdateCoordinator
sys.modules["homeassistant.helpers.update_coordinator"].UpdateFailed = UpdateFailed

import datetime  # noqa: E402

import custom_components.anwb_energie_account as integration_mod  # noqa: E402
import custom_components.anwb_energie_account.coordinator as coord_mod  # noqa: E402

# Another test file may have imported the integration against its own Home
# Assistant mocks. Rebind the modules that use its exceptions, dependencies first.
for _module in (
    "time_utils",
    "errors",
    "dns_fallback",
    "kraken_client",
    "kraken_cost_source",
    "account_overview",
    "account_usage",
    "tariff_loading",
    "base_coordinator",
    "pricing_coordinator",
    "coordinator",
):
    importlib.reload(
        importlib.import_module(f"custom_components.anwb_energie_account.{_module}")
    )

# isort: split
from custom_components.anwb_energie_account import (
    base_coordinator,
    cost_math,
    kraken_cost_source,
    statistics_import,
    tariffs,
    time_utils,
)
from custom_components.anwb_energie_account.account_usage import async_fetch_prior_year_tail
from custom_components.anwb_energie_account.const import GRAPHQL_URL
from custom_components.anwb_energie_account.kraken_cost_source import KrakenCostSource
from custom_components.anwb_energie_account.kraken_graphql import (
    KRAKEN_MAX_PAGES,
    KrakenCostError,
    KrakenDailyCost,
)
from custom_components.anwb_energie_account.tariff_cache import DailyTariffData

coord_mod.dt_util.DEFAULT_TIME_ZONE = ZoneInfo("Europe/Amsterdam")
ANWBConsumptionCoordinator = coord_mod.ANWBConsumptionCoordinator
ANWBPricingCoordinator = coord_mod.ANWBPricingCoordinator
# The real fetcher, saved before the autouse fixture replaces it.
REAL_FETCH_KRAKEN_DAILY_COSTS = KrakenCostSource.async_fetch_daily_costs


@pytest.fixture
def auth_mock():
    auth = MagicMock()
    auth.async_get_access_token = AsyncMock(return_value="mock_access_token")
    auth.websession = MagicMock()
    return auth


@pytest.fixture(autouse=True)
def _kraken_costs_unavailable():
    """Keep calculated costs unless a test provides Kraken statistics itself."""
    with patch.object(
        KrakenCostSource,
        "async_fetch_daily_costs",
        new=AsyncMock(side_effect=KrakenCostError("not provided")),
    ):
        yield


def _complete_amsterdam_hourly_tariffs(
    local_day,
    *,
    all_in_price,
    market_price=None,
):
    """Return all real UTC tariff rows for one Amsterdam calendar day."""
    amsterdam = ZoneInfo("Europe/Amsterdam")
    current = datetime.datetime.combine(
        local_day,
        datetime.time.min,
        tzinfo=amsterdam,
    ).astimezone(datetime.timezone.utc)
    end = datetime.datetime.combine(
        local_day + datetime.timedelta(days=1),
        datetime.time.min,
        tzinfo=amsterdam,
    ).astimezone(datetime.timezone.utc)
    rows = []
    while current < end:
        values = {"allInPrijs": all_in_price}
        if market_price is not None:
            values["marktprijs"] = market_price
        rows.append(
            {
                "date": current.strftime("%Y-%m-%dT%H:00:00.000Z"),
                "values": values,
            }
        )
        current += datetime.timedelta(hours=1)
    return rows


@pytest.mark.parametrize(
    (
        "now",
        "expected_month_start",
        "expected_month_end",
        "expected_year_start",
    ),
    [
        (
            datetime.datetime(2026, 7, 24, 12, tzinfo=ZoneInfo("Europe/Amsterdam")),
            "2026-06-30T22:00:00.000Z",
            "2026-07-31T21:59:59.999Z",
            "2025-12-31T23:00:00.000Z",
        ),
        (
            datetime.datetime(2026, 1, 24, 12, tzinfo=ZoneInfo("Europe/Amsterdam")),
            "2025-12-31T23:00:00.000Z",
            "2026-01-31T22:59:59.999Z",
            "2025-12-31T23:00:00.000Z",
        ),
        (
            datetime.datetime(2026, 3, 24, 12, tzinfo=ZoneInfo("Europe/Amsterdam")),
            "2026-02-28T23:00:00.000Z",
            "2026-03-31T21:59:59.999Z",
            "2025-12-31T23:00:00.000Z",
        ),
        (
            datetime.datetime(
                2026,
                10,
                24,
                12,
                tzinfo=ZoneInfo("Europe/Amsterdam"),
            ),
            "2026-09-30T22:00:00.000Z",
            "2026-10-31T22:59:59.999Z",
            "2025-12-31T23:00:00.000Z",
        ),
        (
            datetime.datetime(2026, 12, 24, 12, tzinfo=datetime.timezone.utc),
            "2026-12-01T00:00:00.000Z",
            "2026-12-31T23:59:59.999Z",
            "2026-01-01T00:00:00.000Z",
        ),
    ],
)
def test_account_cache_query_boundaries_follow_local_calendar_periods(
    now,
    expected_month_start,
    expected_month_end,
    expected_year_start,
):
    """Test account-cache timestamps preserve local month and year boundaries."""
    assert time_utils.account_cache_query_boundaries(now) == (
        expected_month_start,
        expected_month_end,
        expected_year_start,
    )


@pytest.mark.asyncio
async def test_tariff_cache_is_shared_in_home_assistant_runtime():
    """Test config entries reuse one initialized persistent tariff cache."""

    class FakeStore:
        def __init__(self):
            self.load_calls = 0

        async def async_load(self):
            self.load_calls += 1
            return None

        def async_delay_save(self, data_func, delay):
            raise AssertionError("an empty cache should not be saved")

    hass = SimpleNamespace(
        config=SimpleNamespace(time_zone="Europe/Amsterdam"),
        data={},
    )
    store = FakeStore()

    with patch.object(integration_mod, "Store", return_value=store) as store_class:
        first = await integration_mod._async_get_tariff_cache(hass)
        second = await integration_mod._async_get_tariff_cache(hass)
        hass.config.time_zone = "UTC"
        third = await integration_mod._async_get_tariff_cache(hass)

    assert first is second
    assert third is not first
    assert third.timezone_name == "UTC"
    assert store.load_calls == 2
    assert store_class.call_count == 2
    store_class.assert_called_with(hass, 1, "anwb_energie_account.tariff_cache")


def test_tariff_coverage_bounds_missing_interval_sample():
    """Test tariff diagnostics remain small even with many missing prices."""
    data = [
        {
            "startDate": f"2026-04-20T{hour:02d}:00:00.000Z",
            "usage": 1.0,
        }
        for hour in range(6)
    ]

    usage, cost, coverage = cost_math.usage_and_variable_cost(data, {})

    assert usage == 6.0
    assert cost is None
    assert coverage["complete"] is False
    assert coverage["required_intervals"] == 6
    assert coverage["matched_intervals"] == 0
    assert coverage["missing_intervals_count"] == 6
    assert len(coverage["missing_intervals"]) == 5


def test_current_month_cost_rejects_truncated_hourly_usage():
    """Test a smaller HOUR total cannot look complete beside its MONTH row."""
    coverage = {
        "complete": True,
        "required_intervals": 1,
        "matched_intervals": 1,
        "missing_intervals_count": 0,
        "missing_intervals": [],
    }

    cost, reconciled = cost_math.reconcile_current_month_variable_cost(
        1.0,
        0.2,
        coverage,
        [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 10.0}],
        datetime.date(2026, 4, 1),
    )

    assert cost is None
    assert reconciled["complete"] is False
    assert reconciled["reason"] == "current_month_usage_incomplete"


def test_year_to_date_cost_rejects_truncated_daily_usage():
    """Test incomplete DAY data cannot produce a closed-month YTD cost."""
    current_month_coverage = {
        "complete": True,
        "required_intervals": 1,
        "matched_intervals": 1,
        "missing_intervals_count": 0,
        "missing_intervals": [],
    }

    cost, coverage = cost_math.year_to_date_variable_cost(
        [
            {"startDate": "2026-01-01T00:00:00.000Z", "usage": 10.0},
            {"startDate": "2026-04-01T00:00:00.000Z", "usage": 2.0},
        ],
        [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 9.99}],
        0.4,
        current_month_coverage,
        {"2026-01-01": 10.0},
        datetime.date(2026, 4, 1),
        authoritative_fetch_succeeded=True,
        daily_fetch_succeeded=True,
        daily_tariff_succeeded=True,
    )

    assert cost is None
    assert coverage["complete"] is False
    assert coverage["reason"] == "daily_usage_incomplete"


def test_year_to_date_cost_tolerates_rounding_and_missing_zero_days():
    """Test rounded DAY totals need not contain authoritative zero-usage rows."""
    current_month_coverage = {
        "complete": True,
        "required_intervals": 0,
        "matched_intervals": 0,
        "missing_intervals_count": 0,
        "missing_intervals": [],
    }

    cost, coverage = cost_math.year_to_date_variable_cost(
        [
            {"startDate": "2026-01-01T00:00:00.000Z", "usage": 10.0},
            {"startDate": "2026-02-01T00:00:00.000Z", "usage": 0.0},
        ],
        [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 9.9995}],
        0.0,
        current_month_coverage,
        {"2026-01-01": 10.0},
        datetime.date(2026, 4, 1),
        authoritative_fetch_succeeded=True,
        daily_fetch_succeeded=True,
        daily_tariff_succeeded=True,
    )

    assert cost == pytest.approx(0.99995)
    assert coverage["complete"] is True


def test_year_to_date_cost_allows_empty_daily_data_for_zero_closed_usage():
    """Test an omitted zero-usage closed period needs no daily tariff."""
    current_month_coverage = {
        "complete": True,
        "required_intervals": 1,
        "matched_intervals": 1,
        "missing_intervals_count": 0,
        "missing_intervals": [],
    }

    cost, coverage = cost_math.year_to_date_variable_cost(
        [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 0.0}],
        [],
        0.4,
        current_month_coverage,
        {},
        datetime.date(2026, 4, 1),
        authoritative_fetch_succeeded=True,
        daily_fetch_succeeded=True,
        daily_tariff_succeeded=False,
    )

    assert cost == pytest.approx(0.4)
    assert coverage == current_month_coverage


def test_daily_cost_uses_amsterdam_local_dates_across_dst():
    """Test UTC tariff dates align with local usage and month boundaries."""
    amsterdam = ZoneInfo("Europe/Amsterdam")
    usage_data = [
        {
            "startDate": "2026-01-01T00:00:00+01:00",
            "usage": 2.0,
        },
        {
            "startDate": "2026-04-01T00:00:00+02:00",
            "usage": 3.0,
        },
    ]
    tariff_data = [
        {
            "date": "2025-12-31T23:00:00Z",
            "values": {"allInPrijs": 20.0},
        }
    ]

    with patch.object(
        coord_mod.dt_util,
        "as_local",
        side_effect=lambda value: value.astimezone(amsterdam),
    ):
        price_map = tariffs._daily_tariff_map(tariff_data)
        closed_data = tariffs.closed_prior_month_data(
            usage_data,
            datetime.date(2026, 4, 1),
        )
        usage, cost, coverage = cost_math._daily_usage_and_variable_cost(
            closed_data,
            price_map,
        )

    assert price_map == {"2026-01-01": 20.0}
    assert closed_data == usage_data[:1]
    assert usage == 2.0
    assert cost == pytest.approx(0.4)
    assert coverage["complete"] is True


def _emulate_tariff_api(
    url: str,
    *,
    all_in_price: float | Callable[[datetime.datetime], float] = 20.0,
    market_price: float | None = None,
) -> dict[str, Any]:
    """Answer a tariff URL like ANWB does.

    Buckets are UTC hours or Europe/Amsterdam days. Only buckets that lie
    completely inside the requested range are priced, and only the first 200.
    """
    params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
    start, end = (
        datetime.datetime.fromisoformat(params[key][0].replace("Z", "+00:00"))
        for key in ("startDate", "endDate")
    )
    if params["interval"] == ["HOUR"]:
        current = start.replace(minute=0, second=0, microsecond=0)
        step = datetime.timedelta(hours=1)
    else:
        amsterdam = ZoneInfo("Europe/Amsterdam")
        current = datetime.datetime.combine(
            start.astimezone(amsterdam).date(), datetime.time.min, tzinfo=amsterdam
        )
        # Wall-clock arithmetic: the next bucket is the next local midnight.
        step = datetime.timedelta(days=1)

    rows: list[dict[str, Any]] = []
    while current < end:
        values: dict[str, float | None] = {"allInPrijs": None, "marktprijs": None}
        if current >= start and current + step <= end and len(rows) < 200:
            values = {
                "allInPrijs": all_in_price(current)
                if callable(all_in_price)
                else all_in_price
            }
            if market_price is not None:
                values["marktprijs"] = market_price
        timestamp = current.astimezone(datetime.timezone.utc)
        rows.append(
            {"date": timestamp.strftime("%Y-%m-%dT%H:00:00.000Z"), "values": values}
        )
        current += step
    return {"data": rows}


@pytest.mark.asyncio
async def test_non_amsterdam_local_day_requests_its_exact_bounds(auth_mock):
    """Test another HA timezone asks for its own local day, midnight to midnight."""
    local_day = datetime.date(2026, 7, 23)
    cache = coord_mod.TariffCache(
        None,
        "UTC",
        clock=lambda: datetime.datetime(
            2026,
            7,
            23,
            12,
            tzinfo=datetime.timezone.utc,
        ),
    )
    coordinator = ANWBConsumptionCoordinator(
        MagicMock(),
        auth_mock,
        MagicMock(),
        tariff_cache=cache,
    )
    coordinator._kraken_token = "mock_kraken_token"
    urls = []

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        return _emulate_tariff_api(url)

    with (
        patch.object(coord_mod.dt_util, "DEFAULT_TIME_ZONE", datetime.timezone.utc),
        patch.object(
            coordinator,
            "_async_fetch_data",
            new_callable=AsyncMock,
        ) as mock_fetch,
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await cache.async_get_hourly_day(
            "electricity",
            local_day,
            functools.partial(
                coordinator.tariffs.hourly_batch(
                    "electricity", [local_day]
                ).async_fetch,
                local_day,
            ),
        )

    assert len(result.all_in_prices) == 24
    assert min(result.all_in_prices) == "2026-07-23T00:00:00.000Z"
    assert max(result.all_in_prices) == "2026-07-23T23:00:00.000Z"
    assert len(urls) == 1
    assert "startDate=2026-07-23T00:00:00.000Z" in urls[0]
    assert "endDate=2026-07-24T00:00:00.000Z" in urls[0]
    assert all(call.args[1] is None for call in mock_fetch.await_args_list)


@pytest.mark.asyncio
async def test_hourly_tariffs_price_every_boundary_hour(auth_mock):
    """Test no hour of a local day is partly covered and left null (Issue #19)."""
    amsterdam = ZoneInfo("Europe/Amsterdam")
    local_day = datetime.date(2026, 9, 1)  # CEST: UTC+2
    cache = coord_mod.TariffCache(
        None,
        "Europe/Amsterdam",
        clock=lambda: datetime.datetime(2026, 9, 1, 12, tzinfo=amsterdam),
    )
    coordinator = ANWBConsumptionCoordinator(
        MagicMock(),
        auth_mock,
        MagicMock(),
        tariff_cache=cache,
    )
    coordinator._kraken_token = "mock_kraken_token"
    urls = []

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        return _emulate_tariff_api(url, all_in_price=0.25, market_price=0.15)

    with (
        patch.object(coord_mod.dt_util, "DEFAULT_TIME_ZONE", amsterdam),
        patch.object(
            coordinator,
            "_async_fetch_data",
            new_callable=AsyncMock,
        ) as mock_fetch,
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await cache.async_get_hourly_day(
            "electricity",
            local_day,
            functools.partial(
                coordinator.tariffs.hourly_batch(
                    "electricity", [local_day]
                ).async_fetch,
                local_day,
            ),
        )

    # Local day 2026-09-01 in CEST (UTC+2) spans 2026-08-31T22:00Z to 2026-09-01T21:00Z
    assert len(result.all_in_prices) == 24
    assert len(result.market_prices) == 24
    assert min(result.all_in_prices) == "2026-08-31T22:00:00.000Z"
    assert max(result.all_in_prices) == "2026-09-01T21:00:00.000Z"
    assert "2026-08-31T22:00:00.000Z" in result.all_in_prices
    assert "2026-08-31T23:00:00.000Z" in result.all_in_prices
    assert all(price == 0.25 for price in result.all_in_prices.values())
    assert all(price == 0.15 for price in result.market_prices.values())
    assert len(urls) == 1
    assert "startDate=2026-08-31T22:00:00.000Z" in urls[0]
    assert "endDate=2026-09-01T22:00:00.000Z" in urls[0]


@pytest.mark.asyncio
async def test_non_amsterdam_daily_tariff_range_includes_trailing_provider_day(
    auth_mock,
):
    """Test DAY lookup includes the provider label that maps into a UTC day."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    urls = []

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        # Price each Amsterdam day by its day of month.
        return _emulate_tariff_api(url, all_in_price=lambda start: float(start.day))

    with (
        patch.object(coord_mod.dt_util, "DEFAULT_TIME_ZONE", datetime.timezone.utc),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(datetime.timezone.utc),
        ),
        patch.object(
            coordinator,
            "_async_fetch_data",
            new_callable=AsyncMock,
        ) as mock_fetch,
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator.tariffs.async_fetch_daily(
            "electricity",
            frozenset({datetime.date(2026, 7, 20)}),
        )

    # The UTC day 20 July holds the start of the Amsterdam day 21 July.
    assert result.all_in_prices["2026-07-20"] == 21.0
    assert "startDate=2026-07-18T22:00:00.000Z" in urls[0]
    assert "endDate=2026-07-21T22:00:00.000Z" in urls[0]
    assert mock_fetch.await_args.args[1] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("commodity", ["electricity", "gas"])
@pytest.mark.parametrize("timezone_name", ["Europe/Amsterdam", "UTC"])
async def test_daily_tariffs_fill_long_cold_cache_below_api_price_limit(
    auth_mock, commodity, timezone_name
):
    local_zone = ZoneInfo(timezone_name)
    first_day = datetime.date(2026, 1, 1)
    required = frozenset(
        first_day + datetime.timedelta(days=offset) for offset in range(273)
    )
    cache = coord_mod.TariffCache(
        None,
        timezone_name,
        clock=lambda: datetime.datetime(2026, 10, 1, tzinfo=local_zone),
    )
    coordinator = ANWBConsumptionCoordinator(
        MagicMock(), auth_mock, MagicMock(), tariff_cache=cache
    )
    windows = []

    async def fetch(url, token):
        assert token is None
        assert f"/tarieven/{commodity}?" in url
        params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        windows.append(
            tuple(
                datetime.datetime.fromisoformat(params[key][0].replace("Z", "+00:00"))
                for key in ("startDate", "endDate")
            )
        )
        return _emulate_tariff_api(url, all_in_price=25.0, market_price=-5.0)

    with (
        patch.object(coord_mod.dt_util, "DEFAULT_TIME_ZONE", local_zone),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(local_zone),
        ),
        patch.object(coordinator, "_async_fetch_data", side_effect=fetch),
    ):
        result = await cache.async_get_daily_tariffs(
            commodity,
            required,
            functools.partial(coordinator.tariffs.async_fetch_daily, commodity),
        )
        warm = await cache.async_get_daily_tariffs(
            commodity,
            required,
            AsyncMock(side_effect=AssertionError("complete tariffs were refetched")),
        )

    assert set(result.all_in_prices) == {day.isoformat() for day in required}
    assert set(result.market_prices) == set(result.all_in_prices)
    assert set(result.all_in_prices.values()) == {25.0}
    assert set(result.market_prices.values()) == {-5.0}
    assert warm == result
    assert len(windows) == 2
    assert windows[0][1] == windows[1][0]
    assert all(
        (end - start) <= datetime.timedelta(days=200, hours=1)
        for start, end in windows
    )


@pytest.mark.asyncio
async def test_update_data_with_gas(auth_mock):
    """Test coordinator updating data including gas."""
    hass = MagicMock()
    config_entry = MagicMock()

    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, config_entry)
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    # Mock the timestamp calculation
    import custom_components.anwb_energie_account.coordinator as coord_mod

    mock_now = datetime.datetime(2026, 4, 20, 12, 0, 0)

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):

        async def mock_fetch_side_effect(url, token):
            if "electricity/cache" in url and "interval=HOUR" in url:
                return {
                    "data": [
                        {
                            "startDate": "2026-04-20T12:00:00.000Z",
                            "usage": 1.5,
                            "hasGap": False,
                            "vasteKosten": {"total": 3.0},
                        }
                    ]
                }
            elif "electricity/cache" in url and "interval=MONTH" in url:
                return {
                    "data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 1.5}]
                }
            elif "electricity/cache" in url and "interval=DAY" in url:
                return {
                    "data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 100.0}]
                }
            elif "production/cache" in url and "interval=HOUR" in url:
                return {
                    "data": [{"startDate": "2026-04-20T12:00:00.000Z", "usage": 0.5}]
                }
            elif "production/cache" in url and "interval=MONTH" in url:
                return {
                    "data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 0.5}]
                }
            elif "production/cache" in url and "interval=DAY" in url:
                return {
                    "data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 50.0}]
                }
            elif "gas/cache" in url and "interval=HOUR" in url:
                return {
                    "data": [
                        {
                            "startDate": "2026-04-20T12:00:00.000Z",
                            "usage": 2.5,
                            "hasGap": False,
                        "vasteKosten": {"total": 3.0},
                        }
                    ]
                }
            elif "gas/cache" in url and "interval=MONTH" in url:
                return {
                    "data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 2.5}]
                }
            elif "gas/cache" in url and "interval=DAY" in url:
                return {
                    "data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 20.0}]
                }
            elif "tarieven/electricity" in url:
                return {
                    "data": [
                        {
                            "date": "2026-04-20T12:00:00.000Z",
                            "values": {"allInPrijs": 20.0},
                        }
                    ]
                }
            elif "tarieven/gas" in url:
                return {
                    "data": [
                        {
                            "date": "2026-04-20T12:00:00.000Z",
                            "values": {"allInPrijs": 120.0},
                        }
                    ]
                }
            return {}

        mock_fetch.side_effect = mock_fetch_side_effect

        result = await coordinator._async_update_data_internal()

        assert result["import_usage"] == 1.5
        assert result["export_usage"] == 0.5
        assert result["gas_usage"] == 2.5
        assert result["electricity_import_month_to_date"] == 1.5
        assert result["electricity_export_month_to_date"] == 0.5
        assert result["gas_month_to_date"] == 2.5

        # 1.5 * (20.0 / 100) = 0.30
        assert result["import_cost"] == 0.30
        assert result["electricity_import_month_to_date_cost"] == 0.30

        # 0.5 * (20.0 / 100) = 0.10
        assert result["export_cost"] == 0.10
        assert result["electricity_export_month_to_date_credit"] == 0.10

        # 2.5 * (120.0 / 100) = 3.0
        assert result["gas_cost"] == 3.0
        assert result["gas_month_to_date_cost"] == 3.0

        assert result["total_cost_gas"] == pytest.approx(3.0 + 3.0)
        assert result["gas_month_to_date_total_cost"] == pytest.approx(3.0 + 3.0)
        assert result["has_gas"] is True
        assert result["gas_month_data_available"] is True
        assert result["gas_year_data_available"] is True
        assert result["electricity_import_year_to_date"] == 1.5
        assert result["electricity_export_year_to_date"] == 0.5
        assert result["gas_year_to_date"] == 2.5
        assert result["electricity_fixed_cost_source"] == "account_cache"
        assert result["gas_fixed_cost_source"] == "account_cache"
        assert result["monthly_period_start"] == "2026-04-01T00:00:00+00:00"
        assert result["yearly_period_start"] == "2026-01-01T00:00:00+00:00"


async def _fixed_cost_result(auth_mock, import_rows, gas_rows):
    """Run one coordinator update with the given electricity and gas HOUR rows."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    import custom_components.anwb_energie_account.coordinator as coord_mod

    mock_now = datetime.datetime(2026, 4, 20, 12, 0, 0)
    month_row = [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 1.0}]

    async def fetch(url, token):
        if "tarieven/electricity" in url or "tarieven/gas" in url:
            return {
                "data": [
                    {
                        "date": "2026-04-20T12:00:00.000Z",
                        "values": {"allInPrijs": 20.0},
                    }
                ]
            }
        if "interval=HOUR" in url:
            if "gas/cache" in url:
                return {"data": gas_rows}
            if "electricity/cache" in url:
                return {"data": import_rows}
            return {"data": [{"startDate": "2026-04-20T12:00:00.000Z", "usage": 0.5}]}
        return {"data": month_row}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(coordinator, "_async_fetch_data", side_effect=fetch),
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        return await coordinator._async_update_data_internal()


def _hour_rows(count, total):
    return [
        {
            "startDate": f"2026-04-20T{hour:02d}:00:00.000Z",
            "usage": 1.0,
            "hasGap": False,
            "vasteKosten": {"total": total},
        }
        for hour in range(count)
    ]


@pytest.mark.asyncio
async def test_account_cache_fixed_costs_sum_all_hour_rows(auth_mock):
    """Month-to-date fixed charges sum every HOUR row, not just the first."""
    result = await _fixed_cost_result(
        auth_mock, _hour_rows(10, 0.5), _hour_rows(10, 0.25)
    )

    assert result["electricity_fixed_cost_source"] == "account_cache"
    assert result["gas_fixed_cost_source"] == "account_cache"
    assert result["gas_month_to_date_fixed_cost"] == pytest.approx(2.5)
    assert result["electricity_month_to_date_fixed_cost"] == pytest.approx(5.0)


@pytest.mark.asyncio
async def test_account_cache_fixed_costs_gap_is_unavailable(auth_mock):
    """Any gap row leaves the fixed costs and the totals unknown, not partial."""
    gap_rows = _hour_rows(10, 0.5)
    gap_rows[4]["hasGap"] = True
    result = await _fixed_cost_result(auth_mock, gap_rows, list(gap_rows))

    for commodity in ("electricity", "gas"):
        assert result[f"{commodity}_fixed_cost_source"] == "unavailable"
        assert result[f"{commodity}_month_to_date_fixed_cost"] is None
        assert result[f"{commodity}_month_to_date_total_cost"] is None
    for legacy_key in ("fixed_cost", "total_cost", "fixed_cost_gas", "total_cost_gas"):
        assert result[legacy_key] is None


@pytest.mark.asyncio
async def test_update_data_includes_first_amsterdam_month_hours(auth_mock):
    """Test summer month boundaries include the first two local usage hours."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(
        2026,
        7,
        24,
        10,
        tzinfo=datetime.timezone.utc,
    )
    import_rows = [
        {"startDate": "2026-06-30T22:00:00.000Z", "usage": 0.1},
        {"startDate": "2026-06-30T23:00:00.000Z", "usage": 0.2},
    ]
    export_rows = [
        {"startDate": "2026-06-30T22:00:00.000Z", "usage": 0.05},
        {"startDate": "2026-06-30T23:00:00.000Z", "usage": 0.1},
    ]
    # The last hour of June arrives late and only feeds the statistics.
    import_tail = [{"startDate": "2026-06-30T21:00:00.000Z", "usage": 5.0}]
    urls = []

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {"data": import_tail + import_rows}
        if "production/cache" in url and "interval=HOUR" in url:
            return {"data": export_rows}
        if "electricity/cache" in url and "interval=MONTH" in url:
            return {
                "data": [
                    {"startDate": "2026-07-01T00:00:00.000Z", "usage": 0.3}
                ]
            }
        if "production/cache" in url and "interval=MONTH" in url:
            return {
                "data": [
                    {"startDate": "2026-07-01T00:00:00.000Z", "usage": 0.15}
                ]
            }
        if "tarieven/electricity" in url and "interval=HOUR" in url:
            return {
                "data": _complete_amsterdam_hourly_tariffs(
                    datetime.date(2026, 7, 1),
                    all_in_price=20.0,
                )
            }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(
                ZoneInfo("Europe/Amsterdam")
            ),
        ),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(
            coordinator, "_insert_statistics", new_callable=AsyncMock
        ) as insert_statistics,
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    hourly_cache_urls = [
        url for url in urls if "/accounts/" in url and "interval=HOUR" in url
    ]
    yearly_cache_urls = [
        url
        for url in urls
        if "/accounts/" in url
        and ("interval=DAY" in url or "interval=MONTH" in url)
    ]
    assert hourly_cache_urls
    assert all(
        "startDate=2026-06-23T22:00:00.000Z" in url
        and "endDate=2026-07-31T21:59:59.999Z" in url
        for url in hourly_cache_urls
    )
    assert yearly_cache_urls
    assert all(
        "startDate=2025-12-31T23:00:00.000Z" in url
        and "endDate=2026-07-31T21:59:59.999Z" in url
        for url in yearly_cache_urls
    )
    assert all(
        "contractStartDate=2025-12-31T23:00:00.000Z" in url
        for url in hourly_cache_urls + yearly_cache_urls
    )

    assert result["electricity_import_month_to_date"] == pytest.approx(0.3)
    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.06)
    assert result["electricity_export_month_to_date"] == pytest.approx(0.15)
    assert result["electricity_export_month_to_date_credit"] == pytest.approx(0.03)
    assert result["electricity_import_tariff_coverage"]["complete"] is True
    assert result["electricity_export_tariff_coverage"]["complete"] is True
    assert insert_statistics.await_args.args[0] == import_tail + import_rows
    # The prior-month hour is valued with a tariff from the regular tariff fetch.
    assert any(
        "tarieven/electricity" in url and "startDate=2026-06-29" in url for url in urls
    )
    assert insert_statistics.await_args.kwargs[
        "skip_missing_tariff_before"
    ] == datetime.datetime(2026, 6, 30, 22, tzinfo=datetime.timezone.utc)
    assert insert_statistics.await_args.args[1] == export_rows


@pytest.mark.asyncio
async def test_consumption_endpoint_granularities(auth_mock):
    """Test zero usage avoids unnecessary tariff requests."""
    hass = MagicMock()
    config_entry = MagicMock()

    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, config_entry)
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 4, 20, 12, 0, 0)
    urls = []

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):

        async def mock_fetch_side_effect(url, token):
            urls.append(url)
            if "tarieven/" in url:
                return {"data": []}
            if (
                "electricity/cache" in url or "production/cache" in url
            ) and "interval=DAY" in url:
                return {
                    "data": [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 0.0}]
                }
            return {"data": []}

        mock_fetch.side_effect = mock_fetch_side_effect

        await coordinator._async_update_data_internal()

    assert any("electricity/cache" in url and "interval=HOUR" in url for url in urls)
    assert any("production/cache" in url and "interval=HOUR" in url for url in urls)
    assert any("gas/cache" in url and "interval=HOUR" in url for url in urls)

    assert any("electricity/cache" in url and "interval=DAY" in url for url in urls)
    assert any("production/cache" in url and "interval=DAY" in url for url in urls)
    assert not any("gas/cache" in url and "interval=DAY" in url for url in urls)
    assert any("electricity/cache" in url and "interval=MONTH" in url for url in urls)
    assert any("production/cache" in url and "interval=MONTH" in url for url in urls)
    assert any("gas/cache" in url and "interval=MONTH" in url for url in urls)

    tariff_urls = [url for url in urls if "tarieven/" in url]
    assert tariff_urls == []


@pytest.mark.asyncio
async def test_shared_cache_reuses_monthly_and_yearly_tariffs_across_reload(auth_mock):
    """Test a new coordinator reuses closed HOUR and DAY tariff data."""
    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)
    tariff_cache = coord_mod.TariffCache(
        None,
        "Europe/Amsterdam",
        clock=lambda: mock_now,
    )
    urls = []

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {
                "data": [
                    {"startDate": "2026-04-19T10:00:00.000Z", "usage": 1.0}
                ]
            }
        if "production/cache" in url and "interval=HOUR" in url:
            return {"data": []}
        if "electricity/cache" in url and "interval=MONTH" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 10.0},
                    {"startDate": "2026-04-01T00:00:00.000Z", "usage": 1.0},
                ]
            }
        if "production/cache" in url and "interval=MONTH" in url:
            return {"data": []}
        if "electricity/cache" in url and "interval=DAY" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 10.0}
                ]
            }
        if "production/cache" in url and "interval=DAY" in url:
            return {"data": []}
        if "gas/cache" in url:
            return {"data": []}
        if "tarieven/electricity" in url and "interval=DAY" in url:
            return {
                "data": [
                    {
                        "date": "2026-01-01T00:00:00.000Z",
                        "values": {"allInPrijs": 10.0},
                    }
                ]
            }
        if "tarieven/electricity" in url:
            return {
                "data": _complete_amsterdam_hourly_tariffs(
                    datetime.date(2026, 4, 19),
                    all_in_price=20.0,
                    market_price=10.0,
                )
            }
        return {"data": []}

    async def run_coordinator():
        coordinator = ANWBConsumptionCoordinator(
            MagicMock(),
            auth_mock,
            MagicMock(),
            tariff_cache=tariff_cache,
        )
        coordinator._kraken_token = "mock_kraken_token"
        coordinator._account_number = "12345"
        coordinator._account_address = "Mock Address"
        with (
            patch.object(
                coordinator,
                "_async_fetch_data",
                new_callable=AsyncMock,
            ) as mock_fetch,
            patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
        ):
            mock_fetch.side_effect = mock_fetch_side_effect
            return await coordinator._async_update_data_internal()

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
    ):
        first_result = await run_coordinator()
        first_tariff_call_count = sum("tarieven/" in url for url in urls)
        second_result = await run_coordinator()

    assert first_result["electricity_import_month_to_date_cost"] == pytest.approx(0.2)
    assert first_result["electricity_import_year_to_date_cost"] == pytest.approx(1.2)
    assert second_result["electricity_import_month_to_date_cost"] == pytest.approx(0.2)
    assert second_result["electricity_import_year_to_date_cost"] == pytest.approx(1.2)
    assert first_tariff_call_count == 2
    assert sum("tarieven/" in url for url in urls) == first_tariff_call_count


@pytest.mark.asyncio
async def test_pricing_reuses_current_day_tariffs_fetched_for_monthly_cost(auth_mock):
    """Test pricing and monthly calculations share current-day HOUR data."""
    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)
    tariff_cache = coord_mod.TariffCache(
        None,
        "Europe/Amsterdam",
        clock=lambda: mock_now,
    )
    urls = []

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {
                "data": [
                    {"startDate": "2026-04-20T10:00:00.000Z", "usage": 1.0}
                ]
            }
        if "production/cache" in url or "gas/cache" in url:
            return {"data": []}
        if "electricity/cache" in url:
            return {"data": []}
        if "tarieven/" in url and "interval=HOUR" in url:
            return _emulate_tariff_api(url, market_price=10.0)
        return {"data": []}

    consumption = ANWBConsumptionCoordinator(
        MagicMock(),
        auth_mock,
        MagicMock(),
        tariff_cache=tariff_cache,
    )
    pricing = ANWBPricingCoordinator(
        MagicMock(),
        auth_mock,
        MagicMock(),
        tariff_cache=tariff_cache,
    )
    for coordinator in (consumption, pricing):
        coordinator._kraken_token = "mock_kraken_token"
        coordinator._account_number = "12345"
        coordinator._account_address = "Mock Address"

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(
                ZoneInfo("Europe/Amsterdam")
            ),
        ),
        patch.object(
            consumption,
            "_async_fetch_data",
            new_callable=AsyncMock,
        ) as consumption_fetch,
        patch.object(
            pricing,
            "_async_fetch_data",
            new_callable=AsyncMock,
        ) as pricing_fetch,
        patch.object(consumption, "_insert_statistics", new_callable=AsyncMock),
    ):
        consumption_fetch.side_effect = mock_fetch_side_effect
        pricing_fetch.side_effect = mock_fetch_side_effect
        consumption_result = await consumption._async_update_data_internal()
        pricing_result = await pricing._async_update_data_internal()

    assert consumption_result["electricity_import_month_to_date_cost"] == (
        pytest.approx(0.2)
    )
    assert len(pricing_result["prices_today"]) == 48
    electricity_tariff_urls = [
        url for url in urls if "tarieven/electricity" in url
    ]
    assert len(electricity_tariff_urls) == 2
    # Consumption fetches today; pricing adds only the window with tomorrow.
    assert all(
        "startDate=2026-04-19T22:00:00.000Z" in url for url in electricity_tariff_urls
    )
    assert "endDate=2026-04-20T22:00:00.000Z" in electricity_tariff_urls[0]
    assert "endDate=2026-04-21T22:00:00.000Z" in electricity_tariff_urls[1]


@pytest.mark.asyncio
async def test_cold_pricing_skips_tomorrow_before_publication_cutoffs(auth_mock):
    """Test a pre-cutoff cold start only requests today's public tariffs."""
    mock_now = datetime.datetime(2026, 4, 20, 3, tzinfo=datetime.timezone.utc)
    tariff_cache = coord_mod.TariffCache(
        None,
        "Europe/Amsterdam",
        clock=lambda: mock_now,
    )
    coordinator = ANWBPricingCoordinator(
        MagicMock(),
        auth_mock,
        MagicMock(),
        tariff_cache=tariff_cache,
    )
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    urls = []

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        commodity_price = 20.0 if "electricity" in url else 100.0
        return {
            "data": _complete_amsterdam_hourly_tariffs(
                datetime.date(2026, 4, 20),
                all_in_price=commodity_price,
                market_price=10.0,
            )
        }

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(
                ZoneInfo("Europe/Amsterdam")
            ),
        ),
        patch.object(
            coordinator,
            "_async_fetch_data",
            new_callable=AsyncMock,
        ) as mock_fetch,
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    tariff_urls = [url for url in urls if "tarieven/" in url]
    assert len(tariff_urls) == 2
    assert all("startDate=2026-04-19T22:00:00.000Z" in url for url in tariff_urls)
    assert all("endDate=2026-04-20T22:00:00.000Z" in url for url in tariff_urls)
    assert len(result["prices_today"]) == 24
    assert len(result["gas_prices_today"]) == 24


@pytest.mark.asyncio
async def test_pricing_retries_partial_tomorrow_data_and_skips_gas_when_unused(
    auth_mock,
):
    """Test partial publication retries through the TTL without gas requests."""
    cache_now = [
        datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)
    ]
    tariff_cache = coord_mod.TariffCache(
        None,
        "Europe/Amsterdam",
        clock=lambda: cache_now[0],
    )
    coordinator = ANWBPricingCoordinator(
        MagicMock(),
        auth_mock,
        MagicMock(),
        tariff_cache=tariff_cache,
        gas_applicable=lambda: False,
    )
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    urls = []
    tomorrow_calls = 0

    async def mock_fetch_side_effect(url, token):
        nonlocal tomorrow_calls
        urls.append(url)
        today_rows = _complete_amsterdam_hourly_tariffs(
            datetime.date(2026, 4, 20),
            all_in_price=20.0,
            market_price=10.0,
        )
        if "endDate=2026-04-21T22:00:00.000Z" not in url:
            return {"data": today_rows}
        tomorrow_calls += 1
        rows = _complete_amsterdam_hourly_tariffs(
            datetime.date(2026, 4, 21),
            all_in_price=30.0,
            market_price=15.0,
        )
        return {"data": today_rows + (rows if tomorrow_calls > 1 else rows[:1])}

    with (
        patch.object(
            coord_mod.dt_util,
            "utcnow",
            side_effect=lambda: cache_now[0],
        ),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(
                ZoneInfo("Europe/Amsterdam")
            ),
        ),
        patch.object(
            coordinator,
            "_async_fetch_data",
            new_callable=AsyncMock,
        ) as mock_fetch,
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        first = await coordinator._async_update_data_internal()
        coordinator.data = first
        cache_now[0] += datetime.timedelta(minutes=31)
        second = await coordinator._async_update_data_internal()

    assert len(first["prices_today"]) == 25
    assert len(second["prices_today"]) == 48
    assert len(second["market_prices_today"]) == 48
    assert tomorrow_calls == 2
    assert not any("tarieven/gas" in url for url in urls)


@pytest.mark.asyncio
async def test_pricing_does_not_hide_auth_failure_behind_cached_data(auth_mock):
    """Test Home Assistant can start reauthentication after a pricing failure."""
    coordinator = ANWBPricingCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator.data = {"prices_today": {"cached": 1.0}}

    with patch.object(
        coordinator,
        "_async_update_data_internal",
        new_callable=AsyncMock,
        side_effect=base_coordinator.ConfigEntryAuthFailed("reauthentication required"),
    ):
        with pytest.raises(base_coordinator.ConfigEntryAuthFailed, match="reauthentication required"):
            await coordinator._async_update_data()


@pytest.mark.asyncio
async def test_year_to_date_costs_combine_closed_days_with_current_hours(auth_mock):
    """Test YTD estimates combine local-date daily rows with hourly MTD costs."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    urls = []

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {"data": [{"startDate": "2026-04-20T10:00:00.000Z", "usage": 2.0}]}
        if "production/cache" in url and "interval=HOUR" in url:
            return {"data": [{"startDate": "2026-04-20T10:00:00.000Z", "usage": 1.0}]}
        if "gas/cache" in url and "interval=HOUR" in url:
            return {
                "data": [
                    {
                        "startDate": "2026-04-20T10:00:00.000Z",
                        "usage": 3.0,
                        "hasGap": False,
                        "vasteKosten": {"total": 3.0},
                    }
                ]
            }
        if "electricity/cache" in url and "interval=MONTH" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 30.0},
                    {"startDate": "2026-04-01T00:00:00.000Z", "usage": 2.0},
                ]
            }
        if "production/cache" in url and "interval=MONTH" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 4.0},
                    {"startDate": "2026-04-01T00:00:00.000Z", "usage": 1.0},
                ]
            }
        if "gas/cache" in url and "interval=MONTH" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 5.0},
                    {"startDate": "2026-04-01T00:00:00.000Z", "usage": 3.0},
                ]
            }
        if "electricity/cache" in url and "interval=DAY" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 10.0},
                    {"startDate": "2026-03-31T00:00:00.000Z", "usage": 20.0},
                    {"startDate": "2026-04-01T00:00:00.000Z", "usage": 100.0},
                ]
            }
        if "production/cache" in url and "interval=DAY" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 4.0},
                    {"startDate": "2026-04-01T00:00:00.000Z", "usage": 50.0},
                ]
            }
        if "gas/cache" in url and "interval=DAY" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 5.0},
                    {"startDate": "2026-04-01T00:00:00.000Z", "usage": 30.0},
                ]
            }
        if "tarieven/electricity" in url and "interval=DAY" in url:
            return {
                "data": [
                    {
                        "date": "2026-01-01T00:00:00.000Z",
                        "values": {"allInPrijs": 10.0},
                    },
                    {
                        "date": "2026-03-31T00:00:00.000Z",
                        "values": {"allInPrijs": -5.0},
                    },
                ]
            }
        if "tarieven/gas" in url and "interval=DAY" in url:
            return {
                "data": [
                    {
                        "date": "2026-01-01T00:00:00.000Z",
                        "values": {"allInPrijs": 100.0},
                    }
                ]
            }
        if "tarieven/electricity" in url:
            return {
                "data": [
                    {
                        "date": "2026-04-20T10:00:00.000Z",
                        "values": {"allInPrijs": 20.0},
                    }
                ]
            }
        if "tarieven/gas" in url:
            return {
                "data": [
                    {
                        "date": "2026-04-20T10:00:00.000Z",
                        "values": {"allInPrijs": 120.0},
                    }
                ]
            }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["electricity_import_year_to_date"] == 32.0
    assert result["electricity_import_year_to_date_cost"] == pytest.approx(0.4)
    assert result["electricity_export_year_to_date"] == 5.0
    assert result["electricity_export_year_to_date_credit"] == pytest.approx(0.6)
    assert result["gas_year_to_date"] == 8.0
    assert result["gas_year_to_date_cost"] == pytest.approx(8.6)

    assert (
        result["electricity_import_year_to_date_tariff_coverage"]["required_intervals"]
        == 3
    )
    assert (
        result["electricity_import_year_to_date_tariff_coverage"]["matched_intervals"]
        == 3
    )
    assert result["electricity_export_year_to_date_tariff_coverage"]["complete"] is True
    assert result["gas_year_to_date_tariff_coverage"]["complete"] is True
    assert (
        result["year_to_date_cost_calculation_method"]
        == "daily_closed_months_hourly_current_month"
    )

    daily_tariff_urls = [
        url for url in urls if "tarieven/" in url and "interval=DAY" in url
    ]
    hourly_tariff_urls = [
        url for url in urls if "tarieven/" in url and "interval=HOUR" in url
    ]
    assert len(hourly_tariff_urls) == 2
    assert len(daily_tariff_urls) == 2
    assert len(hourly_tariff_urls) + len(daily_tariff_urls) == 4
    assert all("startDate=2025-12-30T23:00:00.000Z" in url for url in daily_tariff_urls)


@pytest.mark.asyncio
@pytest.mark.parametrize("daily_tariff_fails", [False, True], ids=["missing", "failed"])
async def test_incomplete_daily_tariffs_do_not_affect_month_to_date(
    auth_mock, daily_tariff_fails
):
    """Test missing or failed DAY tariffs only invalidate the YTD estimate."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {"data": [{"startDate": "2026-04-20T10:00:00.000Z", "usage": 1.0}]}
        if "production/cache" in url and "interval=HOUR" in url:
            return {"data": []}
        if "electricity/cache" in url and "interval=MONTH" in url:
            return {"data": [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 2.0}]}
        if "production/cache" in url and "interval=MONTH" in url:
            return {"data": [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 0.0}]}
        if "electricity/cache" in url and "interval=DAY" in url:
            return {"data": [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 2.0}]}
        if "production/cache" in url and "interval=DAY" in url:
            return {"data": [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 0.0}]}
        if "tarieven/electricity" in url and "interval=DAY" in url:
            if daily_tariff_fails:
                raise UpdateFailed("daily tariff unavailable")
            return {"data": []}
        if "tarieven/electricity" in url:
            return {
                "data": [
                    {
                        "date": "2026-04-20T10:00:00.000Z",
                        "values": {"allInPrijs": 20.0},
                    }
                ]
            }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.2)
    assert result["electricity_import_tariff_coverage"]["complete"] is True
    assert result["electricity_import_year_to_date_cost"] is None
    assert (
        result["electricity_import_year_to_date_tariff_coverage"]["complete"] is False
    )
    assert result["electricity_export_year_to_date_credit"] == 0.0
    assert result["electricity_export_year_to_date_tariff_coverage"]["complete"] is True
    if daily_tariff_fails:
        assert (
            result["electricity_import_year_to_date_tariff_coverage"]["reason"]
            == "daily_tariff_unavailable"
        )
    else:
        assert (
            result["electricity_import_year_to_date_tariff_coverage"][
                "missing_intervals_count"
            ]
            == 1
        )


@pytest.mark.asyncio
async def test_failed_daily_fill_keeps_complete_cached_import_cost(auth_mock):
    """Test a missing export tariff cannot hide a cached import estimate."""
    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)
    tariff_cache = coord_mod.TariffCache(
        None,
        "Europe/Amsterdam",
        clock=lambda: mock_now,
    )

    async def seed_tariff(_missing):
        return DailyTariffData({"2026-01-01": 10.0})

    await tariff_cache.async_get_daily_tariffs(
        "electricity",
        {datetime.date(2026, 1, 1)},
        seed_tariff,
    )

    coordinator = ANWBConsumptionCoordinator(
        MagicMock(),
        auth_mock,
        MagicMock(),
        tariff_cache=tariff_cache,
    )
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    async def mock_fetch_side_effect(url, token):
        if "electricity/cache" in url and "interval=MONTH" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 10.0}
                ]
            }
        if "production/cache" in url and "interval=MONTH" in url:
            return {
                "data": [
                    {"startDate": "2026-01-02T00:00:00.000Z", "usage": 5.0}
                ]
            }
        if "electricity/cache" in url and "interval=DAY" in url:
            return {
                "data": [
                    {"startDate": "2026-01-01T00:00:00.000Z", "usage": 10.0}
                ]
            }
        if "production/cache" in url and "interval=DAY" in url:
            return {
                "data": [
                    {"startDate": "2026-01-02T00:00:00.000Z", "usage": 5.0}
                ]
            }
        if "tarieven/electricity" in url and "interval=DAY" in url:
            raise UpdateFailed("missing export DAY tariff unavailable")
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator,
            "_async_fetch_data",
            new_callable=AsyncMock,
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["electricity_import_year_to_date_cost"] == pytest.approx(1.0)
    assert result["electricity_import_year_to_date_tariff_coverage"]["complete"] is True
    assert result["electricity_export_year_to_date_credit"] is None
    assert (
        result["electricity_export_year_to_date_tariff_coverage"]["reason"]
        == "daily_tariff_unavailable"
    )


@pytest.mark.asyncio
async def test_failed_daily_cache_preserves_month_usage_only(auth_mock):
    """Test a failed DAY stream keeps MONTH usage but not the new cost estimate."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    coordinator.data = {
        "yearly_period_start": "2026-01-01T00:00:00+00:00",
        "electricity_import_year_to_date": 10.0,
        "electricity_import_year_to_date_cost": 2.0,
        "electricity_import_year_to_date_tariff_coverage": {
            "complete": True,
            "required_intervals": 5,
            "matched_intervals": 5,
            "missing_intervals_count": 0,
            "missing_intervals": [],
        },
    }

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "electricity/cache" in url and "interval=DAY" in url:
            raise UpdateFailed("import year cache unavailable")
        if "production/cache" in url and "interval=DAY" in url:
            return {"data": [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 2.0}]}
        if "electricity/cache" in url and "interval=MONTH" in url:
            return {"data": [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 10.0}]}
        if "production/cache" in url and "interval=MONTH" in url:
            return {"data": [{"startDate": "2026-01-01T00:00:00.000Z", "usage": 2.0}]}
        if (
            "electricity/cache" in url or "production/cache" in url
        ) and "interval=HOUR" in url:
            return {"data": [{"startDate": "2026-04-20T10:00:00.000Z", "usage": 1.0}]}
        if "tarieven/electricity" in url and "interval=DAY" in url:
            return {
                "data": [
                    {
                        "date": "2026-01-01T00:00:00.000Z",
                        "values": {"allInPrijs": 10.0},
                    }
                ]
            }
        if "tarieven/electricity" in url:
            return {
                "data": [
                    {
                        "date": "2026-04-20T10:00:00.000Z",
                        "values": {"allInPrijs": 20.0},
                    }
                ]
            }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.2)
    assert result["electricity_import_year_to_date"] == 10.0
    assert result["electricity_import_year_to_date_cost"] is None
    assert (
        result["electricity_import_year_to_date_tariff_coverage"]["reason"]
        == "daily_usage_unavailable"
    )

    assert result["electricity_export_month_to_date_credit"] == pytest.approx(0.2)
    assert result["electricity_export_year_to_date"] == 2.0
    assert result["electricity_export_year_to_date_credit"] == pytest.approx(0.4)
    assert result["electricity_export_year_to_date_tariff_coverage"]["complete"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cached_year_usage", "current_usage", "expected_year_cost"),
    [(10.0, 1.0, None), (0.0, 0.0, 0.0)],
    ids=["nonzero-cache", "zero-cache"],
)
async def test_empty_month_cache_handles_cached_year_usage_safely(
    auth_mock, cached_year_usage, current_usage, expected_year_cost
):
    """Test an empty MONTH response distinguishes nonzero and zero cached usage."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    coordinator.data = {
        "yearly_period_start": "2026-01-01T00:00:00+00:00",
        "electricity_import_year_to_date": cached_year_usage,
    }

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {
                "data": [
                    {
                        "startDate": "2026-04-20T10:00:00.000Z",
                        "usage": current_usage,
                    }
                ]
            }
        if "production/cache" in url and "interval=HOUR" in url:
            return {"data": []}
        if "tarieven/electricity" in url:
            return {
                "data": [
                    {
                        "date": "2026-04-20T10:00:00.000Z",
                        "values": {"allInPrijs": 20.0},
                    }
                ]
            }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["electricity_import_month_to_date_cost"] == pytest.approx(
        current_usage * 0.2
    )
    assert result["electricity_import_year_to_date"] == cached_year_usage
    if expected_year_cost is None:
        assert result["electricity_import_year_to_date_cost"] is None
        assert (
            result["electricity_import_year_to_date_tariff_coverage"]["reason"]
            == "year_to_date_usage_unavailable"
        )
    else:
        assert result["electricity_import_year_to_date_cost"] == pytest.approx(
            expected_year_cost
        )
        assert (
            result["electricity_import_year_to_date_tariff_coverage"]["complete"]
            is True
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("year_cache_fails", [False, True], ids=["available", "failed"])
async def test_january_year_to_date_cost_equals_month_to_date(
    auth_mock, year_cache_fails
):
    """Test January needs no closed-month DAY tariff request."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    urls = []

    mock_now = datetime.datetime(2026, 1, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        if (
            year_cache_fails
            and ("electricity/cache" in url or "production/cache" in url)
            and "interval=DAY" in url
        ):
            raise UpdateFailed("year cache unavailable")
        if "electricity/cache" in url:
            return {"data": [{"startDate": "2026-01-20T10:00:00.000Z", "usage": 1.0}]}
        if "production/cache" in url or "gas/cache" in url:
            return {"data": []}
        if "tarieven/electricity" in url:
            return {
                "data": [
                    {
                        "date": "2026-01-20T10:00:00.000Z",
                        "values": {"allInPrijs": 20.0},
                    }
                ]
            }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.2)
    assert result["electricity_import_year_to_date_cost"] == pytest.approx(0.2)
    assert (
        result["electricity_import_year_to_date_tariff_coverage"]
        == result["electricity_import_tariff_coverage"]
    )
    assert not any("tarieven/" in url and "interval=DAY" in url for url in urls)
    assert not any("/cache" in url and "interval=DAY" in url for url in urls)


@pytest.mark.asyncio
async def test_january_gas_year_cost_uses_hourly_data_when_day_cache_fails(auth_mock):
    """Test January gas YTD stays available from the complete hourly period."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 1, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "gas/cache" in url and "interval=DAY" in url:
            raise UpdateFailed("gas year cache unavailable")
        if "gas/cache" in url and "interval=HOUR" in url:
            return {
                "data": [
                    {
                        "startDate": "2026-01-20T10:00:00.000Z",
                        "usage": 2.0,
                        "hasGap": False,
                        "vasteKosten": {"total": 3.0},
                    }
                ]
            }
        if "tarieven/gas" in url:
            return {
                "data": [
                    {
                        "date": "2026-01-20T10:00:00.000Z",
                        "values": {"allInPrijs": 120.0},
                    }
                ]
            }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["gas_month_to_date"] == 2.0
    assert result["gas_year_to_date"] == 2.0
    assert result["gas_month_to_date_cost"] == pytest.approx(2.4)
    assert result["gas_year_to_date_cost"] == pytest.approx(2.4)
    assert result["gas_year_to_date_tariff_coverage"] == result["gas_tariff_coverage"]
    assert result["gas_year_data_available"] is True


@pytest.mark.asyncio
async def test_missing_tariff_keeps_usage_but_makes_cost_incomplete(auth_mock):
    """Test nonzero usage without a tariff does not become a zero cost."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {
                "data": [
                    {"startDate": "2026-04-20T09:00:00.000Z", "usage": 1.0},
                    {"startDate": "2026-04-20T10:00:00.000Z", "usage": 0.0},
                    {"startDate": "2026-04-20T11:00:00.000Z", "usage": 2.0},
                ]
            }
        if "production/cache" in url and "interval=HOUR" in url:
            return {
                "data": [
                    {"startDate": "2026-04-20T09:00:00.000Z", "usage": 1.0},
                    {"startDate": "2026-04-20T10:00:00.000Z", "usage": 2.0},
                ]
            }
        if "tarieven/electricity" in url:
            return {
                "data": [
                    {
                        "date": "2026-04-20T09:00:00.000Z",
                        "values": {"allInPrijs": -5.0},
                    },
                    {
                        "date": "2026-04-20T10:00:00.000Z",
                        "values": {"allInPrijs": 0},
                    },
                    {
                        "date": "2026-04-20T11:00:00.000Z",
                        "values": {},
                    },
                ]
            }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["electricity_import_month_to_date"] == 3.0
    assert result["import_usage"] == 3.0
    assert result["electricity_import_month_to_date_cost"] is None
    assert result["import_cost"] is None
    assert result["electricity_month_to_date_total_cost"] is None
    assert result["total_cost"] is None
    assert result["electricity_import_tariff_coverage"] == {
        "complete": False,
        "required_intervals": 2,
        "matched_intervals": 1,
        "missing_intervals_count": 1,
        "missing_intervals": ["2026-04-20T11:00:00.000Z"],
    }

    assert result["electricity_export_month_to_date_credit"] == pytest.approx(-0.05)
    assert result["export_cost"] == pytest.approx(-0.05)
    assert result["electricity_export_tariff_coverage"]["complete"] is True
    assert result["electricity_export_tariff_coverage"]["required_intervals"] == 2
    assert result["electricity_export_tariff_coverage"]["matched_intervals"] == 2

    assert result["has_gas"] is False
    assert result["gas_fixed_cost_source"] == "not_applicable"
    assert result["gas_month_to_date_fixed_cost"] == 0.0


@pytest.mark.asyncio
async def test_tariffs_are_requested_only_for_days_with_nonzero_usage(auth_mock):
    """Test unused days do not cause tariff requests."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 4, 2, 12, tzinfo=datetime.timezone.utc)
    urls = []

    async def mock_fetch_side_effect(url, token):
        urls.append(url)
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {"data": [{"startDate": "2026-04-02T10:00:00.000Z", "usage": 1.0}]}
        if "tarieven/electricity" in url:
            if "startDate=2026-04-01" in url:
                return {
                    "data": [
                        {
                            "date": "2026-04-02T10:00:00.000Z",
                            "values": {"allInPrijs": 25.0},
                        }
                    ]
                }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.25)
    assert result["electricity_import_tariff_coverage"]["complete"] is True
    assert result["electricity_import_tariff_coverage"]["matched_intervals"] == 1
    tariff_urls = [url for url in urls if "tarieven/" in url]
    assert len(tariff_urls) == 1
    assert "startDate=2026-04-01T22:00:00.000Z" in tariff_urls[0]
    assert "endDate=2026-04-02T22:00:00.000Z" in tariff_urls[0]


@pytest.mark.asyncio
async def test_fixed_costs_are_unavailable_without_a_provider_figure(auth_mock):
    """No built-in constant replaces fixed costs the provider does not report."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "electricity/cache" in url and "interval=HOUR" in url:
            return {"data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 0.0}]}
        if "gas/cache" in url and "interval=HOUR" in url:
            return {"data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 0.0}]}
        if "gas/cache" in url and "interval=DAY" in url:
            return {"data": [{"startDate": "2026-04-01T00:00:00.000Z", "usage": 0.0}]}
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["has_gas"] is True
    assert result["gas_month_to_date"] == 0.0
    assert result["gas_month_to_date_cost"] == 0.0
    for commodity in ("electricity", "gas"):
        assert result[f"{commodity}_month_to_date_fixed_cost"] is None
        assert result[f"{commodity}_fixed_cost_source"] == "unavailable"
        assert result[f"{commodity}_month_to_date_total_cost"] is None


@pytest.mark.asyncio
async def test_known_gas_contract_can_have_empty_successful_cache(auth_mock):
    """Test an empty successful gas cache does not hide a known contract."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    coordinator.data = {"has_gas": True}

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["has_gas"] is True
    assert result["gas_month_to_date"] == 0.0
    assert result["gas_fixed_cost_source"] == "unavailable"
    assert result["gas_month_to_date_fixed_cost"] is None
    assert result["gas_month_to_date_total_cost"] is None
    assert result["gas_month_data_available"] is True


@pytest.mark.asyncio
async def test_gas_detection_expires_after_empty_new_year_caches(auth_mock):
    """Test historical gas detection does not remain sticky forever."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    coordinator.data = {
        "has_gas": True,
        "monthly_period_start": "2025-12-01T00:00:00+00:00",
        "yearly_period_start": "2025-01-01T00:00:00+00:00",
    }

    mock_now = datetime.datetime(2026, 1, 2, 12, tzinfo=datetime.timezone.utc)

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator,
            "_async_fetch_data",
            new_callable=AsyncMock,
            return_value={"data": []},
        ),
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        result = await coordinator._async_update_data_internal()

    assert result["has_gas"] is False
    assert result["gas_month_to_date"] == 0.0
    assert result["gas_year_to_date"] == 0.0
    assert result["gas_fixed_cost_source"] == "not_applicable"
    assert result["gas_month_to_date_fixed_cost"] == 0.0


@pytest.mark.asyncio
@pytest.mark.parametrize("gas_cache_fails", [False, True], ids=["empty", "failed"])
async def test_gas_cache_gap_reuses_same_period_values(auth_mock, gas_cache_fails):
    """Test an empty or failed gas refresh retains known same-period values."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    coordinator.data = {
        "has_gas": True,
        "monthly_period_start": "2026-04-01T00:00:00+00:00",
        "yearly_period_start": "2026-01-01T00:00:00+00:00",
        "gas_month_data_available": True,
        "gas_year_data_available": True,
        "gas_month_to_date": 4.5,
        "gas_month_to_date_cost": 5.5,
        "gas_month_to_date_fixed_cost": 6.5,
        "gas_month_to_date_total_cost": 12.0,
        "gas_tariff_coverage": {"complete": True},
        "gas_fixed_cost_source": "account_cache",
        "gas_year_to_date": 40.0,
        "gas_year_to_date_cost": 44.0,
        "gas_year_to_date_tariff_coverage": {
            "complete": True,
            "required_intervals": 40,
            "matched_intervals": 40,
            "missing_intervals_count": 0,
            "missing_intervals": [],
        },
    }

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if gas_cache_fails and "gas/cache" in url:
            raise UpdateFailed("temporary gas cache failure")
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["has_gas"] is True
    assert result["gas_month_to_date"] == 4.5
    assert result["gas_month_to_date_cost"] == 5.5
    assert result["gas_month_to_date_fixed_cost"] == 6.5
    assert result["gas_month_to_date_total_cost"] == 12.0
    assert result["gas_year_to_date"] == 40.0
    assert result["gas_year_to_date_cost"] is None
    assert result["gas_year_to_date_tariff_coverage"]["complete"] is False
    assert result["gas_fixed_cost_source"] == "account_cache"
    assert result["gas_month_data_available"] is True
    assert result["gas_year_data_available"] is True


@pytest.mark.asyncio
async def test_failed_gas_cache_does_not_reuse_previous_month(auth_mock):
    """Test a failed gas refresh never publishes prior-month values as current."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    coordinator.data = {
        "has_gas": True,
        "monthly_period_start": "2026-03-01T00:00:00+00:00",
        "yearly_period_start": "2026-01-01T00:00:00+00:00",
        "gas_month_data_available": True,
        "gas_year_data_available": True,
        "gas_month_to_date": 4.5,
        "gas_month_to_date_cost": 5.5,
        "gas_month_to_date_fixed_cost": 6.5,
        "gas_month_to_date_total_cost": 12.0,
        "gas_year_to_date": 40.0,
        "gas_year_to_date_cost": 44.0,
    }

    mock_now = datetime.datetime(2026, 4, 1, 0, 30, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "gas/cache" in url:
            raise UpdateFailed("temporary gas cache failure")
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["has_gas"] is True
    assert result["gas_month_to_date"] is None
    assert result["gas_month_to_date_cost"] is None
    assert result["gas_month_to_date_fixed_cost"] is None
    assert result["gas_month_to_date_total_cost"] is None
    assert result["gas_month_data_available"] is False
    assert result["gas_year_to_date"] == 40.0
    assert result["gas_year_to_date_cost"] is None
    assert result["gas_year_data_available"] is True


@pytest.mark.asyncio
async def test_failed_gas_cache_does_not_reuse_previous_year_cost(auth_mock):
    """Test a failed January refresh never republishes prior-year gas cost."""
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    coordinator.data = {
        "has_gas": True,
        "monthly_period_start": "2025-12-01T00:00:00+00:00",
        "yearly_period_start": "2025-01-01T00:00:00+00:00",
        "gas_month_data_available": True,
        "gas_year_data_available": True,
        "gas_month_to_date": 4.5,
        "gas_year_to_date": 40.0,
        "gas_year_to_date_cost": 44.0,
    }

    mock_now = datetime.datetime(2026, 1, 1, 0, 30, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "gas/cache" in url:
            raise UpdateFailed("temporary gas cache failure")
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert result["has_gas"] is True
    assert result["gas_year_to_date"] is None
    assert result["gas_year_to_date_cost"] is None
    assert result["gas_year_data_available"] is False
    assert result["gas_year_to_date_tariff_coverage"]["complete"] is False


@pytest.mark.asyncio
async def test_initial_gas_cache_failure_degrades_gracefully_and_recovers(auth_mock):
    """Test first setup succeeds with electricity when gas cache fails, then recovers."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)
    gas_should_fail = True

    async def mock_fetch_side_effect(url, token):
        if "gas/cache" in url:
            if gas_should_fail:
                raise UpdateFailed("temporary gas cache failure")
            if "interval=HOUR" in url:
                return {
                    "data": [
                        {
                            "date": "2026-04-01T00:00:00Z",
                            "usage": 2.5,
                            "price": 3.0,
                        }
                    ]
                }
        return {"data": []}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        first_result = await coordinator._async_update_data_internal()
        assert first_result["has_gas"] is False
        assert first_result["gas_month_to_date"] == 0.0
        assert first_result["gas_year_to_date"] == 0.0

        coordinator.data = first_result
        gas_should_fail = False
        second_result = await coordinator._async_update_data_internal()
        assert second_result["has_gas"] is True
        assert second_result["gas_month_data_available"] is True
        assert second_result["gas_month_to_date"] == 2.5


@pytest.mark.asyncio
async def test_pricing_keeps_local_day_rows_with_previous_utc_date(auth_mock):
    """Test local-day tariff rows are not dropped when their UTC date differs."""
    hass = MagicMock()
    config_entry = MagicMock()

    coordinator = ANWBPricingCoordinator(
        hass,
        auth_mock,
        config_entry,
        tariff_cache=coord_mod.TariffCache(None, "Europe/Amsterdam"),
    )
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 6, 15, 12, 0, 0, tzinfo=datetime.timezone.utc)
    cest = datetime.timezone(datetime.timedelta(hours=2))

    def as_cest(value):
        return value.astimezone(cest)

    async def mock_fetch_side_effect(url, token):
        if "tarieven/electricity" in url:
            return {
                "data": [
                    {
                        "date": "2026-06-14T22:00:00+00:00",
                        "values": {"allInPrijs": 20.0, "marktprijs": 10.0},
                    },
                    {
                        "date": "2026-06-15T22:00:00+00:00",
                        "values": {"allInPrijs": 30.0, "marktprijs": 20.0},
                    },
                    {
                        "date": "2026-06-16T22:00:00+00:00",
                        "values": {"allInPrijs": 40.0, "marktprijs": 30.0},
                    },
                ]
            }
        if "tarieven/gas" in url:
            return {
                "data": [
                    {
                        "date": "2026-06-14T22:00:00+00:00",
                        "values": {"allInPrijs": 120.0},
                    },
                    {
                        "date": "2026-06-15T22:00:00+00:00",
                        "values": {"allInPrijs": 130.0},
                    },
                    {
                        "date": "2026-06-16T22:00:00+00:00",
                        "values": {"allInPrijs": 140.0},
                    },
                ]
            }
        return {}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=as_cest),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
    ):
        mock_fetch.side_effect = mock_fetch_side_effect

        result = await coordinator._async_update_data_internal()

    assert result["prices_today"]["2026-06-14T22:00:00.000Z"] == 20.0
    assert result["prices_today"]["2026-06-15T22:00:00.000Z"] == 30.0
    assert "2026-06-16T22:00:00.000Z" not in result["prices_today"]

    assert result["market_prices_today"]["2026-06-14T22:00:00.000Z"] == 10.0
    assert result["market_prices_today"]["2026-06-15T22:00:00.000Z"] == 20.0
    assert "2026-06-16T22:00:00.000Z" not in result["market_prices_today"]

    assert result["gas_prices_today"]["2026-06-14T22:00:00.000Z"] == 120.0
    assert result["gas_prices_today"]["2026-06-15T22:00:00.000Z"] == 130.0
    assert "2026-06-16T22:00:00.000Z" not in result["gas_prices_today"]


@pytest.mark.asyncio
async def test_pricing_only_stores_numeric_tariffs(auth_mock):
    """Test missing tariffs are omitted while zero and negative values survive."""
    hass = MagicMock()
    coordinator = ANWBPricingCoordinator(hass, auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"

    mock_now = datetime.datetime(2026, 6, 15, 12, tzinfo=datetime.timezone.utc)

    async def mock_fetch_side_effect(url, token):
        if "tarieven/electricity" in url:
            return {
                "data": [
                    {
                        "date": "2026-06-15T09:00:00.000Z",
                        "values": {},
                    },
                    {
                        "date": "2026-06-15T10:00:00.000Z",
                        "values": {"allInPrijs": 0, "marktprijs": 0},
                    },
                    {
                        "date": "2026-06-15T11:00:00.000Z",
                        "values": {"allInPrijs": -5.0, "marktprijs": -10.0},
                    },
                    {
                        "date": "2026-06-15T12:00:00.000Z",
                        "values": {
                            "allInPrijs": "20.0",
                            "marktprijs": "10.0",
                        },
                    },
                ]
            }
        if "tarieven/gas" in url:
            return {
                "data": [
                    {
                        "date": "2026-06-15T09:00:00.000Z",
                        "values": {"allInPrijs": None},
                    },
                    {
                        "date": "2026-06-15T10:00:00.000Z",
                        "values": {"allInPrijs": 0},
                    },
                    {
                        "date": "2026-06-15T11:00:00.000Z",
                        "values": {"allInPrijs": -1.0},
                    },
                ]
            }
        return {}

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
    ):
        mock_fetch.side_effect = mock_fetch_side_effect
        result = await coordinator._async_update_data_internal()

    assert "2026-06-15T09:00:00.000Z" not in result["prices_today"]
    assert "2026-06-15T12:00:00.000Z" not in result["prices_today"]
    assert result["prices_today"]["2026-06-15T10:00:00.000Z"] == 0.0
    assert result["prices_today"]["2026-06-15T11:00:00.000Z"] == -5.0

    assert "2026-06-15T09:00:00.000Z" not in result["market_prices_today"]
    assert "2026-06-15T12:00:00.000Z" not in result["market_prices_today"]
    assert result["market_prices_today"]["2026-06-15T10:00:00.000Z"] == 0.0
    assert result["market_prices_today"]["2026-06-15T11:00:00.000Z"] == -10.0

    assert "2026-06-15T09:00:00.000Z" not in result["gas_prices_today"]
    assert result["gas_prices_today"]["2026-06-15T10:00:00.000Z"] == 0.0
    assert result["gas_prices_today"]["2026-06-15T11:00:00.000Z"] == -1.0


@pytest.mark.asyncio
async def test_pricing_keeps_previous_prices_when_the_shared_request_fails(auth_mock):
    """Today and tomorrow share a request; its failure drops no known price."""
    coordinator = ANWBPricingCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    known = {"2026-06-15T10:00:00.000Z": 20.0}
    coordinator.data = {
        "prices_today": known,
        "market_prices_today": known,
        "gas_prices_today": known,
    }
    mock_now = datetime.datetime(2026, 6, 15, 12, tzinfo=datetime.timezone.utc)

    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator,
            "_async_fetch_data",
            new_callable=AsyncMock,
            side_effect=UpdateFailed("temporary tariff failure"),
        ) as mock_fetch,
    ):
        result = await coordinator._async_update_data_internal()

    assert mock_fetch.await_count == 2  # one per commodity
    assert result["prices_today"] == known
    assert result["market_prices_today"] == known
    assert result["gas_prices_today"] == known


@pytest.mark.asyncio
async def test_pricing_drops_yesterday_after_midnight_without_a_fetch(auth_mock):
    """Complete prices need no request, but yesterday must still disappear."""
    coordinator = ANWBPricingCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    known = {
        f"2026-06-{day:02d}T{hour:02d}:00:00.000Z": 20.0
        for day in (15, 16)
        for hour in range(24)
    }
    coordinator.data = {
        "prices_today": dict(known),
        "market_prices_today": dict(known),
        "gas_prices_today": dict(known),
    }
    mock_now = datetime.datetime(2026, 6, 16, 0, 30, tzinfo=datetime.timezone.utc)

    with (
        patch.object(coord_mod.dt_util, "DEFAULT_TIME_ZONE", datetime.timezone.utc),
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(coord_mod.dt_util, "as_local", side_effect=lambda value: value),
        patch.object(
            coordinator, "_async_fetch_data", new_callable=AsyncMock
        ) as mock_fetch,
    ):
        result = await coordinator._async_update_data_internal()

    mock_fetch.assert_not_awaited()
    today = {key for key in known if key.startswith("2026-06-16")}
    for key in ("prices_today", "market_prices_today", "gas_prices_today"):
        assert set(result[key]) == today, key


@pytest.mark.asyncio
@pytest.mark.parametrize("commodity", ["electricity", "gas"])
async def test_failed_hourly_tariff_request_falls_back_to_cache(commodity):
    """Both commodities use cached hours when their request fails."""
    from custom_components.anwb_energie_account import tariff_loading

    day = datetime.date(2026, 6, 15)
    cached = tariff_loading.HourlyTariffData({"2026-06-15T10:00:00.000Z": 20.0})
    cache = MagicMock()
    cache.async_get_hourly_day = AsyncMock(side_effect=UpdateFailed("boom"))
    cache.async_get_cached_hourly_day = AsyncMock(return_value=cached)

    result = await tariff_loading._async_load_hourly_day(
        cache, MagicMock(), commodity, day, reported=set()
    )

    assert result is cached
    cache.async_get_cached_hourly_day.assert_awaited_once_with(commodity, day)


@pytest.mark.asyncio
async def test_graphql_auth_errors_refresh_kraken_token(auth_mock):
    """Test GraphQL HTTP 200 auth errors trigger the token refresh path."""
    hass = MagicMock()
    config_entry = MagicMock()

    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, config_entry)

    class MockResponse:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        def raise_for_status(self):
            return None

        async def json(self):
            return {
                "data": {"viewer": None},
                "errors": [
                    {
                        "message": "Unauthorized",
                        "extensions": {"errorType": "AUTHORIZATION"},
                    }
                ],
            }

    auth_mock.websession.post = MagicMock(return_value=MockResponse())

    with pytest.raises(UpdateFailed, match="Kraken token expired"):
        await coordinator._async_get_account_info("expired_token")


@pytest.mark.asyncio
async def test_insert_statistics_backfills_gaps_and_updates_later_sums(auth_mock):
    """Test statistics repair a missing row instead of skipping past it."""
    hass = MagicMock()
    config_entry = MagicMock()

    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, config_entry)
    coordinator.hass = hass
    coordinator._account_number = "12345"

    statistic_id = "anwb_energie_account:import_usage_12345"
    recorder = MagicMock()
    recorder.async_add_executor_job = AsyncMock(
        return_value={
            statistic_id: [
                {
                    "start": datetime.datetime(
                        2026, 4, 20, 10, tzinfo=datetime.timezone.utc
                    ).timestamp(),
                    "sum": 10.0,
                },
                {
                    "start": datetime.datetime(
                        2026, 4, 20, 12, tzinfo=datetime.timezone.utc
                    ).timestamp(),
                    "sum": 20.0,
                },
            ]
        }
    )

    class StatisticData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class StatisticMetaData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    recorded = {}

    def add_statistics(hass, metadata, statistics):
        recorded[metadata.statistic_id] = statistics

    with (
        patch.object(statistics_import, "get_instance", return_value=recorder),
        patch.object(statistics_import, "StatisticData", StatisticData),
        patch.object(statistics_import, "StatisticMetaData", StatisticMetaData),
        patch.object(statistics_import, "StatisticMeanType", SimpleNamespace(NONE="none")),
        patch.object(
            statistics_import, "async_add_external_statistics", side_effect=add_statistics
        ),
    ):
        await coordinator._insert_statistics(
            [
                {"startDate": "2026-04-20T11:00:00.000Z", "usage": 1.0},
                {"startDate": "2026-04-20T12:00:00.000Z", "usage": 1.0},
                {"startDate": "2026-04-20T13:00:00.000Z", "usage": 1.0},
            ],
            [],
            {},
            [],
            {},
            export_price_map={},
        )

    assert [row.start.hour for row in recorded[statistic_id]] == [11, 12, 13]
    assert [row.sum for row in recorded[statistic_id]] == [11.0, 12.0, 13.0]


@pytest.mark.asyncio
async def test_cost_statistics_stop_at_tariff_gap_and_backfill(auth_mock):
    """Test cost statistics wait at a tariff gap while usage continues."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator.hass = hass
    coordinator._account_number = "12345"

    import_data = [
        {"startDate": "2026-04-20T10:00:00.000Z", "usage": 1.0},
        {"startDate": "2026-04-20T11:00:00.000Z", "usage": 1.0},
        {"startDate": "2026-04-20T12:00:00.000Z", "usage": 1.0},
    ]
    incomplete_prices = {
        "2026-04-20T10:00:00.000Z": 20.0,
        "2026-04-20T12:00:00.000Z": 40.0,
    }
    complete_prices = {
        **incomplete_prices,
        "2026-04-20T11:00:00.000Z": 30.0,
    }

    class StatisticData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class StatisticMetaData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    recorded = {}

    def add_statistics(hass, metadata, statistics):
        recorded.setdefault(metadata.statistic_id, []).extend(statistics)

    recorder = MagicMock()
    recorder.async_add_executor_job = AsyncMock(return_value={})

    with (
        patch.object(statistics_import, "get_instance", return_value=recorder),
        patch.object(statistics_import, "StatisticData", StatisticData),
        patch.object(statistics_import, "StatisticMetaData", StatisticMetaData),
        patch.object(statistics_import, "StatisticMeanType", SimpleNamespace(NONE="none")),
        patch.object(
            statistics_import, "async_add_external_statistics", side_effect=add_statistics
        ),
    ):
        await coordinator._insert_statistics(
            import_data,
            [],
            incomplete_prices,
            [],
            {},
            export_price_map={},
        )

        usage_id = "anwb_energie_account:import_usage_12345"
        cost_id = "anwb_energie_account:import_cost_12345"

        assert [row.start.hour for row in recorded[usage_id]] == [10, 11, 12]
        assert [row.start.hour for row in recorded[cost_id]] == [10]
        assert recorded[cost_id][0].state == pytest.approx(0.2)

        async def existing_statistics(*args):
            statistic_id = next(iter(args[4]))
            rows = recorded.get(statistic_id, [])
            if not rows:
                return {}
            return {
                statistic_id: [
                    {"start": row.start.timestamp(), "sum": row.sum} for row in rows
                ]
            }

        recorder.async_add_executor_job.side_effect = existing_statistics

        await coordinator._insert_statistics(
            import_data,
            [],
            complete_prices,
            [],
            {},
            export_price_map={},
        )

    assert [row.start.hour for row in recorded[cost_id]] == [10, 11, 12]
    assert [row.state for row in recorded[cost_id]] == pytest.approx([0.2, 0.3, 0.4])
    assert [row.sum for row in recorded[cost_id]] == pytest.approx([0.2, 0.5, 0.9])


@pytest.mark.asyncio
async def test_cost_statistics_repair_legacy_zero_tariff_rows(auth_mock):
    """Test rows understated by the former missing-price fallback are repaired."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator.hass = hass
    coordinator._account_number = "12345"

    import_data = [
        {"startDate": "2026-04-20T10:00:00.000Z", "usage": 1.0},
        {"startDate": "2026-04-20T11:00:00.000Z", "usage": 1.0},
        {"startDate": "2026-04-20T12:00:00.000Z", "usage": 1.0},
    ]
    prices = {
        "2026-04-20T10:00:00.000Z": 20.0,
        "2026-04-20T11:00:00.000Z": 30.0,
        "2026-04-20T12:00:00.000Z": 40.0,
    }
    cost_id = "anwb_energie_account:import_cost_12345"
    old_rows = [
        {
            "start": datetime.datetime(
                2026, 4, 20, 9, tzinfo=datetime.timezone.utc
            ).timestamp(),
            "state": 1.0,
            "sum": 10.0,
        },
        {
            "start": datetime.datetime(
                2026, 4, 20, 10, tzinfo=datetime.timezone.utc
            ).timestamp(),
            "state": 0.2,
            "sum": 10.2,
        },
        {
            "start": datetime.datetime(
                2026, 4, 20, 11, tzinfo=datetime.timezone.utc
            ).timestamp(),
            "state": 0.0,
            "sum": 10.2,
        },
        {
            "start": datetime.datetime(
                2026, 4, 20, 12, tzinfo=datetime.timezone.utc
            ).timestamp(),
            "state": 0.4,
            "sum": 10.6,
        },
    ]

    class StatisticData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class StatisticMetaData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    recorder = MagicMock()

    async def existing_statistics(*args):
        if not isinstance(args[4], set):
            return {}  # get_last_statistics fallback
        statistic_id = next(iter(args[4]))
        return {cost_id: old_rows} if statistic_id == cost_id else {}

    recorder.async_add_executor_job = AsyncMock(side_effect=existing_statistics)
    recorded = {}

    def add_statistics(hass, metadata, statistics):
        recorded[metadata.statistic_id] = statistics

    with (
        patch.object(statistics_import, "get_instance", return_value=recorder),
        patch.object(statistics_import, "StatisticData", StatisticData),
        patch.object(statistics_import, "StatisticMetaData", StatisticMetaData),
        patch.object(statistics_import, "StatisticMeanType", SimpleNamespace(NONE="none")),
        patch.object(
            statistics_import, "async_add_external_statistics", side_effect=add_statistics
        ),
    ):
        await coordinator._insert_statistics(
            import_data,
            [],
            prices,
            [],
            {},
            export_price_map={},
        )

    assert [row.start.hour for row in recorded[cost_id]] == [11, 12]
    assert [row.state for row in recorded[cost_id]] == pytest.approx([0.3, 0.4])
    assert [row.sum for row in recorded[cost_id]] == pytest.approx([10.5, 10.9])


@pytest.mark.asyncio
async def test_dns_failure_grace_period(auth_mock):
    """Test coordinator handles DNS failure with 24h grace period."""
    hass = MagicMock()
    config_entry = MagicMock()

    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, config_entry)
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"

    import custom_components.anwb_energie_account.coordinator as coord_mod

    mock_data = {"test": "data"}
    coordinator.data = mock_data

    last_success = datetime.datetime(
        2026, 5, 18, 12, 0, 0, tzinfo=datetime.timezone.utc
    )
    coordinator.last_successful_update = last_success

    with patch.object(
        coordinator,
        "_async_update_data_internal",
        side_effect=UpdateFailed("DNS failure"),
    ):
        # 1. Test within 24 hours (e.g. 1 hour later)
        mock_now = last_success + datetime.timedelta(hours=1)
        with patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now):
            result = await coordinator._async_update_data()
            assert result == mock_data
            assert coordinator.last_successful_update == last_success

        # 2. Test after 24 hours (e.g. 25 hours later)
        mock_now = last_success + datetime.timedelta(hours=25)
        with patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now):
            with pytest.raises(UpdateFailed):
                await coordinator._async_update_data()

        # 3. Test regular failure (not DNS) within 24 hours
        mock_now = last_success + datetime.timedelta(hours=1)
        with patch.object(
            coordinator,
            "_async_update_data_internal",
            side_effect=UpdateFailed("Some other error"),
        ):
            with patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now):
                with pytest.raises(UpdateFailed):
                    await coordinator._async_update_data()


def test_build_export_price_map_transitions_at_net_metering_cutoff():
    """Export price map uses all-in price before 2027 and market price after."""
    # 2026-12-31T22:00:00Z is 2026-12-31T23:00:00+01:00 (before cutoff)
    # 2026-12-31T23:00:00Z is 2027-01-01T00:00:00+01:00 (cutoff exact)
    # 2027-01-01T00:00:00Z is 2027-01-01T01:00:00+01:00 (after cutoff)
    all_in = {
        "2026-12-31T22:00:00.000Z": 25.0,
        "2026-12-31T23:00:00.000Z": 30.0,
        "2027-01-01T00:00:00.000Z": 35.0,
    }
    market = {
        "2026-12-31T22:00:00.000Z": 10.0,
        "2026-12-31T23:00:00.000Z": 12.0,
        "2027-01-01T00:00:00.000Z": 15.0,
    }

    result = tariffs.build_export_price_map(all_in, market)

    assert result["2026-12-31T22:00:00.000Z"] == 25.0
    assert result["2026-12-31T23:00:00.000Z"] == 12.0
    assert result["2027-01-01T00:00:00.000Z"] == 15.0


def test_build_daily_export_price_map_transitions_at_net_metering_cutoff():
    """Daily export price map uses all-in before 2027-01-01 and market from 2027-01-01."""
    all_in = {
        "2026-12-31": 25.0,
        "2027-01-01": 30.0,
        "2027-01-02": 35.0,
    }
    market = {
        "2026-12-31": 10.0,
        "2027-01-01": 12.0,
        "2027-01-02": 15.0,
    }

    result = tariffs.build_daily_export_price_map(all_in, market)

    assert result["2026-12-31"] == 25.0
    assert result["2027-01-01"] == 12.0
    assert result["2027-01-02"] == 15.0


def test_build_export_price_map_handles_negative_market_price():
    """Export price map correctly preserves negative market prices after cutoff."""
    all_in = {"2027-06-01T12:00:00.000Z": 10.0}
    market = {"2027-06-01T12:00:00.000Z": -5.0}

    result = tariffs.build_export_price_map(all_in, market)
    assert result["2027-06-01T12:00:00.000Z"] == -5.0


@pytest.mark.asyncio
async def test_insert_statistics_missing_export_market_price_logs_warning(auth_mock, caplog):
    """Post-cutoff missing export market tariff logs a warning."""
    import logging

    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator.hass = hass
    coordinator._account_number = "12345"

    export_data = [{"startDate": "2027-01-01T10:00:00.000Z", "usage": 2.0}]
    recorder = MagicMock()
    recorder.async_add_executor_job = AsyncMock(return_value={})

    with (
        patch.object(statistics_import, "get_instance", return_value=recorder),
        patch.object(statistics_import, "StatisticData", MagicMock()),
        patch.object(statistics_import, "StatisticMetaData", MagicMock()),
        patch.object(statistics_import, "StatisticMeanType", SimpleNamespace(NONE="none")),
        patch.object(statistics_import, "async_add_external_statistics", MagicMock()),
        caplog.at_level(logging.WARNING),
    ):
        await coordinator._insert_statistics(
            [],
            export_data,
            {},
            [],
            {},
            export_price_map={},
        )

    assert "Missing electricity market tariff for export statistics insertion" in caplog.text


@pytest.mark.asyncio
async def test_insert_statistics_negative_export_market_price(auth_mock):
    """Negative export market price results in negative export cost statistics."""
    hass = MagicMock()
    coordinator = ANWBConsumptionCoordinator(hass, auth_mock, MagicMock())
    coordinator.hass = hass
    coordinator._account_number = "12345"

    export_data = [{"startDate": "2027-01-01T12:00:00.000Z", "usage": 2.0}]
    export_price_map = {"2027-01-01T12:00:00.000Z": -10.0}

    class StatisticData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class StatisticMetaData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    recorded = {}

    def add_statistics(hass, metadata, statistics):
        recorded.setdefault(metadata.statistic_id, []).extend(statistics)

    recorder = MagicMock()
    recorder.async_add_executor_job = AsyncMock(return_value={})

    with (
        patch.object(statistics_import, "get_instance", return_value=recorder),
        patch.object(statistics_import, "StatisticData", StatisticData),
        patch.object(statistics_import, "StatisticMetaData", StatisticMetaData),
        patch.object(statistics_import, "StatisticMeanType", SimpleNamespace(NONE="none")),
        patch.object(
            statistics_import, "async_add_external_statistics", side_effect=add_statistics
        ),
    ):
        await coordinator._insert_statistics(
            [],
            export_data,
            {},
            [],
            {},
            export_price_map=export_price_map,
        )

    cost_id = "anwb_energie_account:export_cost_12345"
    assert recorded[cost_id][0].state == pytest.approx(-0.2)


AMSTERDAM = ZoneInfo("Europe/Amsterdam")


def _kraken_days(
    start,
    end_inclusive,
    used,
    *,
    standing=0.0,
):
    """Return contiguous Kraken days; ``used`` maps a date to (kWh, variable €)."""
    days = []
    current = start
    while current <= end_inclusive:
        usage, variable = used.get(current, (0.0, 0.0))
        days.append(KrakenDailyCost(current, usage, variable, standing, True))
        current += datetime.timedelta(days=1)
    return days


def _account_overview_response(url: str) -> dict[str, Any] | None:
    """Answer the three optional account endpoints like ANWB did."""
    if url.endswith("/state-of-account"):
        return {"lastReadingReceivedAt": "2026-04-20T07:40:16.397Z", "errors": []}
    if url.endswith("/v0/accounts/12345"):
        return {"maandbedrag": 15, "validFrom": "2025-12-31T23:00:00+00:00"}
    if "/tussenstand?" in url:
        return {
            "tussenstand": {
                "status": "AVAILABLE",
                "maandbedrag": {"current": "15.00", "proposed": "15.00"},
                "annualBill": {
                    "date": "2026-12-31T23:00:00Z",
                    "prediction": "99.25",
                    "remainingBillingMonths": 0,
                },
            }
        }
    return None


def _april_account_cache(url, token, *, import_jan=30.0, export_jan=10.0):
    """Account cache for 20 April 2026: Jan + Apr usage, tail on 20 April."""
    if (overview := _account_overview_response(url)) is not None:
        return overview
    if "/cache" in url and "interval=HOUR" in url:
        if "electricity/cache" in url:
            return {
                "data": [
                    {"startDate": "2026-04-01T10:00:00.000Z", "usage": 2.0},
                    {"startDate": "2026-04-20T10:00:00.000Z", "usage": 1.0},
                ]
            }
        if "production/cache" in url:
            return {
                "data": [
                    {"startDate": "2026-04-01T11:00:00.000Z", "usage": 5.0},
                    {"startDate": "2026-04-20T11:00:00.000Z", "usage": 2.0},
                ]
            }
        return {"data": []}
    if "/cache" in url and "interval=MONTH" in url:
        if "electricity/cache" in url:
            return {
                "data": [
                    {"startDate": "2025-12-31T23:00:00.000Z", "usage": import_jan},
                    {"startDate": "2026-03-31T22:00:00.000Z", "usage": 3.0},
                ]
            }
        if "production/cache" in url:
            return {
                "data": [
                    {"startDate": "2025-12-31T23:00:00.000Z", "usage": export_jan},
                    {"startDate": "2026-03-31T22:00:00.000Z", "usage": 7.0},
                ]
            }
        return {"data": []}
    if "/cache" in url and "interval=DAY" in url:
        if "electricity/cache" in url:
            return {
                "data": [{"startDate": "2025-12-31T23:00:00.000Z", "usage": import_jan}]
            }
        if "production/cache" in url:
            return {
                "data": [{"startDate": "2025-12-31T23:00:00.000Z", "usage": export_jan}]
            }
        return {"data": []}
    if "tarieven/electricity" in url and "interval=HOUR" in url:
        return {
            "data": [
                *_complete_amsterdam_hourly_tariffs(
                    datetime.date(2026, 4, 1), all_in_price=20.0, market_price=8.0
                ),
                *_complete_amsterdam_hourly_tariffs(
                    datetime.date(2026, 4, 20), all_in_price=20.0, market_price=8.0
                ),
            ]
        }
    return {"data": []}


def _april_kraken(*, import_jan=30.0, last_day=datetime.date(2026, 4, 19), apr_1=2.0):
    import_days = _kraken_days(
        datetime.date(2026, 1, 1),
        last_day,
        {
            datetime.date(2026, 1, 1): (import_jan, 6.0),
            datetime.date(2026, 4, 1): (apr_1, 0.5),
        },
        standing=-0.5,
    )
    export_days = _kraken_days(
        datetime.date(2026, 1, 1),
        last_day,
        {
            datetime.date(2026, 1, 1): (10.0, -1.5),
            datetime.date(2026, 4, 1): (5.0, -0.6),
        },
    )

    async def fetch(direction, start, end_exclusive):
        assert start == datetime.date(2026, 1, 1)
        assert end_exclusive == datetime.date(2026, 4, 21)
        return import_days if direction == "CONSUMPTION" else export_days

    return fetch


async def _run_april_update(coordinator, kraken_fetch, cache=_april_account_cache):
    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)
    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(AMSTERDAM),
        ),
        patch.object(coordinator, "_async_fetch_data", new_callable=AsyncMock) as fetch,
        patch.object(
            coordinator.kraken_costs,
            "async_fetch_daily_costs",
            new_callable=AsyncMock,
        ) as kraken,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        fetch.side_effect = cache
        kraken.side_effect = kraken_fetch
        return await coordinator._async_update_data_internal()


def _april_coordinator(auth_mock):
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._kraken_token = "mock_kraken_token"
    coordinator._account_number = "12345"
    coordinator._account_address = "Mock Address"
    return coordinator


@pytest.mark.asyncio
async def test_kraken_statistics_replace_calculated_electricity_costs(auth_mock):
    """Kraken daily costs cover closed days; the hourly tail is calculated."""
    coordinator = _april_coordinator(auth_mock)

    result = await _run_april_update(coordinator, _april_kraken())

    # April: Kraken 0.50 + tail 1 kWh × €0.20.
    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.7)
    # Kraken reports generation as -0.60; tail 2 kWh × €0.20 (all-in in 2026).
    assert result["electricity_export_month_to_date_credit"] == pytest.approx(1.0)
    assert result["electricity_import_year_to_date_cost"] == pytest.approx(6.7)
    assert result["electricity_export_year_to_date_credit"] == pytest.approx(2.5)
    # Standing charges for 1-19 April, not the hardcoded fallback.
    assert result["electricity_month_to_date_fixed_cost"] == pytest.approx(-9.5)
    assert result["electricity_fixed_cost_source"] == "kraken_statistics"
    assert result["electricity_month_to_date_total_cost"] == pytest.approx(-9.8)
    assert result["electricity_cost_source"] == "kraken_statistics"
    assert result["electricity_provider_costs_status"] == "ok"
    assert result["electricity_provider_costs_through"] == "2026-04-19"
    assert result["electricity_year_to_date_cost_calculation_method"] == (
        "kraken_daily_statistics_hourly_tail"
    )
    # Gas keeps its own calculation, so the shared key is unchanged.
    assert result["year_to_date_cost_calculation_method"] == (
        "daily_closed_months_hourly_current_month"
    )
    coverage = result["electricity_import_tariff_coverage"]
    assert coverage["complete"] is True
    assert coverage["required_intervals"] == 20  # 19 Kraken days + 1 tail hour
    assert coverage["provider_costs_through"] == "2026-04-19"
    assert result["electricity_import_year_to_date_tariff_coverage"][
        "required_intervals"
    ] == 110


@pytest.mark.asyncio
async def test_kraken_closed_month_usage_mismatch_keeps_calculated_costs(auth_mock):
    """Kraken totals that disagree with the account cache are not used."""
    coordinator = _april_coordinator(auth_mock)

    result = await _run_april_update(coordinator, _april_kraken(import_jan=29.0))

    assert result["electricity_cost_source"] == "calculated"
    assert result["electricity_provider_costs_status"] == (
        "closed_month_usage_mismatch"
    )
    assert result["electricity_fixed_cost_source"] == "unavailable"
    assert result["electricity_month_to_date_total_cost"] is None
    # Calculated: 3 kWh × €0.20.
    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.6)


@pytest.mark.asyncio
async def test_kraken_current_month_usage_mismatch_keeps_calculated_costs(
    auth_mock,
):
    """Covered current-month days must match the hourly account cache."""
    coordinator = _april_coordinator(auth_mock)

    result = await _run_april_update(coordinator, _april_kraken(apr_1=1.5))

    assert result["electricity_cost_source"] == "calculated"
    assert result["electricity_provider_costs_status"] == (
        "current_month_usage_mismatch"
    )


@pytest.mark.asyncio
async def test_kraken_missing_closed_day_keeps_calculated_costs(auth_mock):
    """Closed months cannot be completed from hourly data."""
    coordinator = _april_coordinator(auth_mock)

    result = await _run_april_update(
        coordinator,
        _april_kraken(last_day=datetime.date(2026, 3, 30)),
    )

    assert result["electricity_cost_source"] == "calculated"
    assert result["electricity_provider_costs_status"] == "closed_days_incomplete"


@pytest.mark.asyncio
async def test_kraken_failure_reuses_last_statistics_of_same_year(auth_mock):
    """A transient Kraken failure keeps the last complete statistics."""
    coordinator = _april_coordinator(auth_mock)
    await _run_april_update(coordinator, _april_kraken())

    async def failing(direction, start, end_exclusive):
        raise KrakenCostError("temporary")

    result = await _run_april_update(coordinator, failing)

    assert result["electricity_cost_source"] == "kraken_statistics"
    assert result["electricity_import_year_to_date_cost"] == pytest.approx(6.7)


@pytest.mark.asyncio
async def test_kraken_failure_without_previous_statistics(auth_mock):
    """Without earlier statistics, a Kraken failure keeps calculated costs."""
    coordinator = _april_coordinator(auth_mock)

    async def failing(direction, start, end_exclusive):
        raise KrakenCostError("unavailable")

    result = await _run_april_update(coordinator, failing)

    assert result["electricity_cost_source"] == "calculated"
    assert result["electricity_provider_costs_status"] == "fetch_failed"
    assert result["electricity_provider_costs_through"] is None


class _FakeResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status = status
        self.raise_for_status = MagicMock()
        if status >= 400:
            self.raise_for_status.side_effect = ClientResponseError(
                MagicMock(), (), status=status, message="rejected"
            )

    async def json(self):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False


@pytest.mark.asyncio
async def test_fetch_kraken_daily_costs_follows_pages(auth_mock):
    """The fetcher sends the account, local range and cursor, and pages."""
    coordinator = _april_coordinator(auth_mock)

    def page(day, cursor):
        return {
            "data": {
                "account": {
                    "properties": [
                        {
                            "measurements": {
                                "pageInfo": {
                                    "hasNextPage": cursor is not None,
                                    "endCursor": cursor,
                                },
                                "edges": [
                                    {
                                        "node": {
                                            "value": "1.0",
                                            "startAt": f"{day}T00:00:00+02:00",
                                            "metaData": {
                                                "statistics": [
                                                    {
                                                        "type": "CONSUMPTION_COST",
                                                        "costInclTax": {
                                                            "estimatedAmount": "25"
                                                        },
                                                    }
                                                ]
                                            },
                                        }
                                    }
                                ],
                            }
                        }
                    ]
                }
            }
        }

    responses = [
        _FakeResponse(page("2026-04-01", "c1")),
        _FakeResponse(page("2026-04-02", None)),
    ]
    auth_mock.websession.post = MagicMock(side_effect=responses)

    with patch.object(
        kraken_cost_source,
        "configured_time_zone_name",
        return_value="Europe/Amsterdam",
    ):
        days = await REAL_FETCH_KRAKEN_DAILY_COSTS(
            coordinator.kraken_costs,
            "GENERATION",
            datetime.date(2026, 4, 1),
            datetime.date(2026, 4, 3),
        )

    assert [day.day for day in days] == [
        datetime.date(2026, 4, 1),
        datetime.date(2026, 4, 2),
    ]
    assert days[0].variable_cost == pytest.approx(0.25)
    first_call, second_call = auth_mock.websession.post.call_args_list
    assert first_call.args[0] == GRAPHQL_URL
    assert first_call.kwargs["headers"]["Authorization"] == "Bearer mock_kraken_token"
    variables = first_call.kwargs["json"]["variables"]
    assert variables["accountNumber"] == "12345"
    assert variables["direction"] == "GENERATION"
    assert variables["startAt"] == "2026-04-01T00:00:00+02:00"
    assert variables["endAt"] == "2026-04-03T00:00:00+02:00"
    assert variables["after"] is None
    assert second_call.kwargs["json"]["variables"]["after"] == "c1"
    for response in responses:
        response.raise_for_status.assert_called_once_with()


@pytest.mark.asyncio
async def test_fetch_kraken_daily_costs_limits_pages(auth_mock):
    """A cursor that never ends raises instead of looping forever."""
    coordinator = _april_coordinator(auth_mock)
    endless = {
        "data": {
            "account": {
                "properties": [
                    {
                        "measurements": {
                            "pageInfo": {"hasNextPage": True, "endCursor": "again"},
                            "edges": [],
                        }
                    }
                ]
            }
        }
    }
    auth_mock.websession.post = MagicMock(
        side_effect=lambda *args, **kwargs: _FakeResponse(endless)
    )

    with pytest.raises(KrakenCostError):
        await REAL_FETCH_KRAKEN_DAILY_COSTS(
            coordinator.kraken_costs,
            "CONSUMPTION",
            datetime.date(2026, 4, 1),
            datetime.date(2026, 4, 3),
        )
    assert auth_mock.websession.post.call_count == KRAKEN_MAX_PAGES


@pytest.mark.asyncio
async def test_failed_market_retry_keeps_cached_all_in_costs(auth_mock, caplog):
    clock = SimpleNamespace(
        value=datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)
    )
    cache = coord_mod.TariffCache(
        None, "Europe/Amsterdam", clock=lambda: clock.value
    )
    local_day = datetime.date(2026, 4, 1)
    partial = tariffs.hourly_tariff_data(
        _complete_amsterdam_hourly_tariffs(local_day, all_in_price=20.0)
    )
    await cache.async_get_hourly_day(
        "electricity", local_day, AsyncMock(return_value=partial)
    )
    clock.value += datetime.timedelta(minutes=31)
    coordinator = _april_coordinator(auth_mock)
    coordinator.tariff_cache = cache
    failed_retries = []

    def fetch(url, token):
        if "tarieven/electricity?" in url and "startDate=2026-03-31" in url:
            failed_retries.append(url)
            raise UpdateFailed("temporary market-price failure")
        return _april_account_cache(url, token)

    result = await _run_april_update(
        coordinator,
        AsyncMock(side_effect=KrakenCostError("not available")),
        cache=fetch,
    )

    assert len(failed_retries) == 1
    assert "temporary market-price failure" in caplog.text
    assert result["electricity_cost_source"] == "calculated"
    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.6)
    assert result["electricity_import_tariff_coverage"]["complete"] is True


@pytest.mark.asyncio
async def test_kraken_graphql_http_401_refreshes_token_and_retries(auth_mock):
    """Kraken GraphQL HTTP 401 triggers token refresh and retries the update."""
    coordinator = _april_coordinator(auth_mock)
    coordinator._kraken_token = "stale_token"
    fresh_token = "fresh_token_123"
    coordinator._async_get_kraken_token = AsyncMock(return_value=fresh_token)

    days = {
        "CONSUMPTION": _kraken_days(
            datetime.date(2026, 1, 1),
            datetime.date(2026, 4, 19),
            {datetime.date(2026, 1, 1): (30.0, 6.0), datetime.date(2026, 4, 1): (2.0, 0.5)},
            standing=-0.5,
        ),
        "GENERATION": _kraken_days(
            datetime.date(2026, 1, 1),
            datetime.date(2026, 4, 19),
            {datetime.date(2026, 1, 1): (10.0, -1.5), datetime.date(2026, 4, 1): (5.0, -0.6)},
        ),
    }

    def _graphql_server(url, *, json=None, headers=None):
        if headers.get("Authorization") == "Bearer stale_token":
            return _FakeResponse(None, status=401)
        direction = json["variables"]["direction"]
        return _FakeResponse(
            {
                "data": {
                    "account": {
                        "properties": [
                            {
                                "measurements": {
                                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                                    "edges": [
                                        {
                                            "node": {
                                                "value": day.usage,
                                                "startAt": datetime.datetime.combine(
                                                    day.day,
                                                    datetime.time.min,
                                                    tzinfo=datetime.timezone.utc,
                                                ).isoformat(),
                                                "metaData": {
                                                    "statistics": [
                                                        {
                                                            "type": "CONSUMPTION_COST",
                                                            "costInclTax": {
                                                                "estimatedAmount": int(
                                                                    day.variable_cost * 100
                                                                )
                                                            },
                                                        },
                                                        {
                                                            "type": "STANDING_CHARGE_COST",
                                                            "costInclTax": {
                                                                "estimatedAmount": int(
                                                                    day.standing_charge * 100
                                                                )
                                                            },
                                                        },
                                                    ]
                                                },
                                            }
                                        }
                                        for day in days[direction]
                                    ],
                                }
                            }
                        ]
                    }
                }
            }
        )

    auth_mock.websession.post = MagicMock(side_effect=_graphql_server)

    with (
        patch.object(
            coord_mod.dt_util,
            "utcnow",
            return_value=datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc),
        ),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(AMSTERDAM),
        ),
        patch.object(
            kraken_cost_source, "configured_time_zone_name", return_value="Europe/Amsterdam"
        ),
        patch.object(
            KrakenCostSource,
            "async_fetch_daily_costs",
            REAL_FETCH_KRAKEN_DAILY_COSTS,
        ),
        patch.object(coordinator, "_async_fetch_data", new_callable=AsyncMock) as fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        fetch.side_effect = _april_account_cache
        result = await coordinator._async_update_data()

    assert coordinator._kraken_token == fresh_token
    assert coordinator._async_get_kraken_token.call_count == 1
    assert result["electricity_cost_source"] == "kraken_statistics"
    assert result["electricity_import_month_to_date_cost"] == pytest.approx(0.7)


@pytest.mark.asyncio
async def test_kraken_graphql_auth_payload_refreshes_token_and_retries(auth_mock):
    """Kraken GraphQL HTTP 200 auth error triggers token refresh and retries."""
    coordinator = _april_coordinator(auth_mock)
    coordinator._kraken_token = "stale_token"
    fresh_token = "fresh_token_456"
    coordinator._async_get_kraken_token = AsyncMock(return_value=fresh_token)

    days = {
        "CONSUMPTION": _kraken_days(
            datetime.date(2026, 1, 1),
            datetime.date(2026, 4, 19),
            {datetime.date(2026, 1, 1): (30.0, 6.0), datetime.date(2026, 4, 1): (2.0, 0.5)},
            standing=-0.5,
        ),
        "GENERATION": _kraken_days(
            datetime.date(2026, 1, 1),
            datetime.date(2026, 4, 19),
            {datetime.date(2026, 1, 1): (10.0, -1.5), datetime.date(2026, 4, 1): (5.0, -0.6)},
        ),
    }

    def _graphql_server(url, *, json=None, headers=None):
        if headers.get("Authorization") == "Bearer stale_token":
            return _FakeResponse(
                {
                    "data": None,
                    "errors": [
                        {
                            "message": "Token expired",
                            "extensions": {"errorCode": "KT-CT-1124", "errorType": "AUTH"},
                        }
                    ],
                }
            )
        direction = json["variables"]["direction"]
        return _FakeResponse(
            {
                "data": {
                    "account": {
                        "properties": [
                            {
                                "measurements": {
                                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                                    "edges": [
                                        {
                                            "node": {
                                                "value": day.usage,
                                                "startAt": datetime.datetime.combine(
                                                    day.day,
                                                    datetime.time.min,
                                                    tzinfo=datetime.timezone.utc,
                                                ).isoformat(),
                                                "metaData": {
                                                    "statistics": [
                                                        {
                                                            "type": "CONSUMPTION_COST",
                                                            "costInclTax": {
                                                                "estimatedAmount": int(
                                                                    day.variable_cost * 100
                                                                )
                                                            },
                                                        },
                                                        {
                                                            "type": "STANDING_CHARGE_COST",
                                                            "costInclTax": {
                                                                "estimatedAmount": int(
                                                                    day.standing_charge * 100
                                                                )
                                                            },
                                                        },
                                                    ]
                                                },
                                            }
                                        }
                                        for day in days[direction]
                                    ],
                                }
                            }
                        ]
                    }
                }
            }
        )

    auth_mock.websession.post = MagicMock(side_effect=_graphql_server)

    with (
        patch.object(
            coord_mod.dt_util,
            "utcnow",
            return_value=datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc),
        ),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(AMSTERDAM),
        ),
        patch.object(
            kraken_cost_source, "configured_time_zone_name", return_value="Europe/Amsterdam"
        ),
        patch.object(
            KrakenCostSource,
            "async_fetch_daily_costs",
            REAL_FETCH_KRAKEN_DAILY_COSTS,
        ),
        patch.object(coordinator, "_async_fetch_data", new_callable=AsyncMock) as fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        fetch.side_effect = _april_account_cache
        result = await coordinator._async_update_data()

    assert coordinator._kraken_token == fresh_token
    assert coordinator._async_get_kraken_token.call_count == 1
    assert result["electricity_cost_source"] == "kraken_statistics"


@pytest.mark.asyncio
async def test_kraken_token_exchange_auth_failed_propagates_config_entry_auth_failed(auth_mock):
    """When token exchange fails with ConfigEntryAuthFailed, it bubbles out."""
    coordinator = _april_coordinator(auth_mock)
    coordinator._kraken_token = "stale_token"
    coordinator._async_get_kraken_token = AsyncMock(
        side_effect=base_coordinator.ConfigEntryAuthFailed("Failed to get kraken token")
    )

    def _graphql_server(url, *, json=None, headers=None):
        return _FakeResponse(None, status=401)

    auth_mock.websession.post = MagicMock(side_effect=_graphql_server)

    with (
        patch.object(
            coord_mod.dt_util,
            "utcnow",
            return_value=datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc),
        ),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(AMSTERDAM),
        ),
        patch.object(
            kraken_cost_source, "configured_time_zone_name", return_value="Europe/Amsterdam"
        ),
        patch.object(
            KrakenCostSource,
            "async_fetch_daily_costs",
            REAL_FETCH_KRAKEN_DAILY_COSTS,
        ),
        patch.object(coordinator, "_async_fetch_data", new_callable=AsyncMock) as fetch,
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        fetch.side_effect = _april_account_cache
        with pytest.raises(base_coordinator.ConfigEntryAuthFailed, match="Failed to get kraken token"):
            await coordinator._async_update_data()


class _StatisticData:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class _FakeRecorder:
    """In-memory recorder that keeps external statistics across imports."""

    def __init__(self, rows=None):
        self.rows = {key: dict(value) for key, value in (rows or {}).items()}
        self.writes = {}

    async def async_add_executor_job(self, func, hass, *args):
        if func is statistics_import.statistics_during_period:
            start, end, statistic_ids = args[0], args[1], args[2]
            return {
                statistic_id: [
                    {"start": when.timestamp(), **row}
                    for when, row in sorted(self.rows.get(statistic_id, {}).items())
                    if when >= start and (end is None or when < end)
                ]
                for statistic_id in statistic_ids
                if self.rows.get(statistic_id)
            }
        assert func is statistics_import.get_last_statistics
        stored = self.rows.get(args[1], {})
        if not stored:
            return {}
        when = max(stored)
        return {args[1]: [{"start": when.timestamp(), **stored[when]}]}

    def add_statistics(self, hass, metadata, statistics):
        self.writes.setdefault(metadata.statistic_id, []).extend(statistics)
        stored = self.rows.setdefault(metadata.statistic_id, {})
        for row in statistics:
            stored[row.start] = {"state": row.state, "sum": row.sum}

    async def insert(self, coordinator, import_rows, prices=None, **kwargs):
        """Run one statistics import and return only what this run wrote."""
        self.writes = {}
        with (
            patch.object(statistics_import, "get_instance", return_value=self),
            patch.object(statistics_import, "StatisticData", _StatisticData),
            patch.object(statistics_import, "StatisticMetaData", _StatisticData),
            patch.object(statistics_import, "StatisticMeanType", SimpleNamespace(NONE="none")),
            patch.object(
                statistics_import, "async_add_external_statistics", side_effect=self.add_statistics
            ),
        ):
            await coordinator._insert_statistics(
                import_rows, [], prices or {}, [], {}, export_price_map={}, **kwargs
            )
        return self.writes


_USAGE_ID = "anwb_energie_account:import_usage_12345"
_COST_ID = "anwb_energie_account:import_cost_12345"


def _utc(year, month, day, hour=0):
    return datetime.datetime(year, month, day, hour, tzinfo=datetime.timezone.utc)


def _hours(first, count, usage=1.0):
    """Return hourly API rows starting at first."""
    return [
        {
            "startDate": (first + datetime.timedelta(hours=offset)).strftime(
                "%Y-%m-%dT%H:00:00.000Z"
            ),
            "usage": usage,
        }
        for offset in range(count)
    ]


def _stored(first, count, first_sum, state=1.0):
    """Return stored rows whose sum rises by state from first_sum."""
    return {
        first + datetime.timedelta(hours=offset): {
            "state": state,
            "sum": first_sum + state * offset,
        }
        for offset in range(count)
    }


def _statistics_coordinator(auth_mock):
    coordinator = ANWBConsumptionCoordinator(MagicMock(), auth_mock, MagicMock())
    coordinator._account_number = "12345"
    coordinator.hass = MagicMock()
    return coordinator


@pytest.mark.asyncio
async def test_statistics_sum_continues_across_missing_day(auth_mock):
    """The sum continues from the last stored row, not from 0, after a gap."""
    recorder = _FakeRecorder({_USAGE_ID: _stored(_utc(2026, 10, 30, 23), 1, 6.0)})

    writes = await recorder.insert(
        _statistics_coordinator(auth_mock), _hours(_utc(2026, 11, 1), 2)
    )

    assert [row.sum for row in writes[_USAGE_ID]] == [7.0, 8.0]


@pytest.mark.asyncio
async def test_statistics_upgrade_fills_missing_day_and_repairs_restart(auth_mock):
    """A 1.5.1 install gets its missing last day and a continuous sum, once."""
    coordinator = _statistics_coordinator(auth_mock)
    recorder = _FakeRecorder(
        {
            _USAGE_ID: {
                **_stored(_utc(2026, 11, 29), 24, 101.0),  # 29 Nov ends at 124
                **_stored(_utc(2026, 12, 1), 24, 1.0),  # 1 Dec restarted at 0
            }
        }
    )
    api_rows = _hours(_utc(2026, 11, 29), 72)

    writes = await recorder.insert(coordinator, api_rows)
    second_run = await recorder.insert(coordinator, api_rows)

    written = writes[_USAGE_ID]
    assert written[0].start == _utc(2026, 11, 30)
    assert [row.sum for row in written] == [125.0 + offset for offset in range(48)]
    assert second_run == {}


@pytest.mark.asyncio
async def test_statistics_repair_restart_without_missing_rows(auth_mock):
    """A restarted sum is repaired even when the missing day never arrives."""
    recorder = _FakeRecorder(
        {
            _USAGE_ID: {
                **_stored(_utc(2026, 12, 30, 23), 1, 6.0),
                **_stored(_utc(2027, 1, 1), 2, 1.0),
            }
        }
    )

    writes = await recorder.insert(
        _statistics_coordinator(auth_mock), _hours(_utc(2027, 1, 1), 2)
    )

    assert [row.sum for row in writes[_USAGE_ID]] == [7.0, 8.0]


@pytest.mark.asyncio
async def test_statistics_keep_consistent_and_user_adjusted_rows(auth_mock):
    """Rows that did not restart are left alone, also with an adjusted sum."""
    coordinator = _statistics_coordinator(auth_mock)
    consistent = _FakeRecorder({_USAGE_ID: _stored(_utc(2026, 10, 31, 23), 2, 6.0)})
    adjusted = _FakeRecorder(
        {
            _USAGE_ID: {
                **_stored(_utc(2026, 10, 31, 23), 1, 6.0),
                **_stored(_utc(2026, 11, 1), 1, 107.0),
            }
        }
    )

    assert await consistent.insert(coordinator, _hours(_utc(2026, 11, 1), 1)) == {}
    assert await adjusted.insert(coordinator, _hours(_utc(2026, 11, 1), 1)) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("later_rows_stored", [False, True])
async def test_statistics_sum_continues_after_long_gap(auth_mock, later_rows_stored):
    """After a gap longer than the lookback the sum continues from the last row."""
    stored = _stored(_utc(2026, 11, 10), 1, 500.0)
    if later_rows_stored:
        stored.update(_stored(_utc(2026, 12, 1), 2, 1.0))
    recorder = _FakeRecorder({_USAGE_ID: stored})

    writes = await recorder.insert(
        _statistics_coordinator(auth_mock), _hours(_utc(2026, 11, 30), 26)
    )

    assert [row.sum for row in writes[_USAGE_ID]] == [501.0 + offset for offset in range(26)]


@pytest.mark.asyncio
async def test_statistics_sum_continues_from_last_row_at_any_distance(auth_mock):
    """Without rows in the deep lookback the newest stored row is the base."""
    recorder = _FakeRecorder({_USAGE_ID: _stored(_utc(2026, 3, 1), 1, 50.0)})

    writes = await recorder.insert(
        _statistics_coordinator(auth_mock), _hours(_utc(2026, 11, 1), 1)
    )

    assert [row.sum for row in writes[_USAGE_ID]] == [51.0]


@pytest.mark.asyncio
async def test_statistics_ignore_repeated_hours(auth_mock):
    """A repeated API hour is counted once and does not cause rewrites."""
    coordinator = _statistics_coordinator(auth_mock)
    recorder = _FakeRecorder()
    api_rows = _hours(_utc(2026, 11, 1), 2) + _hours(_utc(2026, 11, 1), 1, usage=3.0)

    writes = await recorder.insert(coordinator, api_rows)
    second_run = await recorder.insert(coordinator, api_rows)

    assert [(row.state, row.sum) for row in writes[_USAGE_ID]] == [(3.0, 3.0), (1.0, 4.0)]
    assert second_run == {}


@pytest.mark.asyncio
async def test_cost_statistics_skip_and_backfill_prior_month_tariff_gap(auth_mock):
    """A prior-month hour without a tariff must not hold back the current month."""
    coordinator = _statistics_coordinator(auth_mock)
    month_start = _utc(2026, 11, 30, 23)
    api_rows = _hours(_utc(2026, 11, 30, 22), 2)
    current_price = {"2026-11-30T23:00:00.000Z": 20.0}
    all_prices = {**current_price, "2026-11-30T22:00:00.000Z": 10.0}

    held_back = await _FakeRecorder().insert(coordinator, api_rows, current_price)
    recorder = _FakeRecorder()
    skipped = await recorder.insert(
        coordinator, api_rows, current_price, skip_missing_tariff_before=month_start
    )
    backfilled = await recorder.insert(
        coordinator, api_rows, all_prices, skip_missing_tariff_before=month_start
    )

    assert _COST_ID not in held_back
    assert [(row.start.hour, row.sum) for row in skipped[_COST_ID]] == [(23, 0.2)]
    assert [(row.start.hour, row.sum) for row in backfilled[_COST_ID]] == [
        (22, 0.1),
        (23, pytest.approx(0.3)),
    ]
    assert [row.start.hour for row in skipped[_USAGE_ID]] == [22, 23]


@pytest.mark.asyncio
async def test_cost_rewrite_keeps_stored_prior_month_hour_without_tariff(auth_mock):
    """A rewrite that passes a stored hour without a tariff keeps later sums right."""
    coordinator = _statistics_coordinator(auth_mock)
    month_start = _utc(2026, 11, 30, 23)
    recorder = _FakeRecorder(
        {
            _COST_ID: {
                _utc(2026, 11, 28): {"state": 0.1, "sum": 100.0},
                _utc(2026, 11, 30): {"state": 0.3, "sum": 100.3},
                _utc(2026, 12, 1): {"state": 0.25, "sum": 100.55},
            }
        }
    )
    api_rows = [
        {"startDate": "2026-11-28T00:00:00.000Z", "usage": 1.0},
        {"startDate": "2026-11-29T00:00:00.000Z", "usage": 1.0},
        {"startDate": "2026-11-30T00:00:00.000Z", "usage": 1.0},
        {"startDate": "2026-12-01T00:00:00.000Z", "usage": 1.0},
    ]
    prices = {
        "2026-11-28T00:00:00.000Z": 10.0,
        "2026-11-29T00:00:00.000Z": 20.0,
        "2026-12-01T00:00:00.000Z": 25.0,
    }

    await recorder.insert(coordinator, api_rows, prices, skip_missing_tariff_before=month_start)

    assert [row["sum"] for _, row in sorted(recorder.rows[_COST_ID].items())] == pytest.approx(
        [100.0, 100.2, 100.5, 100.75]
    )


@pytest.mark.asyncio
async def test_statistics_repair_restart_on_zero_usage_hour(auth_mock):
    """A restart on an hour without usage, such as night-time export, is repaired."""
    recorder = _FakeRecorder(
        {
            _USAGE_ID: {
                _utc(2026, 11, 29, 23): {"state": 1.0, "sum": 6.0},
                _utc(2026, 12, 1): {"state": 0.0, "sum": 0.0},
                _utc(2026, 12, 1, 1): {"state": 1.0, "sum": 1.0},
            }
        }
    )
    api_rows = _hours(_utc(2026, 12, 1), 1, usage=0.0) + _hours(_utc(2026, 12, 1, 1), 1)

    writes = await recorder.insert(_statistics_coordinator(auth_mock), api_rows)

    assert [row.sum for row in writes[_USAGE_ID]] == [6.0, 7.0]


def test_statistics_query_starts_seven_local_days_before_month():
    """The hourly query reaches into the prior month, except across a year."""
    amsterdam = ZoneInfo("Europe/Amsterdam")

    assert (
        time_utils.statistics_query_start(datetime.datetime(2026, 12, 4, 10, tzinfo=amsterdam))
        == "2026-11-23T23:00:00.000Z"
    )
    # April starts in summer time, the query start is still in winter time.
    assert (
        time_utils.statistics_query_start(datetime.datetime(2027, 4, 2, 10, tzinfo=amsterdam))
        == "2027-03-24T23:00:00.000Z"
    )
    # Sensors must not depend on a query that starts before 1 January.
    assert (
        time_utils.statistics_query_start(datetime.datetime(2027, 1, 1, 0, 30, tzinfo=amsterdam))
        == "2026-12-31T23:00:00.000Z"
    )


def test_prior_year_tail_boundaries_only_early_in_january():
    """December rows are requested separately, with the prior contract year."""
    amsterdam = ZoneInfo("Europe/Amsterdam")

    assert time_utils.prior_year_tail_boundaries(
        datetime.datetime(2027, 1, 7, 23, tzinfo=amsterdam)
    ) == (
        "2026-12-24T23:00:00.000Z",
        "2026-12-31T22:59:59.999Z",
        "2025-12-31T23:00:00.000Z",
    )
    assert (
        time_utils.prior_year_tail_boundaries(datetime.datetime(2027, 1, 8, tzinfo=amsterdam))
        is None
    )
    assert (
        time_utils.prior_year_tail_boundaries(datetime.datetime(2026, 12, 1, tzinfo=amsterdam))
        is None
    )


def test_split_rows_at_keeps_unparseable_rows_in_current_month():
    """Rows without a usable start date are treated as current-month rows."""
    boundary = datetime.datetime(2026, 11, 30, 23, tzinfo=datetime.timezone.utc)
    tail_row = {"startDate": "2026-11-30T22:00:00.000Z", "usage": 1.0}
    first_row = {"startDate": "2026-11-30T23:00:00.000Z", "usage": 2.0}
    broken_row = {"usage": 3.0}

    assert time_utils.split_rows_at([tail_row, first_row, broken_row], boundary) == (
        [tail_row],
        [first_row, broken_row],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("december_fails", [None, RuntimeError, coord_mod.KrakenTokenExpired])
async def test_prior_year_tail_is_isolated_from_sensor_queries(auth_mock, december_fails):
    """A failing December query only costs statistics rows, never the update."""
    coordinator = _statistics_coordinator(auth_mock)
    coordinator._kraken_token = "token"
    december_row = {"startDate": "2026-12-31T22:00:00.000Z", "usage": 1.0}
    january_row = {"startDate": "2026-12-31T23:00:00.000Z", "usage": 1.0}
    urls = []

    async def fetch(url, token):
        urls.append(url)
        if december_fails:
            raise december_fails("rejected")
        return {"data": [december_row, january_row]}

    now = datetime.datetime(2027, 1, 2, 10, tzinfo=ZoneInfo("Europe/Amsterdam"))
    with patch.object(coordinator, "_async_fetch_data", side_effect=fetch):
        tail = await async_fetch_prior_year_tail(
            coordinator.account_cache,
            now,
            has_gas=False,
            month_start=_utc(2026, 12, 31, 23),
        )
        later = await async_fetch_prior_year_tail(
            coordinator.account_cache,
            now.replace(month=2),
            has_gas=False,
            month_start=_utc(2027, 1, 31, 23),
        )

    assert len(urls) == 2
    assert all(
        "startDate=2026-12-24T23:00:00.000Z" in url
        and "contractStartDate=2025-12-31T23:00:00.000Z" in url
        for url in urls
    )
    expected = [] if december_fails else [december_row]
    assert tail == {"electricity": expected, "production": expected, "gas": []}
    assert later == {"electricity": [], "production": [], "gas": []}


_OVERVIEW_WARNING = "Optional account details unavailable"


def _overview_failing(*fragments: str, error: Exception):
    """April account cache in which URLs ending in a fragment raise ``error``."""

    def fetch(url, token):
        if url.split("?")[0].endswith(fragments):
            raise error
        return _april_account_cache(url, token)

    return fetch


@pytest.mark.asyncio
async def test_account_overview_is_part_of_the_consumption_data(auth_mock):
    """The optional account details appear under their sensor keys."""
    coordinator = _april_coordinator(auth_mock)

    result = await _run_april_update(coordinator, _april_kraken())

    assert result["last_meter_reading_received"] == datetime.datetime(
        2026, 4, 20, 7, 40, 16, 397000, tzinfo=datetime.timezone.utc
    )
    assert result["predicted_annual_settlement"] == 99.25
    assert result["settlement_status"] == "AVAILABLE"
    assert result["monthly_instalment"] == 15.0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [UpdateFailed("boom"), TimeoutError(), ValueError("not JSON")],
    ids=["http", "timeout", "malformed"],
)
async def test_account_overview_failure_never_fails_the_refresh(
    auth_mock, caplog, error
):
    """A failing endpoint keeps earlier values and warns once, without the URL."""
    coordinator = _april_coordinator(auth_mock)
    fetch = _overview_failing("/state-of-account", "/tussenstand", error=error)

    first = await _run_april_update(coordinator, _april_kraken(), cache=fetch)
    coordinator.data = {
        **first,
        "last_meter_reading_received": "earlier reading",
        "predicted_annual_settlement": 12.0,
        "settlement_date": datetime.datetime(
            2026, 12, 31, 23, tzinfo=datetime.timezone.utc
        ),
    }
    second = await _run_april_update(coordinator, _april_kraken(), cache=fetch)

    assert first["electricity_import_month_to_date_cost"] is not None
    assert first["last_meter_reading_received"] is None
    assert first["predicted_annual_settlement"] is None
    assert second["last_meter_reading_received"] == "earlier reading"
    assert second["predicted_annual_settlement"] == 12.0
    warnings = [
        record.getMessage()
        for record in caplog.records
        if _OVERVIEW_WARNING in record.getMessage()
    ]
    assert len(warnings) == 2
    assert not any("12345" in warning for warning in warnings)


async def _run_april_refresh(coordinator, cache):
    """Run the full update, including the token retry, on 20 April 2026."""
    mock_now = datetime.datetime(2026, 4, 20, 12, tzinfo=datetime.timezone.utc)
    with (
        patch.object(coord_mod.dt_util, "utcnow", return_value=mock_now),
        patch.object(
            coord_mod.dt_util,
            "as_local",
            side_effect=lambda value: value.astimezone(AMSTERDAM),
        ),
        patch.object(coordinator, "_async_fetch_data", side_effect=cache),
        patch.object(coordinator, "_insert_statistics", new_callable=AsyncMock),
    ):
        return await coordinator._async_update_data()


@pytest.mark.asyncio
async def test_account_overview_refused_endpoints_are_ordinary_failures(
    auth_mock, caplog
):
    """A refused optional endpoint neither refreshes the token nor fails."""
    coordinator = _april_coordinator(auth_mock)
    coordinator._async_get_kraken_token = AsyncMock(return_value="fresh_token")
    fetch = _overview_failing(
        "/state-of-account",
        "/tussenstand",
        error=coord_mod.KrakenTokenExpired("refused"),
    )

    first = await _run_april_refresh(coordinator, fetch)
    later = await _run_april_refresh(coordinator, fetch)

    assert coordinator._async_get_kraken_token.await_count == 0
    for result in (first, later):
        assert result["electricity_import_month_to_date_cost"] is not None
        assert result["last_meter_reading_received"] is None
        assert result["predicted_annual_settlement"] is None
    assert caplog.text.count("state-of-account: access refused") == 1
    assert caplog.text.count("tussenstand: access refused") == 1


@pytest.mark.asyncio
async def test_account_overview_refusal_with_token_service_down(auth_mock):
    """The main refresh succeeds even when no new token could be fetched."""
    coordinator = _april_coordinator(auth_mock)
    coordinator._async_get_kraken_token = AsyncMock(
        side_effect=UpdateFailed("token service down")
    )
    fetch = _overview_failing(
        "/state-of-account", error=coord_mod.KrakenTokenExpired("refused")
    )

    data = await _run_april_refresh(coordinator, fetch)

    coordinator._async_get_kraken_token.assert_not_awaited()
    assert data["electricity_import_month_to_date_cost"] is not None
    assert data["last_meter_reading_received"] is None
    assert data["predicted_annual_settlement"] == 99.25


# Methods and attributes of Home Assistant's DataUpdateCoordinator. The tests
# replace that class with a stand-in, so reusing one of these names for
# something else only fails in a real installation.
_HOME_ASSISTANT_COORDINATOR_NAMES = {
    "_async_refresh",
    "_async_setup",
    "_handle_refresh_interval",
    "_schedule_refresh",
    "_unschedule_refresh",
    "async_refresh",
    "async_request_refresh",
    "async_set_updated_data",
    "async_shutdown",
}


@pytest.mark.parametrize(
    "coordinator_class",
    [
        base_coordinator.ANWBBaseCoordinator,
        coord_mod.ANWBConsumptionCoordinator,
        coord_mod.ANWBPricingCoordinator,
    ],
)
def test_coordinators_do_not_shadow_home_assistant_methods(coordinator_class):
    assert not _HOME_ASSISTANT_COORDINATOR_NAMES & set(vars(coordinator_class))

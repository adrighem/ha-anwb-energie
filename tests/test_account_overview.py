"""Test the optional account details (reading time and balance projection)."""

import dataclasses
import datetime
from typing import Any

import pytest

# Import the coordinator tests first: they install the Home Assistant mocks.
from tests.test_coordinator import UpdateFailed, _account_overview_response

# isort: split
from custom_components.anwb_energie_account.account_overview import (
    AccountOverview,
    async_fetch_account_overview,
    parse_last_meter_reading,
    parse_settlement,
    projection_query,
)

UTC = datetime.timezone.utc
ACCOUNT_URL = "https://api.anwb.nl/energy/energy-services/v0/accounts/12345"
NOW = datetime.datetime(2026, 4, 20, 12, tzinfo=UTC)
YEAR_END = datetime.datetime(2026, 12, 31, 23, tzinfo=UTC)
EARLIER = AccountOverview(
    last_meter_reading_received=datetime.datetime(2026, 1, 1, tzinfo=UTC),
    predicted_annual_settlement=1.0,
    settlement_date=YEAR_END,
    settlement_status="AVAILABLE",
    monthly_instalment=2.0,
)


class _Server:
    """Answer like ANWB, with optional per-endpoint overrides."""

    def __init__(self, **overrides: Any) -> None:
        self.urls: list[str] = []
        self.overrides = overrides

    async def __call__(self, url: str) -> Any:
        self.urls.append(url)
        if url.endswith("/state-of-account"):
            name = "reading"
        elif "/tussenstand?" in url:
            name = "projection"
        else:
            name = "account"
        response = self.overrides.get(name, _account_overview_response(url))
        if isinstance(response, Exception):
            raise response
        return response


async def _fetch(
    server: _Server,
    previous: AccountOverview = EARLIER,
    *,
    warned: dict[str, set[str]] | None = None,
    now: datetime.datetime = NOW,
) -> tuple[AccountOverview, dict[str, set[str]]]:
    warned = {} if warned is None else warned
    overview = await async_fetch_account_overview(
        server, "12345", previous=previous, warned=warned, now=now
    )
    return overview, warned


@pytest.mark.asyncio
async def test_fetch_requests_the_three_endpoints_and_parses_them():
    server = _Server()

    overview, warned = await _fetch(server)

    assert server.urls == [
        f"{ACCOUNT_URL}/state-of-account",
        ACCOUNT_URL,
        "https://api.anwb.nl/energy/energy-services/v3/accounts/12345/tussenstand"
        "?maandbedrag=15&contractStartDate=2025-12-31T23:00:00.000Z",
    ]
    assert overview == AccountOverview(
        last_meter_reading_received=datetime.datetime(
            2026, 4, 20, 7, 40, 16, 397000, tzinfo=UTC
        ),
        predicted_annual_settlement=99.25,
        settlement_date=datetime.datetime(2026, 12, 31, 23, tzinfo=UTC),
        settlement_status="AVAILABLE",
        remaining_billing_months=0,
        monthly_instalment=15.0,
        proposed_monthly_instalment=15.0,
    )
    assert warned == {}


@pytest.mark.asyncio
async def test_pending_projection_replaces_earlier_amounts_with_unknown():
    pending = {
        "tussenstand": {"status": "PENDING", "maandbedrag": None, "annualBill": None}
    }

    overview, warned = await _fetch(_Server(projection=pending))

    assert overview.settlement_status == "PENDING"
    assert overview.predicted_annual_settlement is None
    assert overview.monthly_instalment is None
    assert warned == {}


@pytest.mark.asyncio
async def test_null_reading_time_is_unknown_not_a_failure():
    overview, warned = await _fetch(
        _Server(reading={"lastReadingReceivedAt": None})
    )

    assert overview.last_meter_reading_received is None
    assert warned == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response",
    [UpdateFailed("boom"), {}, [], None],
    ids=["error", "not-found", "list", "null"],
)
async def test_failed_reading_keeps_the_earlier_time_only(response):
    overview, warned = await _fetch(_Server(reading=response))

    assert overview.last_meter_reading_received == EARLIER.last_meter_reading_received
    assert overview.predicted_annual_settlement == 99.25
    assert len(warned) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [
        {"account": UpdateFailed("boom")},
        {"account": {}},
        {"account": {"maandbedrag": 15, "validFrom": None}},
        {"account": {"maandbedrag": "n/a", "validFrom": "2025-12-31T23:00:00Z"}},
        {"projection": TimeoutError()},
        {"projection": {"tussenstand": 1}},
    ],
)
async def test_failed_projection_keeps_the_earlier_settlement(overrides):
    overview, warned = await _fetch(_Server(**overrides))

    expected_status = EARLIER.settlement_status
    if overrides.get("projection") == {"tussenstand": 1}:
        # The envelope is there but holds nothing usable.
        expected_status = None
    assert overview.settlement_status == expected_status
    assert overview.last_meter_reading_received is not None
    assert overview.last_meter_reading_received != (
        EARLIER.last_meter_reading_received
    )
    assert len(warned) == (0 if expected_status is None else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [
        {"reading": UpdateFailed("boom")},
        {"account": UpdateFailed("boom")},
        {"account": {"maandbedrag": 15, "validFrom": None}},
        {"projection": UpdateFailed("boom")},
    ],
    ids=["reading", "account", "no-contract-start", "projection"],
)
async def test_failure_is_logged_again_after_a_recovery(overrides, caplog):
    warned: dict[str, set[str]] = {}

    for server in (_Server(**overrides), _Server(**overrides)):
        await _fetch(server, warned=warned)
    assert caplog.text.count("Optional account details unavailable") == 1

    await _fetch(_Server(), warned=warned)
    assert warned == {}

    await _fetch(_Server(**overrides), warned=warned)
    assert caplog.text.count("Optional account details unavailable") == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("settlement_date", "now"),
    [
        (YEAR_END, YEAR_END),
        (YEAR_END, datetime.datetime(2027, 1, 5, tzinfo=UTC)),
        (None, NOW),
    ],
    ids=["at-year-end", "new-year", "year-unknown"],
)
async def test_failed_projection_drops_settlement_of_a_closed_year(
    settlement_date, now
):
    previous = dataclasses.replace(EARLIER, settlement_date=settlement_date)

    overview, _ = await _fetch(
        _Server(reading=UpdateFailed("boom"), projection=UpdateFailed("boom")),
        previous,
        now=now,
    )

    assert overview == AccountOverview(
        last_meter_reading_received=EARLIER.last_meter_reading_received
    )


@pytest.mark.asyncio
async def test_other_errors_propagate():
    with pytest.raises(RuntimeError, match="token"):
        await _fetch(_Server(reading=RuntimeError("token")))


@pytest.mark.parametrize(
    "value",
    [None, "", "yesterday", 20261224, "2026-12-24T07:40:16"],
    ids=["null", "empty", "text", "number", "no-offset"],
)
def test_malformed_reading_time_is_unknown(value):
    assert parse_last_meter_reading({"lastReadingReceivedAt": value}) is None


@pytest.mark.parametrize("payload", [None, [], "text", {}, {"tussenstand": None}])
def test_settlement_without_projection_is_empty(payload):
    assert parse_settlement(payload) == AccountOverview()


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("99.25", 99.25),
        ("-12.50", -12.5),
        (0, 0.0),
        (None, None),
        ("", None),
        ("abc", None),
        ("nan", None),
        ("inf", None),
        (True, None),
        ({}, None),
        (10**400, None),
    ],
)
def test_prediction_accepts_numbers_and_decimal_strings(raw, expected):
    payload = {"tussenstand": {"annualBill": {"prediction": raw}}}

    assert parse_settlement(payload).predicted_annual_settlement == expected


@pytest.mark.parametrize(
    ("raw", "expected"), [(3, 3), ("3", 3), (2.5, None), (-1, None), (None, None)]
)
def test_remaining_billing_months_is_a_whole_number(raw, expected):
    payload = {"tussenstand": {"annualBill": {"remainingBillingMonths": raw}}}

    assert parse_settlement(payload).remaining_billing_months == expected


def test_projection_query_converts_the_contract_start_to_utc():
    query = projection_query(
        {"maandbedrag": 57.5, "validFrom": "2026-01-01T00:00:00+01:00"}
    )

    assert query == "maandbedrag=57.5&contractStartDate=2025-12-31T23:00:00.000Z"


@pytest.mark.parametrize(
    "value", ["0001-01-01T00:00:00+01:00", "9999-12-31T23:00:00-01:00"]
)
def test_timestamps_without_a_utc_instant_are_unknown(value):
    payload = {"tussenstand": {"annualBill": {"date": value}}}

    assert parse_last_meter_reading({"lastReadingReceivedAt": value}) is None
    assert parse_settlement(payload).settlement_date is None
    assert projection_query({"maandbedrag": 15, "validFrom": value}) is None


def test_from_data_restores_an_earlier_overview():
    data = {"predicted_annual_settlement": 1.0, "unrelated": True}

    assert AccountOverview.from_data(data) == AccountOverview(
        predicted_annual_settlement=1.0
    )

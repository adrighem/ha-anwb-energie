"""Test the requests to ANWB's public tariff endpoints."""

import asyncio
import datetime
import urllib.parse
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest

# Import the coordinator tests first: they install the Home Assistant mocks.
from tests.test_coordinator import coord_mod

# isort: split
from custom_components.anwb_energie_account import tariff_client, tariff_loading
from custom_components.anwb_energie_account.tariff_cache import TariffCache

DAY = datetime.timedelta(days=1)
AMSTERDAM = ZoneInfo("Europe/Amsterdam")


@contextmanager
def _home_assistant_zone(name: str) -> Iterator[None]:
    with patch.object(coord_mod.dt_util, "DEFAULT_TIME_ZONE", ZoneInfo(name)):
        yield


class _Recorder:
    """A JSON fetcher that records URLs and answers with one response."""

    def __init__(self, response: dict[str, Any] | None = None) -> None:
        self.urls: list[str] = []
        self.response: dict[str, Any] = response or {"data": []}

    async def __call__(self, url: str) -> dict[str, Any]:
        self.urls.append(url)
        return self.response


def _params(url: str) -> dict[str, str]:
    return dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))


def _days(first: datetime.date, count: int) -> list[datetime.date]:
    return [first + offset * DAY for offset in range(count)]


def test_hourly_windows_of_no_days_is_empty():
    assert tariff_client.hourly_windows([]) == {}


def test_hourly_windows_split_after_eight_days():
    days = _days(datetime.date(2026, 3, 1), 17)

    windows = tariff_client.hourly_windows(days)

    assert set(windows) == set(days)
    assert sorted(set(windows.values())) == [
        (datetime.date(2026, 3, 1), datetime.date(2026, 3, 8)),
        (datetime.date(2026, 3, 9), datetime.date(2026, 3, 16)),
        (datetime.date(2026, 3, 17), datetime.date(2026, 3, 17)),
    ]


def test_hourly_windows_bridge_gaps_and_ignore_order_and_duplicates():
    first = datetime.date(2026, 3, 1)
    later = datetime.date(2026, 3, 8)
    far = datetime.date(2026, 3, 9)

    windows = tariff_client.hourly_windows([far, first, later, first])

    assert windows == {
        first: (first, later),
        later: (first, later),
        far: (far, far),
    }


@pytest.mark.parametrize(
    ("zone", "day", "start", "end"),
    [
        ("Europe/Amsterdam", "2026-01-15", "2026-01-14T23", "2026-01-15T23"),
        ("Europe/Amsterdam", "2026-07-15", "2026-07-14T22", "2026-07-15T22"),
        # 23 hours on the spring change, 25 on the autumn change.
        ("Europe/Amsterdam", "2026-03-29", "2026-03-28T23", "2026-03-29T22"),
        ("Europe/Amsterdam", "2026-10-25", "2026-10-24T22", "2026-10-25T23"),
        ("UTC", "2026-07-15", "2026-07-15T00", "2026-07-16T00"),
        # 18:30 to 18:30 UTC, rounded outward to whole hours.
        ("Asia/Kolkata", "2026-07-15", "2026-07-14T18", "2026-07-15T19"),
    ],
)
@pytest.mark.asyncio
async def test_hourly_request_covers_the_local_day(zone, day, start, end):
    fetch = _Recorder()
    local_day = datetime.date.fromisoformat(day)

    with _home_assistant_zone(zone):
        await tariff_client.TariffClient(fetch).async_fetch_hourly(
            "gas", local_day, local_day
        )

    assert fetch.urls == [
        f"{tariff_client.TARIFF_URL}/gas?startDate={start}:00:00.000Z"
        f"&endDate={end}:00:00.000Z&interval=HOUR"
    ]
    assert "/v1/tarieven/gas?" in fetch.urls[0]


@pytest.mark.asyncio
async def test_hourly_response_without_data_is_empty():
    with _home_assistant_zone("Europe/Amsterdam"):
        result = await tariff_client.TariffClient(
            _Recorder({"data": None})
        ).async_fetch_hourly(
            "electricity", datetime.date(2026, 7, 1), datetime.date(2026, 7, 1)
        )

    assert result.all_in_prices == {}
    assert result.market_prices == {}


@pytest.mark.asyncio
async def test_daily_request_is_skipped_without_missing_dates():
    fetch = _Recorder()

    result = await tariff_client.TariffClient(fetch).async_fetch_daily(
        "electricity", frozenset()
    )

    assert fetch.urls == []
    assert result.all_in_prices == {}


@pytest.mark.asyncio
async def test_daily_windows_are_contiguous_amsterdam_days_below_the_limit():
    missing = frozenset(_days(datetime.date(2026, 1, 1), 273))
    fetch = _Recorder()

    await tariff_client.TariffClient(fetch).async_fetch_daily("electricity", missing)

    bounds = [
        tuple(
            datetime.datetime.fromisoformat(_params(url)[key])
            .astimezone(AMSTERDAM)
            for key in ("startDate", "endDate")
        )
        for url in fetch.urls
    ]
    assert len(bounds) == 2
    assert all(_params(url)["interval"] == "DAY" for url in fetch.urls)
    # Every bound is an Amsterdam midnight, so no bucket is partly covered.
    assert all(value.time() == datetime.time.min for pair in bounds for value in pair)
    assert bounds[0][0].date() == min(missing) - DAY
    assert bounds[0][1] == bounds[1][0]
    assert bounds[1][1].date() == max(missing) + 2 * DAY
    assert all((end.date() - start.date()).days <= 200 for start, end in bounds)


@pytest.mark.asyncio
async def test_hourly_batch_shares_one_request_per_window():
    days = _days(datetime.date(2026, 7, 1), 10)
    fetch = _Recorder()

    with _home_assistant_zone("Europe/Amsterdam"):
        batch = tariff_client.TariffClient(fetch).hourly_batch("electricity", days)
        await asyncio.gather(*(batch.async_fetch(day) for day in days))
        await batch.async_fetch(days[0])

    assert [_params(url)["startDate"] for url in fetch.urls] == [
        "2026-06-30T22:00:00.000Z",
        "2026-07-08T22:00:00.000Z",
    ]


@pytest.mark.asyncio
async def test_hourly_batch_failure_reaches_every_day_without_a_retry():
    days = _days(datetime.date(2026, 7, 1), 10)
    calls = []

    async def fetch(url: str) -> dict[str, Any]:
        calls.append(url)
        if _params(url)["startDate"] == "2026-06-30T22:00:00.000Z":
            raise RuntimeError("first window failed")
        return {"data": []}

    with _home_assistant_zone("Europe/Amsterdam"):
        batch = tariff_client.TariffClient(fetch).hourly_batch("electricity", days)
        results = await asyncio.gather(
            *(batch.async_fetch(day) for day in days), return_exceptions=True
        )
        with pytest.raises(RuntimeError, match="first window failed"):
            await batch.async_fetch(days[0])

    assert all(isinstance(result, RuntimeError) for result in results[:8])
    assert not any(isinstance(result, Exception) for result in results[8:])
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_cancelled_awaiter_does_not_cancel_the_shared_request():
    days = _days(datetime.date(2026, 7, 1), 2)
    release = asyncio.Event()
    calls = []

    async def fetch(url: str) -> dict[str, Any]:
        calls.append(url)
        await release.wait()
        return {
            "data": [
                {"date": "2026-07-01T10:00:00.000Z", "values": {"allInPrijs": 20.0}}
            ]
        }

    with _home_assistant_zone("Europe/Amsterdam"):
        batch = tariff_client.TariffClient(fetch).hourly_batch("electricity", days)
        cancelled = asyncio.ensure_future(batch.async_fetch(days[0]))
        waiting = asyncio.ensure_future(batch.async_fetch(days[1]))
        await asyncio.sleep(0)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        release.set()
        result = await waiting

    assert result.all_in_prices == {"2026-07-01T10:00:00.000Z": 20.0}
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_outage_is_logged_once_per_failed_request(caplog):
    days = _days(datetime.date(2026, 7, 1), 17)
    calls = []

    async def fetch(url: str) -> dict[str, Any]:
        calls.append(url)
        raise RuntimeError("tariffs are down")

    with _home_assistant_zone("Europe/Amsterdam"):
        prices = await tariff_loading.async_load_hourly_prices(
            TariffCache(None, "Europe/Amsterdam"),
            tariff_client.TariffClient(fetch),
            days,
            [],
        )

    assert prices.electricity == {}
    assert len(calls) == 3
    assert caplog.text.count("tariffs are down") == 3

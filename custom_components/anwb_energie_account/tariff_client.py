"""Requests to ANWB's public tariff endpoints.

Behaviour verified on 2026-12-24 (see ``docs/api-observations.md``):

- ``startDate`` and ``endDate`` are literal instants. A bucket (an hour, or an
  Europe/Amsterdam local day) is priced only when it lies completely inside
  the requested range; a partly covered bucket comes back with null prices.
  Requests therefore start and end exactly on a bucket boundary.
- Only the first 200 buckets of a response are priced.
- v1 is the version the ANWB app calls. v2 returned identical responses.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from datetime import date, datetime, time, timedelta, timezone
from typing import Any

from .const import ENERGY_SERVICES_URL
from .tariff_data import Commodity, DailyTariffData, HourlyTariffData
from .tariffs import daily_tariff_data, hourly_tariff_data
from .time_utils import (
    PROVIDER_TIME_ZONE,
    configured_time_zone,
    format_account_cache_datetime,
)

TARIFF_URL = f"{ENERGY_SERVICES_URL}/v1/tarieven"
MAX_PRICED_BUCKETS = 200
# Eight days are at most 193 hourly buckets, 194 after rounding to the hour.
MAX_HOURLY_WINDOW_DAYS = 8

_HOUR = timedelta(hours=1)
_DAY = timedelta(days=1)

JsonFetcher = Callable[[str], Awaitable[dict[str, Any]]]
DayWindow = tuple[date, date]


def _hourly_bounds(first_day: date, last_day: date) -> tuple[datetime, datetime]:
    """Return the whole UTC hours covering Home Assistant local days."""
    zone = configured_time_zone()
    start = datetime.combine(first_day, time.min, tzinfo=zone).astimezone(timezone.utc)
    end = datetime.combine(last_day + _DAY, time.min, tzinfo=zone).astimezone(
        timezone.utc
    )
    # Hourly buckets start on the UTC hour, also for half-hour timezones.
    whole_start = start.replace(minute=0, second=0, microsecond=0)
    whole_end = end.replace(minute=0, second=0, microsecond=0)
    if whole_end < end:
        whole_end += _HOUR
    return whole_start, whole_end


def _daily_bounds(first_day: date, last_day: date) -> tuple[datetime, datetime]:
    """Return the instants enclosing whole Europe/Amsterdam days."""
    return (
        datetime.combine(first_day, time.min, tzinfo=PROVIDER_TIME_ZONE),
        datetime.combine(last_day + _DAY, time.min, tzinfo=PROVIDER_TIME_ZONE),
    )


def _tariff_url(
    commodity: Commodity, bounds: tuple[datetime, datetime], interval: str
) -> str:
    start, end = (format_account_cache_datetime(value) for value in bounds)
    return f"{TARIFF_URL}/{commodity}?startDate={start}&endDate={end}&interval={interval}"


def hourly_windows(days: Iterable[date]) -> dict[date, DayWindow]:
    """Map each day to a window of at most ``MAX_HOURLY_WINDOW_DAYS`` days."""
    windows: dict[date, DayWindow] = {}
    group: list[date] = []
    for day in sorted(set(days)):
        if group and (day - group[0]).days >= MAX_HOURLY_WINDOW_DAYS:
            windows.update(dict.fromkeys(group, (group[0], group[-1])))
            group = []
        group.append(day)
    if group:
        windows.update(dict.fromkeys(group, (group[0], group[-1])))
    return windows


class TariffClient:
    """Fetch hourly and daily tariffs through a JSON GET callback."""

    def __init__(self, fetch_json: JsonFetcher) -> None:
        """Initialize with a coroutine function that returns a URL's JSON."""
        self._fetch_json = fetch_json

    async def async_fetch_hourly(
        self, commodity: Commodity, first_day: date, last_day: date
    ) -> HourlyTariffData:
        """Fetch hourly tariffs for a range of Home Assistant local days."""
        url = _tariff_url(commodity, _hourly_bounds(first_day, last_day), "HOUR")
        response = await self._fetch_json(url)
        return hourly_tariff_data(response.get("data", []) or [])

    async def async_fetch_daily(
        self, commodity: Commodity, missing_dates: frozenset[date]
    ) -> DailyTariffData:
        """Fetch daily tariffs covering every missing Home Assistant local date.

        Daily buckets are Europe/Amsterdam days. Their start falls on the same,
        the previous or the next local date in other timezones, so one extra
        day is requested on each side.
        """
        if not missing_dates:
            return DailyTariffData({}, {})

        first_day = min(missing_dates) - _DAY
        last_day = max(missing_dates) + _DAY
        all_in_prices: dict[str, float] = {}
        market_prices: dict[str, float] = {}
        while first_day <= last_day:
            window_end = min(
                first_day + timedelta(days=MAX_PRICED_BUCKETS - 1), last_day
            )
            url = _tariff_url(commodity, _daily_bounds(first_day, window_end), "DAY")
            response = await self._fetch_json(url)
            tariffs = daily_tariff_data(response.get("data", []) or [])
            all_in_prices.update(tariffs.all_in_prices)
            market_prices.update(tariffs.market_prices)
            first_day = window_end + _DAY

        return DailyTariffData(all_in_prices, market_prices)

    def hourly_batch(self, commodity: Commodity, days: Iterable[date]) -> HourlyTariffBatch:
        """Return a batch that shares requests among ``days`` for one refresh."""
        return HourlyTariffBatch(self, commodity, days)


class HourlyTariffBatch:
    """Hourly tariffs for several local days with one request per window.

    The tariff cache asks for one day at a time and skips days it already
    holds. Days that do need a fetch share the request of their window, so a
    cold month costs four requests instead of one per day. A batch lives for
    one refresh: a failed window fails once for each of its days and is not
    retried until the next refresh.
    """

    def __init__(
        self, client: TariffClient, commodity: Commodity, days: Iterable[date]
    ) -> None:
        """Group ``days`` into request windows."""
        self._client = client
        self._commodity = commodity
        self._windows = hourly_windows(days)
        self._requests: dict[DayWindow, asyncio.Task[HourlyTariffData]] = {}

    async def async_fetch(self, local_day: date) -> HourlyTariffData:
        """Return the tariffs of the window that contains ``local_day``."""
        window = self._windows[local_day]
        request = self._requests.get(window)
        if request is None:
            request = self._requests[window] = asyncio.ensure_future(
                self._client.async_fetch_hourly(self._commodity, *window)
            )
        # A cancelled caller must not cancel the request other days wait for.
        return await asyncio.shield(request)

"""Shared tariff cache: when to reuse, fetch and keep ANWB tariffs."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, TypeVar
from zoneinfo import ZoneInfo

from .const import NET_METERING_END_DATE_STR
from .tariff_data import (
    COMMODITIES,
    Commodity,
    DailyFetchCallback,
    DailyTariffData,
    HourlyFetchCallback,
    HourlyTariffData,
    expected_hour_keys,
    finite_number,
    is_complete_hourly_day,
    normalize_hourly_data,
    normalized_price_map,
    parse_local_date,
)
from .tariff_store import PersistentTariffs, StoreLike

DEFAULT_MAX_CONCURRENCY = 4
DEFAULT_MEMORY_TTL = timedelta(minutes=30)
DEFAULT_SAVE_DELAY = 30.0
_NET_METERING_END_DAY = datetime.fromisoformat(NET_METERING_END_DATE_STR).date()


@dataclass(frozen=True, slots=True)
class _MemoryHourlyBucket:
    """An hourly result that must not be persisted yet."""

    data: HourlyTariffData
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class _MemoryDailyPrice:
    """A daily result that must not be persisted yet."""

    price: float
    expires_at: datetime
    market_price: float | None = None


_T = TypeVar("_T")


def _utcnow() -> datetime:
    """Return the current UTC time."""
    return datetime.now(timezone.utc)


def _previous_month(value: date) -> tuple[int, int]:
    """Return the year/month tuple preceding value's month."""
    if value.month == 1:
        return value.year - 1, 12
    return value.year, value.month - 1


class TariffCache:
    """Cache public ANWB tariff data across coordinators and restarts."""

    def __init__(
        self,
        store: StoreLike | None,
        timezone_name: str,
        *,
        clock: Callable[[], datetime] = _utcnow,
        memory_ttl: timedelta = DEFAULT_MEMORY_TTL,
        save_delay: float = DEFAULT_SAVE_DELAY,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    ) -> None:
        """Initialize the tariff cache."""
        if memory_ttl <= timedelta(0):
            raise ValueError("memory_ttl must be positive")
        if save_delay < 0:
            raise ValueError("save_delay must not be negative")
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be at least one")

        self._timezone_name = timezone_name
        self._timezone = ZoneInfo(timezone_name)
        self._clock = clock
        self._memory_ttl = memory_ttl
        self._persisted = PersistentTariffs(
            store,
            timezone_name,
            self._timezone,
            today=lambda: self._local_today(self._now()),
            save_delay=save_delay,
        )
        self._semaphore = asyncio.Semaphore(max_concurrency)

        self._inflight: dict[tuple[Any, ...], asyncio.Task[Any]] = {}

        self._memory_hourly: dict[
            tuple[Commodity, str],
            _MemoryHourlyBucket,
        ] = {}
        self._memory_daily: dict[
            tuple[Commodity, str],
            _MemoryDailyPrice,
        ] = {}

    @property
    def timezone_name(self) -> str:
        """Return the timezone used for local tariff buckets."""
        return self._timezone_name

    def hourly_prices_are_complete(
        self,
        local_day: date,
        prices: Mapping[str, Any],
    ) -> bool:
        """Return whether a price map covers every real hour in local_day."""
        local_day = self._validated_date(local_day)
        normalized = normalized_price_map(local_day, self._timezone, prices)
        return expected_hour_keys(local_day, self._timezone).issubset(normalized)

    async def async_initialize(self) -> None:
        """Load and validate persisted tariff data once."""
        await self._persisted.async_initialize()

    async def async_get_hourly_day(
        self,
        commodity: Commodity,
        local_day: date,
        fetch: HourlyFetchCallback,
    ) -> HourlyTariffData:
        """Return one local day's hourly tariffs, fetching when necessary."""
        await self.async_initialize()
        commodity = self._validated_commodity(commodity)
        local_day = self._validated_date(local_day)
        day_key = local_day.isoformat()

        cached = self._persisted.hourly[commodity].get(day_key)
        if cached is not None and self._hourly_market_is_complete(
            commodity, local_day, cached
        ):
            return self._copy_hourly(cached)

        now = self._now()
        memory_key = (commodity, day_key)
        previous_memory = self._memory_hourly.get(memory_key)
        if (
            previous_memory is not None
            and local_day < self._local_today(now)
            and is_complete_hourly_day(local_day, self._timezone, previous_memory.data)
        ):
            if self._persisted.hourly[commodity].get(day_key) != previous_memory.data:
                self._persisted.hourly[commodity][day_key] = previous_memory.data
                self._persisted.schedule_save()
            if self._hourly_market_is_complete(
                commodity, local_day, previous_memory.data
            ):
                self._memory_hourly.pop(memory_key, None)
                return self._copy_hourly(previous_memory.data)
        if previous_memory is not None and previous_memory.expires_at > now:
            return self._copy_hourly(previous_memory.data)

        async def _fetch_and_cache() -> HourlyTariffData:
            async with self._semaphore:
                fetched = await fetch()
            if not isinstance(fetched, HourlyTariffData):
                raise TypeError("hourly fetch callback must return HourlyTariffData")

            current = self._memory_hourly.get(memory_key)
            base = (
                current.data
                if current is not None
                else self._persisted.hourly[commodity].get(day_key)
            )
            normalized = normalize_hourly_data(
                local_day,
                self._timezone,
                fetched,
                base=base,
            )
            current_now = self._now()
            persist = local_day < self._local_today(
                current_now
            ) and is_complete_hourly_day(local_day, self._timezone, normalized)
            if persist:
                self._persisted.hourly[commodity][day_key] = normalized
                self._persisted.schedule_save()

            if persist and self._hourly_market_is_complete(
                commodity, local_day, normalized
            ):
                self._memory_hourly.pop(memory_key, None)
            else:
                self._memory_hourly[memory_key] = _MemoryHourlyBucket(
                    normalized,
                    current_now + self._memory_ttl,
                )
            return normalized

        result = await self._single_flight(
            ("HOUR", commodity, day_key),
            _fetch_and_cache,
        )
        return self._copy_hourly(result)

    async def async_get_cached_hourly_day(
        self,
        commodity: Commodity,
        local_day: date,
    ) -> HourlyTariffData:
        """Return available cached hourly tariffs without starting a fetch."""
        await self.async_initialize()
        commodity = self._validated_commodity(commodity)
        local_day = self._validated_date(local_day)
        day_key = local_day.isoformat()
        cached = self._persisted.hourly[commodity].get(day_key)
        if cached is not None:
            return self._copy_hourly(cached)
        memory = self._memory_hourly.get((commodity, day_key))
        if memory is not None and memory.expires_at > self._now():
            return self._copy_hourly(memory.data)
        return HourlyTariffData({})

    async def async_get_daily_tariffs(
        self,
        commodity: Commodity,
        required_dates: Collection[date],
        fetch: DailyFetchCallback,
    ) -> DailyTariffData:
        """Return available daily tariffs and fetch each missing date."""
        await self.async_initialize()
        commodity = self._validated_commodity(commodity)
        required = frozenset(self._validated_date(value) for value in required_dates)
        if not required:
            return DailyTariffData({}, {})

        now = self._now()
        missing = self._missing_daily_dates(commodity, required, now)
        if missing:

            async def _fetch_and_cache() -> None:
                async with self._semaphore:
                    fetched = await fetch(missing)
                if not isinstance(fetched, DailyTariffData):
                    raise TypeError("daily fetch callback must return DailyTariffData")

                raw_all_in = fetched.all_in_prices
                raw_market = fetched.market_prices

                current_now = self._now()
                today = self._local_today(current_now)
                changed_persistent = False
                for raw_date, raw_price in raw_all_in.items():
                    local_date = parse_local_date(raw_date)
                    price = finite_number(raw_price)
                    if local_date is None or price is None:
                        continue

                    market_price = finite_number(raw_market.get(raw_date))
                    day_key = local_date.isoformat()
                    memory_key = (commodity, day_key)
                    if local_date < today:
                        if self._persisted.daily[commodity].get(day_key) != price:
                            self._persisted.daily[commodity][day_key] = price
                            changed_persistent = True
                        if (
                            market_price is not None
                            and self._persisted.daily_market[commodity].get(day_key)
                            != market_price
                        ):
                            self._persisted.daily_market[commodity][day_key] = market_price
                            changed_persistent = True
                        self._memory_daily.pop(memory_key, None)
                    else:
                        self._memory_daily[memory_key] = _MemoryDailyPrice(
                            price,
                            current_now + self._memory_ttl,
                            market_price=market_price,
                        )

                if changed_persistent:
                    self._persisted.schedule_save()

            await self._single_flight(
                (
                    "DAY",
                    commodity,
                    tuple(sorted(day.isoformat() for day in missing)),
                ),
                _fetch_and_cache,
            )

        return self._daily_tariff_result(commodity, required, self._now())

    async def async_get_cached_daily_tariffs(
        self,
        commodity: Commodity,
        required_dates: Collection[date],
    ) -> DailyTariffData:
        """Return cached DAY tariffs without starting a fetch."""
        await self.async_initialize()
        commodity = self._validated_commodity(commodity)
        required = frozenset(self._validated_date(value) for value in required_dates)
        return self._daily_tariff_result(commodity, required, self._now())

    async def async_prune(self) -> None:
        """Retain HOUR current/previous months and DAY current/previous years."""
        await self.async_initialize()
        now = self._now()
        today = self._local_today(now)
        keep_months = {
            (today.year, today.month),
            _previous_month(today),
        }
        keep_years = {today.year, today.year - 1}
        changed = False

        for (commodity, day_key), bucket in tuple(self._memory_hourly.items()):
            local_day = parse_local_date(day_key)
            if (
                local_day is not None
                and local_day < today
                and is_complete_hourly_day(local_day, self._timezone, bucket.data)
            ):
                if self._persisted.hourly[commodity].get(day_key) != bucket.data:
                    self._persisted.hourly[commodity][day_key] = bucket.data
                    changed = True
                if self._hourly_market_is_complete(commodity, local_day, bucket.data):
                    self._memory_hourly.pop((commodity, day_key), None)

        if self._persisted.prune(keep_months, keep_years):
            changed = True

        self._memory_hourly = {
            key: value
            for key, value in self._memory_hourly.items()
            if value.expires_at > now
        }
        self._memory_daily = {
            key: value
            for key, value in self._memory_daily.items()
            if value.expires_at > now
        }

        if changed:
            self._persisted.schedule_save()

    async def _single_flight(
        self,
        key: tuple[Any, ...],
        operation: Callable[[], Awaitable[_T]],
    ) -> _T:
        """Run one shielded operation for identical concurrent requests."""
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(operation())
            self._inflight[key] = task
            task.add_done_callback(
                lambda completed, request_key=key: self._finish_inflight(
                    request_key,
                    completed,
                )
            )
        return await asyncio.shield(task)

    def _finish_inflight(
        self,
        key: tuple[Any, ...],
        task: asyncio.Task[Any],
    ) -> None:
        """Remove a completed single-flight task and consume orphaned failures."""
        if self._inflight.get(key) is task:
            self._inflight.pop(key, None)
        if not task.cancelled():
            task.exception()

    def _hourly_market_is_complete(
        self,
        commodity: Commodity,
        local_day: date,
        data: HourlyTariffData,
    ) -> bool:
        return commodity == "gas" or expected_hour_keys(
            local_day, self._timezone
        ).issubset(data.market_prices)

    def _missing_daily_dates(
        self,
        commodity: Commodity,
        required: frozenset[date],
        now: datetime,
    ) -> frozenset[date]:
        """Return required dates absent from persistent or live memory data."""
        missing: set[date] = set()
        for local_day in required:
            day_key = local_day.isoformat()
            need_market = (
                commodity == "electricity" and local_day >= _NET_METERING_END_DAY
            )

            if day_key in self._persisted.daily[commodity] and (
                not need_market or day_key in self._persisted.daily_market[commodity]
            ):
                continue

            memory_key = (commodity, day_key)
            memory = self._memory_daily.get(memory_key)
            if (
                memory is not None
                and memory.expires_at > now
                and (not need_market or memory.market_price is not None)
            ):
                continue
            self._memory_daily.pop(memory_key, None)
            missing.add(local_day)
        return frozenset(missing)

    def _daily_tariff_result(
        self,
        commodity: Commodity,
        required: frozenset[date],
        now: datetime,
    ) -> DailyTariffData:
        """Return detached immutable maps for available required dates."""
        all_in_result: dict[str, float] = {}
        market_result: dict[str, float] = {}
        for local_day in sorted(required):
            day_key = local_day.isoformat()
            if day_key in self._persisted.daily[commodity]:
                all_in_result[day_key] = self._persisted.daily[commodity][day_key]
                if day_key in self._persisted.daily_market[commodity]:
                    market_result[day_key] = self._persisted.daily_market[commodity][day_key]
                continue

            memory_key = (commodity, day_key)
            memory = self._memory_daily.get(memory_key)
            if memory is not None and memory.expires_at > now:
                all_in_result[day_key] = memory.price
                if memory.market_price is not None:
                    market_result[day_key] = memory.market_price
            else:
                self._memory_daily.pop(memory_key, None)
        return DailyTariffData(all_in_result, market_result)

    @staticmethod
    def _copy_hourly(data: HourlyTariffData) -> HourlyTariffData:
        """Return a detached immutable hourly value object."""
        return HourlyTariffData(data.all_in_prices, data.market_prices)

    def _now(self) -> datetime:
        """Return the injected clock as an aware UTC datetime."""
        now = self._clock()
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        return now.astimezone(timezone.utc)

    def _local_today(self, now: datetime) -> date:
        """Return the current date in the configured Home Assistant timezone."""
        return now.astimezone(self._timezone).date()

    @staticmethod
    def _validated_commodity(commodity: Commodity) -> Commodity:
        """Validate a public commodity argument."""
        if commodity not in COMMODITIES:
            raise ValueError(f"Unsupported tariff commodity: {commodity!r}")
        return commodity

    @staticmethod
    def _validated_date(value: date) -> date:
        """Validate a local-day argument without accepting datetimes."""
        if not isinstance(value, date) or isinstance(value, datetime):
            raise TypeError("local tariff days must be datetime.date values")
        return value

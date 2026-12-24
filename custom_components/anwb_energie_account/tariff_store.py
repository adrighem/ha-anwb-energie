"""Persisted tariffs of closed days: what is kept, loaded and saved."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping
from datetime import date, tzinfo
from typing import Any, Protocol, TypedDict

from .tariff_data import (
    COMMODITIES,
    Commodity,
    HourlyTariffData,
    finite_number,
    is_complete_hourly_day,
    normalize_hourly_data,
    parse_local_date,
)

_LOGGER = logging.getLogger(__name__)

CACHE_SCHEMA_VERSION = 1


class _HourlyBucketJSON(TypedDict):
    """JSON representation of a complete local HOUR bucket."""

    all_in: dict[str, float]
    market: dict[str, float]


class _CommodityCacheJSON(TypedDict, total=False):
    """JSON tariff data for one commodity."""

    HOUR: dict[str, _HourlyBucketJSON]
    DAY: dict[str, float]
    DAY_MARKET: dict[str, float]


class _CacheJSON(TypedDict):
    """Versioned JSON payload stored by Home Assistant."""

    schema_version: int
    timezone: str
    commodities: dict[str, _CommodityCacheJSON]


class StoreLike(Protocol):
    """Small subset of Home Assistant Store used by the tariff cache."""

    async def async_load(self) -> Mapping[str, Any] | None:
        """Load the stored payload."""

    def async_delay_save(
        self,
        data_func: Callable[[], Mapping[str, Any]],
        delay: float,
    ) -> None:
        """Schedule a coalesced delayed save."""


class PersistentTariffs:
    """Tariff maps that survive restarts, keyed by ISO local date.

    Callers change ``hourly``, ``daily`` and ``daily_market`` directly and then
    call ``schedule_save``.
    """

    def __init__(
        self,
        store: StoreLike | None,
        timezone_name: str,
        zone: tzinfo,
        *,
        today: Callable[[], date],
        save_delay: float,
    ) -> None:
        """Initialize empty maps backed by an optional store."""
        self._store = store
        self._timezone_name = timezone_name
        self._zone = zone
        self._today = today
        self._save_delay = save_delay
        self._initialized = False
        self._initialize_lock = asyncio.Lock()
        self._save_scheduled = False

        self.hourly: dict[Commodity, dict[str, HourlyTariffData]] = {
            commodity: {} for commodity in COMMODITIES
        }
        self.daily: dict[Commodity, dict[str, float]] = {
            commodity: {} for commodity in COMMODITIES
        }
        self.daily_market: dict[Commodity, dict[str, float]] = {
            commodity: {} for commodity in COMMODITIES
        }

    async def async_initialize(self) -> None:
        """Load and validate persisted tariff data once."""
        if self._initialized:
            return

        async with self._initialize_lock:
            if self._initialized:
                return

            payload: Mapping[str, Any] | None = None
            if self._store is not None:
                try:
                    payload = await self._store.async_load()
                # A disposable cache must never block integration setup.
                except Exception:  # noqa: BLE001
                    _LOGGER.warning(
                        "Unable to load the tariff cache; starting with an empty cache"
                    )

            needs_rewrite = False
            if payload is not None:
                needs_rewrite = (
                    self._load_payload(payload)
                    if isinstance(payload, Mapping)
                    else True
                )

            self._initialized = True
            if needs_rewrite:
                self.schedule_save()

    def prune(
        self,
        keep_months: set[tuple[int, int]],
        keep_years: set[int],
    ) -> bool:
        """Drop HOUR and DAY data outside the retained periods.

        Returns whether anything was removed; saving is left to the caller.
        """
        changed = False
        for commodity in COMMODITIES:
            hourly = self.hourly[commodity]
            for day_key in tuple(hourly):
                local_day = parse_local_date(day_key)
                if (
                    local_day is None
                    or (local_day.year, local_day.month) not in keep_months
                ):
                    del hourly[day_key]
                    changed = True

            for daily in (self.daily[commodity], self.daily_market[commodity]):
                for day_key in tuple(daily):
                    local_day = parse_local_date(day_key)
                    if local_day is None or local_day.year not in keep_years:
                        del daily[day_key]
                        changed = True
        return changed

    def schedule_save(self) -> None:
        """Schedule one delayed save containing the latest cache snapshot."""
        if self._store is None or self._save_scheduled:
            return

        self._save_scheduled = True

        def _serialize_when_due() -> Mapping[str, Any]:
            self._save_scheduled = False
            return self._serialize()

        self._store.async_delay_save(_serialize_when_due, self._save_delay)

    def _load_payload(self, payload: Mapping[str, Any]) -> bool:
        """Load a valid payload, returning whether it should be rewritten."""
        if (
            payload.get("schema_version") != CACHE_SCHEMA_VERSION
            or payload.get("timezone") != self._timezone_name
            or not isinstance(payload.get("commodities"), Mapping)
        ):
            return True

        commodities = payload["commodities"]
        needs_rewrite = False
        today = self._today()
        for commodity in COMMODITIES:
            raw_commodity = commodities.get(commodity)
            if not isinstance(raw_commodity, Mapping):
                needs_rewrite = True
                continue

            if not self._load_hourly(commodity, raw_commodity.get("HOUR"), today):
                needs_rewrite = True

            raw_daily = raw_commodity.get("DAY")
            if not isinstance(raw_daily, Mapping) or not self._load_daily(
                self.daily[commodity], raw_daily, today
            ):
                needs_rewrite = True

            # DAY_MARKET is only written when there is market data.
            raw_daily_market = raw_commodity.get("DAY_MARKET")
            if isinstance(raw_daily_market, Mapping) and not self._load_daily(
                self.daily_market[commodity], raw_daily_market, today
            ):
                needs_rewrite = True

        if set(commodities) != set(COMMODITIES):
            needs_rewrite = True
        return needs_rewrite

    def _load_hourly(self, commodity: Commodity, raw_hourly: Any, today: date) -> bool:
        """Load the complete closed HOUR days; return False if any was rejected."""
        if not isinstance(raw_hourly, Mapping):
            return False
        valid = True
        for raw_day, raw_bucket in raw_hourly.items():
            local_day = parse_local_date(raw_day)
            if (
                local_day is None
                or local_day >= today
                or not isinstance(raw_bucket, Mapping)
            ):
                valid = False
                continue

            raw_all_in = raw_bucket.get("all_in")
            raw_market = raw_bucket.get("market")
            if not isinstance(raw_all_in, Mapping) or not isinstance(
                raw_market, Mapping
            ):
                valid = False
                continue

            normalized = normalize_hourly_data(
                local_day,
                self._zone,
                HourlyTariffData(raw_all_in, raw_market),
            )
            if not is_complete_hourly_day(local_day, self._zone, normalized):
                valid = False
                continue
            self.hourly[commodity][local_day.isoformat()] = normalized
        return valid

    @staticmethod
    def _load_daily(
        target: dict[str, float],
        raw_daily: Mapping[str, Any],
        today: date,
    ) -> bool:
        """Load closed DAY prices; return False if any was rejected."""
        valid = True
        for raw_day, raw_price in raw_daily.items():
            local_day = parse_local_date(raw_day)
            price = finite_number(raw_price)
            if local_day is None or local_day >= today or price is None:
                valid = False
                continue
            target[local_day.isoformat()] = price
        return valid

    def _serialize(self) -> _CacheJSON:
        """Create a detached, deterministic JSON-compatible cache payload."""
        commodities: dict[str, _CommodityCacheJSON] = {}
        for commodity in COMMODITIES:
            commodity_payload: _CommodityCacheJSON = {
                "HOUR": {
                    day_key: {
                        "all_in": dict(sorted(bucket.all_in_prices.items())),
                        "market": dict(sorted(bucket.market_prices.items())),
                    }
                    for day_key, bucket in sorted(self.hourly[commodity].items())
                },
                "DAY": dict(sorted(self.daily[commodity].items())),
            }
            if self.daily_market[commodity]:
                commodity_payload["DAY_MARKET"] = dict(
                    sorted(self.daily_market[commodity].items())
                )
            commodities[commodity] = commodity_payload

        return {
            "schema_version": CACHE_SCHEMA_VERSION,
            "timezone": self._timezone_name,
            "commodities": commodities,
        }

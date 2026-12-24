"""Tariff value objects and the local-day rules they follow."""

from __future__ import annotations

import math
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone, tzinfo
from types import MappingProxyType
from typing import Any, Literal

Commodity = Literal["electricity", "gas"]
COMMODITIES: tuple[Commodity, ...] = ("electricity", "gas")


@dataclass(frozen=True, slots=True)
class HourlyTariffData:
    """Normalized hourly tariff maps keyed by UTC hour."""

    all_in_prices: Mapping[str, float]
    market_prices: Mapping[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Detach the maps supplied by callers and expose them read-only."""
        object.__setattr__(
            self,
            "all_in_prices",
            MappingProxyType(dict(self.all_in_prices)),
        )
        object.__setattr__(
            self,
            "market_prices",
            MappingProxyType(dict(self.market_prices)),
        )


@dataclass(frozen=True, slots=True)
class DailyTariffData:
    """Normalized daily tariff maps keyed by local date."""

    all_in_prices: Mapping[str, float]
    market_prices: Mapping[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Detach the maps supplied by callers and expose them read-only."""
        object.__setattr__(
            self,
            "all_in_prices",
            MappingProxyType(dict(self.all_in_prices)),
        )
        object.__setattr__(
            self,
            "market_prices",
            MappingProxyType(dict(self.market_prices)),
        )


HourlyFetchCallback = Callable[[], Awaitable[HourlyTariffData]]
DailyFetchCallback = Callable[[frozenset[date]], Awaitable[DailyTariffData]]


def finite_number(value: Any) -> float | None:
    """Return a finite float while preserving valid zero and negative values."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None

    number = float(value)
    return number if math.isfinite(number) else None


def parse_local_date(value: Any) -> date | None:
    """Parse an exact ISO local-date key."""
    if not isinstance(value, str):
        return None
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.isoformat() == value else None


def _normalize_utc_hour(value: Any) -> str | None:
    """Normalize an aware ISO timestamp to an exact UTC-hour key."""
    if not isinstance(value, str) or not value:
        return None
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if (
        parsed.tzinfo is None
        or parsed.minute != 0
        or parsed.second != 0
        or parsed.microsecond != 0
    ):
        return None
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:00:00.000Z")


def normalized_price_map(
    local_day: date,
    zone: tzinfo,
    prices: Mapping[str, Any],
) -> dict[str, float]:
    """Return finite prices for local_day under canonical UTC-hour keys."""
    normalized: dict[str, float] = {}
    for raw_timestamp, raw_price in prices.items():
        timestamp = _normalize_utc_hour(raw_timestamp)
        price = finite_number(raw_price)
        if timestamp is None or price is None:
            continue

        parsed = datetime.fromisoformat(timestamp.removesuffix("Z") + "+00:00")
        if parsed.astimezone(zone).date() == local_day:
            normalized[timestamp] = price
    return normalized


def normalize_hourly_data(
    local_day: date,
    zone: tzinfo,
    fetched: HourlyTariffData,
    *,
    base: HourlyTariffData | None = None,
) -> HourlyTariffData:
    """Normalize, validate, and merge one local day's hourly maps."""
    all_in = dict(base.all_in_prices) if base is not None else {}
    market = dict(base.market_prices) if base is not None else {}
    all_in.update(normalized_price_map(local_day, zone, fetched.all_in_prices))
    market.update(normalized_price_map(local_day, zone, fetched.market_prices))
    return HourlyTariffData(all_in, market)


def expected_hour_keys(local_day: date, zone: tzinfo) -> set[str]:
    """Return the 23, 24, or 25 UTC keys belonging to a local day."""
    start_local = datetime.combine(local_day, time.min, zone)
    end_local = datetime.combine(
        local_day + timedelta(days=1),
        time.min,
        zone,
    )
    current = start_local.astimezone(timezone.utc)
    end = end_local.astimezone(timezone.utc)
    keys: set[str] = set()
    while current < end:
        keys.add(current.strftime("%Y-%m-%dT%H:00:00.000Z"))
        current += timedelta(hours=1)
    return keys


def is_complete_hourly_day(
    local_day: date,
    zone: tzinfo,
    data: HourlyTariffData,
) -> bool:
    """Return whether every real hour in a local day has an all-in tariff."""
    return expected_hour_keys(local_day, zone).issubset(data.all_in_prices)

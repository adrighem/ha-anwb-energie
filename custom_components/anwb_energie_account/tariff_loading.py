"""Load the tariffs of a refresh through the shared cache.

A failed request never fails the refresh: it is logged, and whatever the cache
already holds is used instead where possible.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Collection
from dataclasses import dataclass
from datetime import date

from .errors import KrakenTokenExpired
from .tariff_cache import TariffCache
from .tariff_client import HourlyTariffBatch, TariffClient
from .tariff_data import Commodity, HourlyTariffData

_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class HourlyPrices:
    """Hourly prices keyed by UTC hour."""

    electricity: dict[str, float]
    electricity_market: dict[str, float]
    gas: dict[str, float]


@dataclass(frozen=True)
class DailyPrices:
    """Daily prices keyed by local date; ``fetched`` is False for cache fallback."""

    all_in: dict[str, float]
    market: dict[str, float]
    fetched: bool


async def _async_load_hourly_day(
    cache: TariffCache,
    batch: HourlyTariffBatch,
    commodity: Commodity,
    local_day: date,
    *,
    reported: set[Exception],
) -> HourlyTariffData:
    try:
        return await cache.async_get_hourly_day(
            commodity,
            local_day,
            functools.partial(batch.async_fetch, local_day),
        )
    except KrakenTokenExpired:
        raise
    except Exception as err:
        # The days of a window share one request and so its exception object.
        if err not in reported:
            reported.add(err)
            _LOGGER.warning(
                "Failed to fetch part of the %s tariff window: %s", commodity, err
            )
        return await cache.async_get_cached_hourly_day(commodity, local_day)


async def _async_load_hourly_days(
    cache: TariffCache,
    client: TariffClient,
    commodity: Commodity,
    days: Collection[date],
) -> list[HourlyTariffData]:
    batch = client.hourly_batch(commodity, days)
    reported: set[Exception] = set()
    return await asyncio.gather(
        *(
            _async_load_hourly_day(
                cache, batch, commodity, local_day, reported=reported
            )
            for local_day in sorted(days)
        )
    )


async def async_load_hourly_prices(
    cache: TariffCache,
    client: TariffClient,
    electricity_days: Collection[date],
    gas_days: Collection[date],
) -> HourlyPrices:
    """Return the hourly prices of the requested local days."""
    electricity, gas = await asyncio.gather(
        _async_load_hourly_days(cache, client, "electricity", electricity_days),
        _async_load_hourly_days(cache, client, "gas", gas_days),
    )
    prices = HourlyPrices({}, {}, {})
    for tariffs in electricity:
        prices.electricity.update(tariffs.all_in_prices)
        prices.electricity_market.update(tariffs.market_prices)
    for tariffs in gas:
        prices.gas.update(tariffs.all_in_prices)
    return prices


async def async_load_daily_prices(
    cache: TariffCache,
    client: TariffClient,
    commodity: Commodity,
    days: Collection[date],
) -> DailyPrices:
    """Return the daily prices of the requested local dates."""
    if not days:
        return DailyPrices({}, {}, fetched=True)
    try:
        tariffs = await cache.async_get_daily_tariffs(
            commodity,
            days,
            functools.partial(client.async_fetch_daily, commodity),
        )
        fetched = True
    except KrakenTokenExpired:
        raise
    except Exception as err:
        _LOGGER.warning("Failed to fetch year-to-date %s daily tariffs: %s", commodity, err)
        tariffs = await cache.async_get_cached_daily_tariffs(commodity, days)
        fetched = False
    return DailyPrices(dict(tariffs.all_in_prices), dict(tariffs.market_prices), fetched)

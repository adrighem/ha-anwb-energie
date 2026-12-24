"""The tariffs needed to price one refresh's meter readings."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date

from .account_usage import CacheRows, MeterReadings
from .refresh_period import RefreshPeriod
from .tariff_cache import TariffCache
from .tariff_client import TariffClient
from .tariff_loading import (
    DailyPrices,
    HourlyPrices,
    async_load_daily_prices,
    async_load_hourly_prices,
)
from .tariffs import (
    build_daily_export_price_map,
    build_export_price_map,
    closed_prior_month_data,
)
from .time_utils import used_local_dates


@dataclass(frozen=True)
class TariffDays:
    """Local days with usage, per commodity and tariff interval."""

    electricity_hourly: set[date]
    gas_hourly: set[date]
    electricity_daily: set[date]
    gas_daily: set[date]


@dataclass(frozen=True)
class ConsumptionTariffs:
    """Prices of one refresh, including what exported energy is worth."""

    hourly: HourlyPrices
    export: dict[str, float]
    electricity_daily: DailyPrices
    export_daily: dict[str, float]
    gas_daily: DailyPrices


def _closed_month_days(daily: CacheRows, period: RefreshPeriod) -> set[date]:
    """Return days of earlier months that are priced per day."""
    if period.now.month == 1:
        return set()
    return used_local_dates(
        closed_prior_month_data(daily.rows, period.current_month_start)
    )


def required_tariff_days(
    imports: MeterReadings,
    exports: MeterReadings,
    gas: MeterReadings,
    has_gas: bool,
    period: RefreshPeriod,
) -> TariffDays:
    """Return the days that need a tariff.

    Rows before the month feed the statistics import; their days join the same
    fetch, because price maps are only read by row timestamp.
    """
    return TariffDays(
        electricity_hourly=used_local_dates(imports.hourly)
        | used_local_dates(exports.hourly),
        gas_hourly=used_local_dates(gas.hourly) if has_gas else set(),
        electricity_daily=_closed_month_days(imports.daily, period)
        | _closed_month_days(exports.daily, period),
        gas_daily=_closed_month_days(gas.daily, period) if has_gas else set(),
    )


async def async_load_consumption_tariffs(
    cache: TariffCache,
    client: TariffClient,
    days: TariffDays,
) -> ConsumptionTariffs:
    """Load the tariffs of ``days`` and derive the export prices."""
    hourly, electricity_daily, gas_daily = await asyncio.gather(
        async_load_hourly_prices(
            cache, client, days.electricity_hourly, days.gas_hourly
        ),
        async_load_daily_prices(cache, client, "electricity", days.electricity_daily),
        async_load_daily_prices(cache, client, "gas", days.gas_daily),
    )
    return ConsumptionTariffs(
        hourly=hourly,
        export=build_export_price_map(hourly.electricity, hourly.electricity_market),
        electricity_daily=electricity_daily,
        export_daily=build_daily_export_price_map(
            electricity_daily.all_in, electricity_daily.market
        ),
        gas_daily=gas_daily,
    )

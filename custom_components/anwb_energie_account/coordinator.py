"""Coordinators of the ANWB Energie Account integration.

This module holds the consumption refresh and is the entry point for the other
coordinator types.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util

from .account_cache import AccountCacheClient, Row
from .account_overview import AccountOverview, async_fetch_account_overview
from .account_usage import (
    MeterReadings,
    async_fetch_electricity,
    async_fetch_gas,
    async_fetch_prior_year_tail,
)
from .api import AsyncConfigEntryAuth
from .base_coordinator import ANWBBaseCoordinator
from .const import DOMAIN
from .consumption_tariffs import (
    ConsumptionTariffs,
    async_load_consumption_tariffs,
    required_tariff_days,
)
from .dns_fallback import may_reuse_data_after
from .electricity_summary import summarize_electricity
from .errors import KrakenTokenExpired
from .gas_summary import summarize_gas
from .kraken_cost_source import KrakenCostSource
from .pricing_coordinator import ANWBPricingCoordinator
from .refresh_period import RefreshPeriod
from .statistics_import import async_insert_statistics
from .tariff_cache import TariffCache
from .time_utils import as_local

_LOGGER = logging.getLogger(__name__)


class ANWBConsumptionCoordinator(ANWBBaseCoordinator):
    """Class to manage fetching ANWB Energie Account consumption data."""

    def __init__(
        self,
        hass: HomeAssistant,
        auth: AsyncConfigEntryAuth,
        config_entry: ConfigEntry,
        tariff_cache: TariffCache | None = None,
    ) -> None:
        super().__init__(
            hass,
            _LOGGER,
            name=f"{DOMAIN}_consumption",
            update_interval=timedelta(hours=6),
            auth=auth,
            config_entry=config_entry,
            tariff_cache=tariff_cache,
        )
        self.account_cache = AccountCacheClient(
            self._async_fetch_authenticated,
            account_number=lambda: self._account_number,
        )
        self.kraken_costs = KrakenCostSource(
            self.kraken,
            token=lambda: self._kraken_token,
            account_number=lambda: self._account_number,
        )
        self._overview_warnings: dict[str, set[str]] = {}

    async def _async_fetch_authenticated(self, url: str) -> dict[str, Any]:
        return await self._async_fetch_data(url, self._kraken_token)

    def _cached_data_for(
        self,
        err: Exception,
        *,
        after_token_refresh: bool,
    ) -> dict[str, Any] | None:
        """Keep the last data only through a short DNS outage."""
        if self.data is None or not may_reuse_data_after(
            err, self.last_successful_update, dt_util.utcnow()
        ):
            return None
        if after_token_refresh:
            _LOGGER.warning("DNS failure after token refresh, using cached data: %s", err)
        else:
            _LOGGER.warning("DNS failure, using cached data: %s", err)
        return self.data

    async def _async_update_data_internal(self) -> dict[str, Any]:
        await self._async_ensure_account()
        period = RefreshPeriod.at(as_local(dt_util.utcnow()))
        previous: Mapping[str, Any] = self.data if isinstance(self.data, dict) else {}

        imports, exports = await async_fetch_electricity(self.account_cache, period)
        # After the usage requests, which have proven that the token is valid.
        overview = await async_fetch_account_overview(
            self._async_fetch_authenticated,
            self._account_number,
            previous=AccountOverview.from_data(previous),
            warned=self._overview_warnings,
            now=period.now,
        )
        gas, has_gas = await async_fetch_gas(self.account_cache, period, previous)
        imports, exports, gas = await self._async_add_prior_year_tail(
            period, imports, exports, gas, has_gas
        )

        tariffs = await async_load_consumption_tariffs(
            self.tariff_cache,
            self.tariffs,
            required_tariff_days(imports, exports, gas, has_gas, period),
        )
        await self.tariff_cache.async_prune()

        provider_result = await self.kraken_costs.async_get_electricity_costs(
            period.now, period.current_month_start
        )
        electricity = summarize_electricity(
            imports, exports, tariffs, provider_result, previous, period
        )
        gas_summary = summarize_gas(gas, has_gas, tariffs, previous, period)

        await self._async_import_statistics(imports, exports, gas, tariffs, period)

        return {
            **electricity.as_data(),
            **gas_summary.as_data(),
            **asdict(overview),
            "monthly_period_start": period.monthly_period_start,
            "yearly_period_start": period.yearly_period_start,
            "year_to_date_cost_calculation_method": "daily_closed_months_hourly_current_month",
            "account_number": self._account_number,
            "account_address": self._account_address,
        }

    async def _async_add_prior_year_tail(
        self,
        period: RefreshPeriod,
        imports: MeterReadings,
        exports: MeterReadings,
        gas: MeterReadings,
        has_gas: bool,
    ) -> tuple[MeterReadings, MeterReadings, MeterReadings]:
        """Add December rows to the statistics-only tail, early in January."""
        earlier = await async_fetch_prior_year_tail(
            self.account_cache, period.now, has_gas, period.month_start
        )
        return (
            imports.with_earlier_tail(earlier["electricity"]),
            exports.with_earlier_tail(earlier["production"]),
            gas.with_earlier_tail(earlier["gas"]) if has_gas else replace(gas, tail=[]),
        )

    async def _async_import_statistics(
        self,
        imports: MeterReadings,
        exports: MeterReadings,
        gas: MeterReadings,
        tariffs: ConsumptionTariffs,
        period: RefreshPeriod,
    ) -> None:
        await self._insert_statistics(
            imports.hourly,
            exports.hourly,
            tariffs.hourly.electricity,
            gas.hourly,
            tariffs.hourly.gas,
            export_price_map=tariffs.export,
            skip_missing_tariff_before=period.month_start,
        )

    async def _insert_statistics(
        self,
        import_data: list[Row],
        export_data: list[Row],
        price_map: dict[str, float],
        gas_data: list[Row],
        gas_price_map: dict[str, float],
        export_price_map: dict[str, float],
        skip_missing_tariff_before: datetime | None = None,
    ) -> None:
        """Insert ANWB statistics."""
        await async_insert_statistics(
            self.hass,
            self._account_number,
            import_data,
            export_data,
            price_map,
            gas_data,
            gas_price_map,
            export_price_map,
            skip_missing_tariff_before=skip_missing_tariff_before,
        )


@dataclass
class ANWBEnergieAccountData:
    """Data for the ANWB Energie Account integration."""

    consumption: ANWBConsumptionCoordinator
    pricing: ANWBPricingCoordinator
    tariff_cache: TariffCache


type ANWBEnergieAccountConfigEntry = ConfigEntry[ANWBEnergieAccountData]

__all__ = [
    "ANWBBaseCoordinator",
    "ANWBConsumptionCoordinator",
    "ANWBEnergieAccountConfigEntry",
    "ANWBEnergieAccountData",
    "ANWBPricingCoordinator",
    "KrakenTokenExpired",
]

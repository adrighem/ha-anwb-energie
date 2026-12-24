"""Coordinator for today's and tomorrow's hourly tariffs."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from datetime import date, datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util

from .api import AsyncConfigEntryAuth
from .base_coordinator import ANWBBaseCoordinator
from .const import DOMAIN
from .tariff_cache import TariffCache
from .tariff_loading import async_load_hourly_prices
from .tariffs import numeric_tariff_map
from .time_utils import as_local, local_date_for_api_datetime

_LOGGER = logging.getLogger(__name__)

# Local hour from which ANWB is expected to have published tomorrow's prices.
_ELECTRICITY_PUBLICATION_HOUR = 13
_GAS_PUBLICATION_HOUR = 6


def _published_days(local_now: datetime, publication_hour: int) -> list[date]:
    today = local_now.date()
    if local_now.hour < publication_hour:
        return [today]
    return [today, today + timedelta(days=1)]


def _only_days(prices: Mapping[str, float], days: tuple[date, date]) -> dict[str, float]:
    return {
        key: value
        for key, value in prices.items()
        if local_date_for_api_datetime(key) in days
    }


class ANWBPricingCoordinator(ANWBBaseCoordinator):
    """Coordinator to fetch pricing data smartly."""

    def __init__(
        self,
        hass: HomeAssistant,
        auth: AsyncConfigEntryAuth,
        config_entry: ConfigEntry,
        tariff_cache: TariffCache | None = None,
        gas_applicable: Callable[[], bool] | None = None,
    ) -> None:
        super().__init__(
            hass,
            _LOGGER,
            name=f"{DOMAIN}_pricing",
            update_interval=timedelta(minutes=30),
            auth=auth,
            config_entry=config_entry,
            tariff_cache=tariff_cache,
        )
        self._gas_applicable = gas_applicable or (lambda: True)

    def _cached_data_for(
        self,
        err: Exception,
        *,
        after_token_refresh: bool,
    ) -> dict[str, Any] | None:
        """Keep showing known prices after any failure."""
        if self.data is None:
            return None
        if after_token_refresh:
            _LOGGER.warning("Update failed after token refresh, using cached data: %s", err)
        else:
            _LOGGER.warning("Update failed, using cached data: %s", err)
        return self.data

    def _days_to_fetch(
        self,
        local_now: datetime,
        gas_applicable: bool,
    ) -> tuple[list[date], list[date]]:
        """Return the electricity and gas days, empty when already complete."""
        electricity_days = _published_days(local_now, _ELECTRICITY_PUBLICATION_HOUR)
        gas_days = (
            _published_days(local_now, _GAS_PUBLICATION_HOUR) if gas_applicable else []
        )
        previous = self.data
        if not previous:
            return electricity_days, gas_days

        def complete(key: str, days: list[date]) -> bool:
            prices = previous.get(key, {})
            return all(
                self.tariff_cache.hourly_prices_are_complete(day, prices) for day in days
            )

        if complete("prices_today", electricity_days) and complete(
            "market_prices_today", electricity_days
        ):
            electricity_days = []
        if complete("gas_prices_today", gas_days):
            gas_days = []
        return electricity_days, gas_days

    async def _async_update_data_internal(self) -> dict[str, Any]:
        await self._async_ensure_account()

        local_now = as_local(dt_util.utcnow())
        today = local_now.date()
        current_days = (today, today + timedelta(days=1))
        gas_applicable = self._gas_applicable()
        electricity_days, gas_days = self._days_to_fetch(local_now, gas_applicable)

        previous = self.data or {}
        price_map = numeric_tariff_map(previous.get("prices_today", {}))
        market_price_map = numeric_tariff_map(
            previous.get("market_prices_today", {})
        )
        gas_price_map = (
            numeric_tariff_map(previous.get("gas_prices_today", {}))
            if gas_applicable
            else {}
        )

        if electricity_days or gas_days:
            fetched = await async_load_hourly_prices(
                self.tariff_cache, self.tariffs, electricity_days, gas_days
            )
            price_map.update(fetched.electricity)
            market_price_map.update(fetched.electricity_market)
            gas_price_map.update(fetched.gas)
            await self.tariff_cache.async_prune()

        # Known prices are filtered on every refresh, also when nothing is
        # fetched, so yesterday's hours disappear right after midnight.
        return {
            "account_number": self._account_number,
            "account_address": self._account_address,
            "prices_today": _only_days(price_map, current_days),
            "market_prices_today": _only_days(market_price_map, current_days),
            "gas_prices_today": _only_days(gas_price_map, current_days),
        }

"""Kraken session, JSON requests and retry policy shared by the coordinators."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

from aiohttp.client_exceptions import ClientError
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import dt as dt_util

from .api import AsyncConfigEntryAuth
from .errors import KrakenTokenExpired
from .kraken_client import KrakenClient
from .tariff_cache import TariffCache
from .tariff_client import TariffClient
from .time_utils import configured_time_zone_name

_LOGGER = logging.getLogger(__name__)


class ANWBBaseCoordinator(DataUpdateCoordinator[dict[str, Any]]):
    """Base coordinator to manage ANWB token and account.

    Subclasses implement one refresh and say when cached data may replace it.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        logger: logging.Logger,
        name: str,
        update_interval: timedelta,
        auth: AsyncConfigEntryAuth,
        config_entry: ConfigEntry,
        tariff_cache: TariffCache | None = None,
    ) -> None:
        """Initialize coordinator."""
        self.config_entry = config_entry
        super().__init__(
            hass,
            logger,
            name=name,
            update_interval=update_interval,
            config_entry=config_entry,
        )
        self.auth = auth
        self.tariff_cache = tariff_cache or TariffCache(
            None,
            configured_time_zone_name(),
        )
        self.tariffs = TariffClient(lambda url: self._async_fetch_data(url, None))
        self.kraken = KrakenClient(auth)
        self._kraken_token: str | None = None
        self._account_number: str | None = None
        self._account_address: str | None = None
        self.last_successful_update: datetime | None = None

    async def _async_update_data(self) -> dict[str, Any]:
        """Refresh, retrying once with a new token when Kraken rejects it."""
        try:
            return await self._async_fetch_fresh()
        except ConfigEntryAuthFailed:
            raise
        except KrakenTokenExpired:
            _LOGGER.debug("Kraken token expired, refreshing and retrying")
            self._kraken_token = None
            try:
                return await self._async_fetch_fresh()
            except ConfigEntryAuthFailed:
                raise
            except Exception as retry_err:
                cached = self._cached_data_for(retry_err, after_token_refresh=True)
                if cached is None:
                    raise
                return cached
        except Exception as err:
            cached = self._cached_data_for(err, after_token_refresh=False)
            if cached is None:
                raise
            return cached

    async def _async_fetch_fresh(self) -> dict[str, Any]:
        data = await self._async_update_data_internal()
        self.last_successful_update = dt_util.utcnow()
        return data

    async def _async_update_data_internal(self) -> dict[str, Any]:
        """Fetch and assemble fresh data."""
        raise NotImplementedError

    def _cached_data_for(
        self,
        err: Exception,
        *,
        after_token_refresh: bool,
    ) -> dict[str, Any] | None:
        """Return data to use instead of failing with ``err``, logging why."""
        raise NotImplementedError

    async def _async_ensure_account(self) -> None:
        """Make sure a Kraken token and the account details are known."""
        if not self._kraken_token:
            self._kraken_token = await self._async_get_kraken_token()

        if not self._account_number:
            info = await self._async_get_account_info(self._kraken_token)
            self._account_number = info["number"]
            self._account_address = info["address"]

    async def _async_get_kraken_token(self) -> str:
        """Get or refresh kraken token."""
        return await self.kraken.async_fetch_token()

    async def _async_get_account_info(self, kraken_token: str) -> dict[str, str]:
        """Get account number and address."""
        return await self.kraken.async_fetch_account_info(kraken_token)

    async def _async_fetch_data(
        self,
        url: str,
        kraken_token: str | None,
    ) -> dict[str, Any]:
        """Fetch JSON data from API."""
        session = self.auth.websession
        headers = {"Authorization": f"Bearer {kraken_token}"} if kraken_token is not None else None
        try:
            async with session.get(url, headers=headers) as resp:
                if resp.status in (401, 403):
                    if kraken_token is not None:
                        raise KrakenTokenExpired(
                            f"Kraken token expired or invalid fetching data from {url}"
                        )
                    raise UpdateFailed(f"Public tariff request was unauthorized for {url}")
                if resp.status == 404:
                    return {}
                resp.raise_for_status()
                return await resp.json()
        except ClientError as err:
            if getattr(err, "status", None) in (401, 403):
                if kraken_token is not None:
                    raise KrakenTokenExpired(
                        f"Kraken token expired or invalid fetching data from {url}"
                    ) from err
                raise UpdateFailed(f"Public tariff request was unauthorized for {url}") from err
            raise UpdateFailed(f"Error fetching data from {url}: {err}") from err

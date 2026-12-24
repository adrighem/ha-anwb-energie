"""Fetch Kraken's daily electricity costs and keep the last complete result."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from typing import Any

from aiohttp.client_exceptions import ClientResponseError
from homeassistant.exceptions import ConfigEntryAuthFailed

from .errors import KrakenTokenExpired
from .kraken_client import KrakenClient
from .kraken_costs import (
    CostsUnavailable,
    KrakenElectricityCosts,
    build_electricity_costs,
)
from .kraken_graphql import (
    DAILY_COSTS_QUERY,
    KRAKEN_MAX_PAGES,
    KRAKEN_PAGE_SIZE,
    LEGACY_DAILY_COSTS_QUERY,
    MARKET_VALUE_LABEL,
    Direction,
    KrakenAuthError,
    KrakenCostError,
    KrakenDailyCost,
    KrakenLabelLog,
    KrakenSchemaError,
    parse_daily_costs_page,
)
from .time_utils import configured_time_zone, configured_time_zone_name

_LOGGER = logging.getLogger(__name__)


class KrakenCostSource:
    """Provider-calculated electricity costs of one account."""

    def __init__(
        self,
        client: KrakenClient,
        token: Callable[[], str | None],
        account_number: Callable[[], str | None],
    ) -> None:
        """Initialize with callables, because both values change on refresh."""
        self._client = client
        self._token = token
        self._account_number = account_number
        # Last complete daily costs: (year start, import days, export days).
        # Closed days do not change, so a transient failure can reuse them.
        self._last_complete: (
            tuple[date, list[KrakenDailyCost], list[KrakenDailyCost]] | None
        ) = None
        # Set once Kraken rejects the labelled query, for this instance's life.
        self.legacy_query = False
        self._label_log = KrakenLabelLog()

    async def async_get_electricity_costs(
        self,
        now: datetime,
        current_month_start: date,
    ) -> KrakenElectricityCosts | CostsUnavailable:
        """Return Kraken daily costs for this year, or why they are unavailable."""
        year_start = current_month_start.replace(month=1)
        end_exclusive = now.date() + timedelta(days=1)
        results = await asyncio.gather(
            self.async_fetch_daily_costs("CONSUMPTION", year_start, end_exclusive),
            self.async_fetch_daily_costs("GENERATION", year_start, end_exclusive),
            return_exceptions=True,
        )
        auth_failure = next(
            (
                result
                for result in results
                if isinstance(result, (KrakenTokenExpired, ConfigEntryAuthFailed))
            ),
            None,
        )
        if auth_failure is not None:
            raise auth_failure

        failure = next(
            (result for result in results if isinstance(result, BaseException)),
            None,
        )
        if failure is None:
            self._last_complete = (year_start, results[0], results[1])
        elif self._last_complete is not None and self._last_complete[0] == year_start:
            _LOGGER.debug(
                "Kraken cost statistics unavailable, reusing the last result: %s",
                failure,
            )
        else:
            _LOGGER.debug(
                "Kraken cost statistics unavailable, using calculated costs: %s",
                failure,
            )
            return CostsUnavailable("fetch_failed")

        _, import_days, export_days = self._last_complete
        costs = build_electricity_costs(
            import_days,
            export_days,
            year_start=year_start,
            current_month_start=current_month_start,
        )
        if costs is None:
            return CostsUnavailable("closed_days_incomplete")
        return costs

    async def async_fetch_daily_costs(
        self,
        direction: Direction,
        start: date,
        end_exclusive: date,
    ) -> list[KrakenDailyCost]:
        """Fetch daily costs, falling back to the query without labels."""
        if not self.legacy_query:
            try:
                days = await self._async_fetch_pages(
                    direction, start, end_exclusive, labelled=True
                )
            except (ClientResponseError, KrakenSchemaError) as err:
                if isinstance(err, ClientResponseError) and err.status != 400:
                    raise
                if not self.legacy_query:  # The other direction may race.
                    self.legacy_query = True
                    _LOGGER.warning(
                        "Kraken rejected the cost label query (%s); export market "
                        "value is unknown until the integration reloads",
                        err,
                    )
            else:
                if direction == "GENERATION" and any(day.market_value is None for day in days):
                    self._label_log.once(
                        logging.WARNING,
                        "Kraken generation days lack a %s line; export market value is unknown",
                        MARKET_VALUE_LABEL,
                    )
                return days
        return await self._async_fetch_pages(direction, start, end_exclusive, labelled=False)

    async def _async_fetch_pages(
        self,
        direction: Direction,
        start: date,
        end_exclusive: date,
        *,
        labelled: bool,
    ) -> list[KrakenDailyCost]:
        """Fetch every page of daily costs between two local midnights."""
        time_zone = configured_time_zone()
        variables: dict[str, Any] = {
            "accountNumber": self._account_number(),
            "startAt": datetime.combine(start, time.min, tzinfo=time_zone).isoformat(),
            "endAt": datetime.combine(end_exclusive, time.min, tzinfo=time_zone).isoformat(),
            "timezone": configured_time_zone_name(),
            "direction": direction,
            "first": KRAKEN_PAGE_SIZE,
            "after": None,
        }
        token = self._token()
        query = DAILY_COSTS_QUERY if labelled else LEGACY_DAILY_COSTS_QUERY
        days: list[KrakenDailyCost] = []
        for _ in range(KRAKEN_MAX_PAGES):
            payload = await self._client.async_post_daily_costs(token, query, variables)
            try:
                page, cursor = parse_daily_costs_page(
                    payload,
                    time_zone,
                    labelled=labelled,
                    label_log=self._label_log if labelled else None,
                )
            except KrakenAuthError as err:
                raise KrakenTokenExpired(str(err)) from err
            days.extend(page)
            if cursor is None:
                return days
            variables["after"] = cursor
        raise KrakenCostError("Kraken returned more daily pages than expected")

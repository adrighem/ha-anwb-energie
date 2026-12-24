"""Meter readings of a consumption refresh and the year totals they back."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from homeassistant.helpers.update_coordinator import UpdateFailed

from .account_cache import AccountCacheClient, CacheKind, Row, total_usage
from .errors import KrakenTokenExpired
from .refresh_period import RefreshPeriod
from .time_utils import prior_year_tail_boundaries, split_rows_at

_LOGGER = logging.getLogger(__name__)

_ELECTRICITY_KINDS: tuple[CacheKind, CacheKind] = ("electricity", "production")


@dataclass(frozen=True)
class CacheRows:
    """Rows of one account-cache request; ``fetched`` is False when it failed."""

    rows: list[Row]
    fetched: bool


# A request that is not needed counts as fetched without rows.
_NOT_NEEDED = CacheRows([], fetched=True)


@dataclass(frozen=True)
class MeterReadings:
    """Readings of one meter.

    ``tail`` holds hourly rows from before the current month. They only feed
    the statistics import; sensors never see them.
    """

    tail: list[Row]
    month: CacheRows
    year: CacheRows
    daily: CacheRows

    @property
    def hourly(self) -> list[Row]:
        """Return all hourly rows, oldest period first."""
        return self.tail + self.month.rows

    def with_earlier_tail(self, rows: list[Row]) -> MeterReadings:
        """Return the readings with ``rows`` in front of the tail."""
        return replace(self, tail=rows + self.tail)


def _rows_or_warn(result: Any, message: str, *args: object) -> CacheRows:
    """Return the rows of a gathered request, logging a failure as a warning.

    A rejected token always propagates, so that it is refreshed.
    """
    if isinstance(result, Exception):
        if isinstance(result, KrakenTokenExpired):
            raise result
        _LOGGER.warning(message, *args, result)
        return CacheRows([], fetched=False)
    return CacheRows(result.get("data", []) or [], fetched=True)


def _split_at_month(rows: CacheRows, month_start: datetime) -> tuple[list[Row], CacheRows]:
    tail, month = split_rows_at(rows.rows, month_start)
    return tail, CacheRows(month, rows.fetched)


async def async_fetch_electricity(
    client: AccountCacheClient,
    period: RefreshPeriod,
) -> tuple[MeterReadings, MeterReadings]:
    """Return the import and export readings.

    The current month is required. Year-to-date data is optional.
    """
    bounds = {"end": period.end, "contract_start": period.contract_start}
    requests = [
        client.async_fetch(kind, "HOUR", start=period.hourly_start, **bounds)
        for kind in _ELECTRICITY_KINDS
    ]
    requests += [
        client.async_fetch(kind, "MONTH", start=period.contract_start, **bounds)
        for kind in _ELECTRICITY_KINDS
    ]
    needs_daily = period.now.month > 1
    if needs_daily:
        requests += [
            client.async_fetch(kind, "DAY", start=period.contract_start, **bounds)
            for kind in _ELECTRICITY_KINDS
        ]
    results = await asyncio.gather(*requests, return_exceptions=True)

    hourly_results, optional_results = results[:2], results[2:]
    for result in hourly_results:
        if isinstance(result, KrakenTokenExpired):
            raise result
        if isinstance(result, Exception):
            _LOGGER.error("Failed to fetch current-month electricity data: %s", result)
            raise UpdateFailed(f"Electricity fetch failed: {result}") from result

    labels = ("import year", "export year", "import daily", "export daily")
    optional = [
        _rows_or_warn(result, "Failed to fetch year-to-date electricity %s data: %s", label)
        for result, label in zip(optional_results, labels[: len(optional_results)], strict=True)
    ]
    years = optional[:2]
    dailies = optional[2:] if needs_daily else [_NOT_NEEDED, _NOT_NEEDED]

    readings = []
    for result, year, daily in zip(hourly_results, years, dailies, strict=True):
        hourly = CacheRows(result.get("data", []) or [], fetched=True)
        tail, month = _split_at_month(hourly, period.month_start)
        readings.append(MeterReadings(tail, month, year, daily))
    return readings[0], readings[1]


def _has_gas(
    month: CacheRows,
    year: CacheRows,
    previous: Mapping[str, Any],
    period: RefreshPeriod,
) -> bool:
    """Return whether the account has gas, remembering an earlier detection.

    Only two successful empty responses in a new year remove it again.
    """
    if month.rows or year.rows:
        return True
    if previous.get("has_gas") is not True:
        return False
    definitively_empty = month.fetched and year.fetched
    return (
        not definitively_empty
        or period.same_year(previous)
        or "yearly_period_start" not in previous
    )


async def async_fetch_gas(
    client: AccountCacheClient,
    period: RefreshPeriod,
    previous: Mapping[str, Any],
) -> tuple[MeterReadings, bool]:
    """Return the gas readings and whether the account has gas."""
    bounds = {"end": period.end, "contract_start": period.contract_start}
    results = await asyncio.gather(
        client.async_fetch("gas", "HOUR", start=period.hourly_start, **bounds),
        client.async_fetch("gas", "MONTH", start=period.contract_start, **bounds),
        return_exceptions=True,
    )
    hourly, year = [
        _rows_or_warn(result, "Failed to fetch gas data, continuing without that response: %s")
        for result in results
    ]
    tail, month = _split_at_month(hourly, period.month_start)
    has_gas = _has_gas(month, year, previous, period)

    daily = _NOT_NEEDED
    if period.now.month > 1 and has_gas:
        try:
            response = await client.async_fetch(
                "gas", "DAY", start=period.contract_start, **bounds
            )
        except KrakenTokenExpired:
            raise
        except Exception as err:
            _LOGGER.warning(
                "Failed to fetch gas daily data, continuing without that response: %s",
                err,
            )
            daily = CacheRows([], fetched=False)
        else:
            daily = CacheRows(response.get("data", []) or [], fetched=True)

    return MeterReadings(tail, month, year, daily), has_gas


async def async_fetch_prior_year_tail(
    client: AccountCacheClient,
    now: datetime,
    has_gas: bool,
    month_start: datetime,
) -> dict[str, list[Row]]:
    """Fetch the last days of December for statistics, early in January.

    A query that starts before 1 January is unverified against the ANWB
    API, so it is kept apart from the queries the sensors rely on. A
    failure or an empty answer only leaves those days out of the statistics.
    """
    tail: dict[str, list[Row]] = {"electricity": [], "production": [], "gas": []}
    boundaries = prior_year_tail_boundaries(now)
    if boundaries is None:
        return tail
    start, end, contract_start = boundaries
    kinds: Sequence[CacheKind] = (*_ELECTRICITY_KINDS, *(("gas",) if has_gas else ()))
    results = await asyncio.gather(
        *(
            client.async_fetch(
                kind, "HOUR", start=start, end=end, contract_start=contract_start
            )
            for kind in kinds
        ),
        return_exceptions=True,
    )
    for kind, result in zip(kinds, results, strict=True):
        if isinstance(result, Exception):
            # Also for a rejected token: the regular queries already
            # proved the token, and this request must never fail the update.
            _LOGGER.warning("Failed to fetch December %s statistics rows: %s", kind, result)
            continue
        tail[kind] = split_rows_at(result.get("data", []) or [], month_start)[0]
    return tail


def reusable_year_total(
    previous: Mapping[str, Any],
    key: str,
    year: CacheRows,
    *,
    same_year: bool,
) -> float | None:
    """Return this year's earlier total if the response should not replace it.

    A failed request never replaces it, and neither does an empty answer for a
    total that was not zero.
    """
    cached = previous.get(key)
    if not same_year or cached is None:
        return None
    if year.fetched and (year.rows or cached == 0):
        return None
    return cached


def year_to_date_usage(
    month_usage: float | None,
    year: CacheRows,
    cached: float | None,
    *,
    january: bool,
) -> float | None:
    """Return the year's usage; in January that is the month's usage."""
    if january:
        return month_usage
    if cached is not None:
        return cached
    return total_usage(year.rows) if year.fetched else None

"""Requests to ANWB's account cache and reading of its rows."""

from __future__ import annotations

import math
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import Any, Literal

from .const import ENERGY_SERVICES_URL

CacheKind = Literal["electricity", "production", "gas"]
Interval = Literal["HOUR", "DAY", "MONTH"]
Row = dict[str, Any]
JsonFetcher = Callable[[str], Awaitable[dict[str, Any]]]


class AccountCacheClient:
    """Fetch usage of one account through an authenticated JSON GET callback."""

    def __init__(
        self,
        fetch_json: JsonFetcher,
        account_number: Callable[[], str | None],
    ) -> None:
        """Initialize with callables, so the current session is always used."""
        self._fetch_json = fetch_json
        self._account_number = account_number

    async def async_fetch(
        self,
        kind: CacheKind,
        interval: Interval,
        *,
        start: str,
        end: str,
        contract_start: str,
    ) -> dict[str, Any]:
        """Return the rows of one meter between two UTC boundaries."""
        return await self._fetch_json(
            f"{ENERGY_SERVICES_URL}/v1/accounts/{self._account_number()}/{kind}/cache"
            f"?startDate={start}&endDate={end}"
            f"&contractStartDate={contract_start}&interval={interval}"
        )


def total_usage(rows: Iterable[Mapping[str, Any]]) -> float:
    """Sum the usage of account-cache rows."""
    return sum(row.get("usage", 0.0) for row in rows)


def sum_account_cache_fixed_costs(rows: Iterable[Mapping[str, Any]]) -> float | None:
    """Sum ``vasteKosten.total`` over account-cache HOUR rows.

    Return None when any row has ``hasGap: true`` or lacks a numeric total, or
    when there are no rows, so the caller treats the whole period as unknown.
    ``hasGap`` marks a request that was not aligned to local midnight; the guard
    keeps the zero costs of such a response from being counted.
    """
    total = 0.0
    seen = False
    for row in rows:
        if row.get("hasGap") is True:
            return None
        fixed = row.get("vasteKosten")
        value = fixed.get("total") if isinstance(fixed, Mapping) else None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        if not math.isfinite(value):
            return None
        total += value
        seen = True
    return total if seen else None

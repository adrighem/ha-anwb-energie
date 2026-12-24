"""Optional account details: last meter reading and annual balance projection.

Behaviour observed on 2026-12-24 (see ``docs/api-observations.md``). All
requests are ``GET`` requests with the Kraken token. Responses are untrusted:
every field is parsed on its own and becomes ``None`` when missing, null or
malformed.

``predicted_annual_settlement`` is ``annualBill.prediction`` exactly as ANWB
returns it. Its sign is unverified: on the one checked account a positive value
matched a refund to the customer.
"""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, fields, replace
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlencode

from homeassistant.helpers.update_coordinator import UpdateFailed

from .const import ENERGY_SERVICES_URL
from .errors import KrakenTokenExpired
from .time_utils import format_account_cache_datetime

_LOGGER = logging.getLogger(__name__)

_REQUEST_TIMEOUT_SECONDS = 30

JsonFetcher = Callable[[str], Awaitable[Any]]


@dataclass(frozen=True, slots=True)
class AccountOverview:
    """Optional account details, each ``None`` when ANWB does not report it."""

    last_meter_reading_received: datetime | None = None
    predicted_annual_settlement: float | None = None
    settlement_date: datetime | None = None
    settlement_status: str | None = None
    remaining_billing_months: int | None = None
    monthly_instalment: float | None = None
    proposed_monthly_instalment: float | None = None

    @classmethod
    def from_data(cls, data: Mapping[str, Any]) -> AccountOverview:
        """Return the values an earlier refresh stored in coordinator data."""
        return cls(**{item.name: data.get(item.name) for item in fields(cls)})


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _amount(value: Any) -> float | None:
    """Parse a finite number or decimal string."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        number = float(value)
    except ValueError, OverflowError:
        return None
    return number if math.isfinite(number) else None


def _count(value: Any) -> int | None:
    """Parse a whole number that is not negative."""
    number = _amount(value)
    if number is None or number < 0 or not number.is_integer():
        return None
    return int(number)


def _timestamp(value: Any) -> datetime | None:
    """Parse an ISO timestamp with a UTC offset and return it in UTC."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    try:
        return parsed.astimezone(timezone.utc)
    except OverflowError, ValueError:
        # Placeholder dates at the edge of the calendar have no UTC instant.
        return None


def parse_last_meter_reading(payload: Any) -> datetime | None:
    """Parse when ANWB last received a meter reading (``state-of-account``)."""
    return _timestamp(_mapping(payload).get("lastReadingReceivedAt"))


def parse_settlement(payload: Any) -> AccountOverview:
    """Parse the settlement fields of a ``tussenstand`` response.

    With status ``PENDING`` the instalment and annual bill are null.
    """
    projection = _mapping(_mapping(payload).get("tussenstand"))
    instalment = _mapping(projection.get("maandbedrag"))
    annual_bill = _mapping(projection.get("annualBill"))
    status = projection.get("status")
    return AccountOverview(
        predicted_annual_settlement=_amount(annual_bill.get("prediction")),
        settlement_date=_timestamp(annual_bill.get("date")),
        settlement_status=status if isinstance(status, str) and status else None,
        remaining_billing_months=_count(annual_bill.get("remainingBillingMonths")),
        monthly_instalment=_amount(instalment.get("current")),
        proposed_monthly_instalment=_amount(instalment.get("proposed")),
    )


def projection_query(account: Any) -> str | None:
    """Return the ``tussenstand`` query for account data, or ``None``.

    Both the instalment (``maandbedrag``) and the contract start
    (``validFrom``) are required. ``settlementYear`` is left out so that ANWB
    follows the current year.
    """
    data = _mapping(account)
    instalment = _amount(data.get("maandbedrag"))
    contract_start = _timestamp(data.get("validFrom"))
    if instalment is None or contract_start is None:
        return None
    return urlencode(
        {
            "maandbedrag": int(instalment) if instalment.is_integer() else instalment,
            "contractStartDate": format_account_cache_datetime(contract_start),
        },
        safe=":",
    )


def _warn_once(request: str, reason: str, warned: dict[str, set[str]]) -> None:
    """Log a failure once, until the request succeeds again."""
    reasons = warned.setdefault(request, set())
    if reason not in reasons:
        reasons.add(reason)
        _LOGGER.warning(
            "Optional account details unavailable (%s: %s); "
            "keeping earlier values that are still current",
            request,
            reason,
        )


async def _async_get(
    fetch_json: JsonFetcher,
    request: str,
    url: str,
    required_key: str,
    warned: dict[str, set[str]],
) -> Mapping[str, Any] | None:
    """Return a response that holds ``required_key``, or ``None`` on failure.

    A refused token is a failure like any other: these requests run after the
    usage requests have proven the token, so refreshing it could only turn a
    refused optional endpoint into a failed update.
    """
    try:
        async with asyncio.timeout(_REQUEST_TIMEOUT_SECONDS):
            payload = await fetch_json(url)
    except KrakenTokenExpired:
        reason = "access refused"
    except (UpdateFailed, TimeoutError, ValueError) as err:
        # The error text holds the URL with the account number: omit it.
        status = getattr(err.__cause__, "status", None)
        reason = f"HTTP {status}" if status else type(err).__name__
    else:
        if isinstance(payload, Mapping) and required_key in payload:
            warned.pop(request, None)
            return payload
        reason = "unexpected response"
    _warn_once(request, reason, warned)
    return None


def _retained_settlement(previous: AccountOverview, now: datetime) -> AccountOverview:
    """Return the earlier settlement values while they describe an open year.

    ``settlement_date`` is where the settlement period of all ``tussenstand``
    fields ends. Once it is not after ``now`` they describe a closed year, and
    without it (status ``PENDING``) the year is unknown: both drop them all.
    """
    if previous.settlement_date is not None and previous.settlement_date > now:
        return previous
    return AccountOverview()


async def async_fetch_account_overview(
    fetch_json: JsonFetcher,
    account_number: str,
    *,
    previous: AccountOverview,
    warned: dict[str, set[str]],
    now: datetime,
) -> AccountOverview:
    """Fetch the optional account details.

    ``fetch_json`` is an authenticated JSON GET. Its request errors never
    propagate; other exceptions do. A failed part keeps the values from
    ``previous``, except settlement values of a year that has ended at
    ``now``. ``warned`` remembers the logged failures between calls.
    """
    account_url = f"{ENERGY_SERVICES_URL}/v0/accounts/{account_number}"
    reading, account = await asyncio.gather(
        _async_get(
            fetch_json,
            "state-of-account",
            f"{account_url}/state-of-account",
            "lastReadingReceivedAt",
            warned,
        ),
        _async_get(fetch_json, "account", account_url, "maandbedrag", warned),
    )

    projection = None
    if account is not None:
        if (query := projection_query(account)) is None:
            _warn_once("tussenstand", "no instalment or contract start", warned)
        else:
            projection = await _async_get(
                fetch_json,
                "tussenstand",
                f"{ENERGY_SERVICES_URL}/v3/accounts/{account_number}/tussenstand?{query}",
                "tussenstand",
                warned,
            )

    overview = (
        _retained_settlement(previous, now)
        if projection is None
        else parse_settlement(projection)
    )
    return replace(
        overview,
        last_meter_reading_received=previous.last_meter_reading_received
        if reading is None
        else parse_last_meter_reading(reading),
    )

"""Kraken's GraphQL cost statistics: the query, its errors and its parsing.

The ANWB account-cache cost fields are populated when the request starts and
ends on a Europe/Amsterdam local midnight (a moment in the future also works as
the end). Other boundaries give ``hasGap: true`` rows with zero costs and the
same usage, so ``hasGap`` says nothing about missing meter data. Kraken's
``measurements`` query returns the amounts the ANWB app shows when it is asked
for ``DAY_INTERVAL`` readings. Each day carries one statistic per cost line in
euro cents including VAT:

- ``CONSUMPTION_COST`` lines hold variable costs. For ``GENERATION`` they are
  negative. Each line carries a ``label``:
  ``GENERATION_SUPPLIER_DYNAMIC_COST`` is the market value of the exported
  kWh, while ``GENERATION_ENERGY_TAX_STEP_1`` and
  ``GENERATION_SUPPLIER_PURCHASING_COST`` are the net-metering refund.
  On the one account probed (2026-10) the refund lines carried kWh equal to
  that month's import, not ``min(import, export)``; an earlier claim that
  Kraken limits the refund to the netted kWh per month was wrong. A month's
  credit can therefore be far larger per exported kWh than any price.
- ``STANDING_CHARGE_COST`` lines hold the daily fixed delivery charge, grid fee
  and energy-tax reduction. They are attached to ``CONSUMPTION`` days.

``HOUR_INTERVAL`` readings carry no statistics, and ``MONTH_INTERVAL`` readings
lose all statistics when the requested range includes the current month, so
only daily readings are used. Requesting a statistic ``unit`` is rejected with
HTTP 400, so only ``label`` is selected. ``LEGACY_DAILY_COSTS_QUERY`` omits
``label`` for a schema that rejects it; the market split is then unknown.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, tzinfo
from typing import Any, Literal

Direction = Literal["CONSUMPTION", "GENERATION"]

KRAKEN_PAGE_SIZE = 100
KRAKEN_MAX_PAGES = 6

DAILY_COSTS_QUERY = """
query AnwbDailyCosts(
  $accountNumber: String!
  $startAt: DateTime!
  $endAt: DateTime!
  $timezone: String!
  $direction: ReadingDirectionType!
  $first: Int!
  $after: String
) {
  account(accountNumber: $accountNumber) {
    properties {
      measurements(
        first: $first
        after: $after
        startAt: $startAt
        endAt: $endAt
        timezone: $timezone
        utilityFilters: [
          {
            electricityFilters: {
              readingFrequencyType: DAY_INTERVAL
              readingDirection: $direction
            }
          }
        ]
      ) {
        pageInfo {
          hasNextPage
          endCursor
        }
        edges {
          node {
            value
            ... on IntervalMeasurementType {
              startAt
            }
            metaData {
              statistics {
                type
                label
                costInclTax {
                  estimatedAmount
                }
              }
            }
          }
        }
      }
    }
  }
}
"""

LEGACY_DAILY_COSTS_QUERY = DAILY_COSTS_QUERY.replace("\n                label", "")

VARIABLE_COST_TYPE = "CONSUMPTION_COST"
STANDING_CHARGE_TYPE = "STANDING_CHARGE_COST"

MARKET_VALUE_LABEL = "GENERATION_SUPPLIER_DYNAMIC_COST"
NET_METERING_REFUND_LABELS = frozenset(
    {"GENERATION_ENERGY_TAX_STEP_1", "GENERATION_SUPPLIER_PURCHASING_COST"}
)
# Consumption labels seen on CONSUMPTION_COST lines; they are not logged.
KNOWN_CONSUMPTION_LABELS = frozenset(
    {
        "SUPPLIER_DYNAMIC_COST",
        "SUPPLIER_PURCHASING_COST",
        "ENERGY_TAX_STEP_1",
        "GRID_FEE",
        "SUPPLIER_FIXED_COST",
        "ENERGY_TAX_REDUCTION",
    }
)

# GraphQL error codes that mean the query does not match the schema.
_VALIDATION_ERROR_TYPES = frozenset({"VALIDATION", "GRAPHQL_VALIDATION_FAILED"})

_LOGGER = logging.getLogger(__name__)


class KrakenCostError(Exception):
    """Raised when Kraken cost statistics are missing or malformed."""


class KrakenAuthError(KrakenCostError):
    """Raised when Kraken rejects the request as unauthorized or invalid token."""


class KrakenSchemaError(KrakenCostError):
    """Raised when Kraken rejects the query as invalid for its schema."""


def _is_validation_error(payload: Mapping[str, Any]) -> bool:
    """Return whether any GraphQL error reports a schema validation failure."""
    for error in payload.get("errors") or []:
        extensions = error.get("extensions") if isinstance(error, Mapping) else None
        if isinstance(extensions, Mapping) and (
            extensions.get("errorType") in _VALIDATION_ERROR_TYPES
            or extensions.get("code") in _VALIDATION_ERROR_TYPES
        ):
            return True
    return False


def is_auth_error_payload(payload: Mapping[str, Any]) -> bool:
    """Return whether GraphQL payload contains authentication errors."""
    for error in payload.get("errors") or []:
        if not isinstance(error, Mapping):
            continue
        message = str(error.get("message") or "").upper()
        if "AUTH" in message or "UNAUTHORIZED" in message:
            return True
        extensions = error.get("extensions")
        if isinstance(extensions, Mapping):
            error_type = str(extensions.get("errorType") or "").upper()
            error_code = str(extensions.get("errorCode") or "").upper()
            code = str(extensions.get("code") or "").upper()
            if any(
                "AUTH" in val or "UNAUTHORIZED" in val or "KT-CT" in val
                for val in (error_type, error_code, code)
            ):
                return True
    return False


def _graphql_error_message(payload: Mapping[str, Any]) -> str | None:
    errors = payload.get("errors")
    if not errors:
        return None
    messages = [
        str(error.get("message"))
        for error in errors
        if isinstance(error, Mapping) and error.get("message")
    ]
    return "; ".join(messages) or "unknown error"


def raise_for_cost_errors(payload: Mapping[str, Any]) -> None:
    """Raise the matching error when a cost query response reports errors."""
    if message := _graphql_error_message(payload):
        if is_auth_error_payload(payload):
            raise KrakenAuthError(f"Kraken GraphQL authentication error: {message}")
        if _is_validation_error(payload):
            raise KrakenSchemaError(f"Kraken GraphQL validation error: {message}")
        raise KrakenCostError(f"Kraken GraphQL error: {message}")


class KrakenLabelLog:
    """Log each cost label message once per instance, by label name only."""

    def __init__(self) -> None:
        self._seen: set[tuple[int, str]] = set()

    def once(self, level: int, message: str, label: str) -> None:
        """Log ``message`` with ``label`` unless it was logged at this level."""
        if (level, label) not in self._seen:
            self._seen.add((level, label))
            _LOGGER.log(level, message, label)


@dataclass(frozen=True)
class KrakenDailyCost:
    """Provider-calculated costs for one local day, in euro including VAT.

    ``market_value`` and ``net_metering_refund`` split ``variable_cost`` by
    label, with Kraken's sign. ``market_value`` is ``None`` when a day with
    variable costs or usage has no market line (always on ``CONSUMPTION``
    days); both are ``None`` when the labels were not requested.
    """

    day: date
    usage: float
    variable_cost: float
    standing_charge: float
    has_statistics: bool
    market_value: float | None = 0.0
    net_metering_refund: float | None = 0.0


def _finite(value: Any) -> float | None:
    """Return a finite float, accepting Kraken's decimal strings."""
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def add_known(first: float | None, second: float | None) -> float | None:
    """Add two amounts; an unknown amount makes the sum unknown."""
    if first is None or second is None:
        return None
    return first + second


@dataclass(frozen=True)
class _DayTotals:
    """Summed cost lines of one or more measurements, in euro."""

    usage: float = 0.0
    variable_cost: float = 0.0
    standing_charge: float = 0.0
    market_value: float | None = 0.0
    net_metering_refund: float | None = 0.0
    has_statistics: bool = True

    def __add__(self, other: _DayTotals) -> _DayTotals:
        return _DayTotals(
            usage=self.usage + other.usage,
            variable_cost=self.variable_cost + other.variable_cost,
            standing_charge=self.standing_charge + other.standing_charge,
            market_value=add_known(self.market_value, other.market_value),
            net_metering_refund=add_known(
                self.net_metering_refund, other.net_metering_refund
            ),
            has_statistics=self.has_statistics and other.has_statistics,
        )


def _measurement_totals(
    usage: float,
    statistics: Sequence[Any],
    *,
    labelled: bool,
    label_log: KrakenLabelLog | None,
) -> _DayTotals:
    """Sum one measurement's statistics in euro, split by label.

    A missing or unknown label counts as other. Without a market line the
    market value of a measurement with variable costs or usage is unknown.
    """
    variable = standing = market = refund = 0.0
    has_market_line = False
    for statistic in statistics:
        if not isinstance(statistic, Mapping):
            raise KrakenCostError("Kraken returned a malformed statistic")
        amount = _finite((statistic.get("costInclTax") or {}).get("estimatedAmount"))
        if amount is None:
            raise KrakenCostError("Kraken returned a statistic without amount")
        euro = amount / 100.0
        if statistic.get("type") == STANDING_CHARGE_TYPE:
            standing += euro
            continue
        if statistic.get("type") != VARIABLE_COST_TYPE:
            continue
        variable += euro
        if not labelled:
            continue
        label = statistic.get("label")
        if label is not None and not isinstance(label, str):
            raise KrakenCostError("Kraken returned a non-text statistic label")
        if label == MARKET_VALUE_LABEL:
            has_market_line = True
            market += euro
        elif label in NET_METERING_REFUND_LABELS:
            refund += euro
        elif label not in KNOWN_CONSUMPTION_LABELS and label_log is not None:
            label_log.once(
                logging.DEBUG,
                "Kraken variable cost line with unexpected label %s",
                label or "<missing>",
            )
    split_unknown = variable != 0.0 or usage > 0
    return _DayTotals(
        usage=usage,
        variable_cost=variable,
        standing_charge=standing,
        market_value=None if split_unknown and not has_market_line else market,
        net_metering_refund=None if split_unknown and not labelled else refund,
        has_statistics=bool(statistics),
    )


def parse_daily_costs_page(
    payload: Any,
    time_zone: tzinfo,
    *,
    labelled: bool = True,
    label_log: KrakenLabelLog | None = None,
) -> tuple[list[KrakenDailyCost], str | None]:
    """Parse one ``measurements`` page.

    Returns the parsed days and the cursor for the next page, or ``None`` when
    this was the last page. Days from multiple properties are summed per date.
    ``labelled`` is ``False`` for ``LEGACY_DAILY_COSTS_QUERY`` responses.
    Raises ``KrakenSchemaError`` when Kraken rejects the query itself.
    """
    if not isinstance(payload, Mapping):
        raise KrakenCostError("Kraken returned a non-object response")

    raise_for_cost_errors(payload)

    account = (payload.get("data") or {}).get("account")
    if not isinstance(account, Mapping):
        raise KrakenCostError("Kraken returned no account")

    properties = account.get("properties")
    if not isinstance(properties, list) or not properties:
        raise KrakenCostError("Kraken returned no properties")

    per_day: dict[date, _DayTotals] = {}
    next_cursor: str | None = None
    for prop in properties:
        measurements = prop.get("measurements") if isinstance(prop, Mapping) else None
        if not isinstance(measurements, Mapping):
            raise KrakenCostError("Kraken returned no measurements")

        page_info = measurements.get("pageInfo") or {}
        if page_info.get("hasNextPage"):
            cursor = page_info.get("endCursor")
            if not cursor:
                raise KrakenCostError("Kraken reported a next page without cursor")
            if len(properties) > 1:
                raise KrakenCostError(
                    "Paginated measurements for multiple properties are unsupported"
                )
            next_cursor = str(cursor)

        for edge in measurements.get("edges") or []:
            node = edge.get("node") if isinstance(edge, Mapping) else None
            if not isinstance(node, Mapping):
                raise KrakenCostError("Kraken returned a malformed measurement")

            usage = _finite(node.get("value"))
            start_at = node.get("startAt")
            if usage is None or not isinstance(start_at, str):
                raise KrakenCostError("Kraken returned a measurement without value")
            try:
                local_day = datetime.fromisoformat(start_at).astimezone(time_zone).date()
            except ValueError as err:
                raise KrakenCostError(f"Invalid measurement start {start_at}") from err

            statistics = (node.get("metaData") or {}).get("statistics") or []
            per_day[local_day] = per_day.get(local_day, _DayTotals()) + (
                _measurement_totals(
                    usage, statistics, labelled=labelled, label_log=label_log
                )
            )

    days = [
        KrakenDailyCost(
            day=local_day,
            usage=totals.usage,
            variable_cost=totals.variable_cost,
            standing_charge=totals.standing_charge,
            has_statistics=totals.has_statistics,
            market_value=totals.market_value,
            net_metering_refund=totals.net_metering_refund,
        )
        for local_day, totals in sorted(per_day.items())
    ]
    return days, next_cursor

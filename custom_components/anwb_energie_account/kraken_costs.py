"""Month and year totals of Kraken's daily provider costs."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, timedelta

from .kraken_graphql import KrakenDailyCost, add_known


@dataclass(frozen=True)
class KrakenPeriodCosts:
    """Summed provider costs for a range of local days."""

    usage: float
    variable_cost: float
    standing_charge: float
    days: int
    market_value: float | None = 0.0
    net_metering_refund: float | None = 0.0

    @property
    def other_variable_cost(self) -> float | None:
        """Return variable costs whose label is neither market nor refund."""
        if self.market_value is None or self.net_metering_refund is None:
            return None
        return self.variable_cost - self.market_value - self.net_metering_refund


@dataclass(frozen=True)
class CostsUnavailable:
    """Why provider costs cannot be used; ``reason`` is shown as a status."""

    reason: str


@dataclass(frozen=True)
class KrakenElectricityCosts:
    """Provider costs for the current month and year, through ``covered_through``.

    ``covered_through`` is ``None`` when no day of the year is available yet,
    which can only happen on the first day of January.
    """

    covered_through: date | None
    month_import: KrakenPeriodCosts
    month_export: KrakenPeriodCosts
    year_import: KrakenPeriodCosts
    year_export: KrakenPeriodCosts
    closed_month_import_usage: dict[date, float]
    closed_month_export_usage: dict[date, float]


def covered_through(days: Iterable[KrakenDailyCost], start: date) -> date | None:
    """Return the last day of the gap-free run of priced days from ``start``.

    A day with usage needs statistics to count as priced. Days without usage
    are accepted without statistics: they carry no variable cost.
    """
    by_day = {day.day: day for day in days}
    current = start
    last: date | None = None
    while (day := by_day.get(current)) is not None:
        if day.usage != 0 and not day.has_statistics:
            break
        last = current
        current += timedelta(days=1)
    return last


def summarize(
    days: Iterable[KrakenDailyCost],
    start: date,
    end_inclusive: date | None,
) -> KrakenPeriodCosts:
    """Sum the provider costs of ``start`` through ``end_inclusive``."""
    selected = [
        day
        for day in days
        if end_inclusive is not None and start <= day.day <= end_inclusive
    ]
    return KrakenPeriodCosts(
        usage=sum(day.usage for day in selected),
        variable_cost=sum(day.variable_cost for day in selected),
        standing_charge=sum(day.standing_charge for day in selected),
        days=len(selected),
        market_value=_sum_known(day.market_value for day in selected),
        net_metering_refund=_sum_known(day.net_metering_refund for day in selected),
    )


def _sum_known(amounts: Iterable[float | None]) -> float | None:
    total: float | None = 0.0
    for amount in amounts:
        total = add_known(total, amount)
    return total


def _first_day(days: Sequence[KrakenDailyCost], year_start: date) -> date:
    in_year = [day.day for day in days if day.day >= year_start]
    return min(in_year) if in_year else year_start


def _usage_per_month(
    days: Iterable[KrakenDailyCost],
    end_exclusive: date,
) -> dict[date, float]:
    totals: dict[date, float] = {}
    for day in days:
        if day.day < end_exclusive:
            month = day.day.replace(day=1)
            totals[month] = totals.get(month, 0.0) + day.usage
    return totals


def build_electricity_costs(
    import_days: Sequence[KrakenDailyCost],
    export_days: Sequence[KrakenDailyCost],
    *,
    year_start: date,
    current_month_start: date,
) -> KrakenElectricityCosts | None:
    """Combine daily provider costs into month and year totals.

    Returns ``None`` when the statistics do not cover every closed day of the
    year: closed months cannot be completed from the hourly fallback, so a
    partial result would silently drop costs.
    """
    # A contract that starts during the year has no earlier days. Start at the
    # first returned day; the caller compares each closed month with the
    # account-cache usage, which exposes days that are missing at the start.
    import_through = covered_through(import_days, _first_day(import_days, year_start))
    # Accounts without solar panels may return no GENERATION days at all. The
    # caller's usage comparison rejects this when the account cache has export.
    export_through = (
        covered_through(export_days, _first_day(export_days, year_start))
        if export_days
        else import_through
    )
    through = (
        min(import_through, export_through)
        if import_through is not None and export_through is not None
        else None
    )

    last_closed_day = current_month_start - timedelta(days=1)
    if last_closed_day >= year_start and (
        through is None or through < last_closed_day
    ):
        return None

    return KrakenElectricityCosts(
        covered_through=through,
        month_import=summarize(import_days, current_month_start, through),
        month_export=summarize(export_days, current_month_start, through),
        year_import=summarize(import_days, year_start, through),
        year_export=summarize(export_days, year_start, through),
        closed_month_import_usage=_usage_per_month(import_days, current_month_start),
        closed_month_export_usage=_usage_per_month(export_days, current_month_start),
    )

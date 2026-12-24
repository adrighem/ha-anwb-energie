"""Gas amounts of one refresh."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .account_cache import sum_account_cache_fixed_costs
from .account_usage import MeterReadings, reusable_year_total, year_to_date_usage
from .consumption_tariffs import ConsumptionTariffs
from .cost_math import (
    reconcile_current_month_variable_cost,
    unavailable_tariff_coverage,
    usage_and_variable_cost,
    year_to_date_variable_cost,
)
from .refresh_period import RefreshPeriod


@dataclass(frozen=True)
class GasMonth:
    """Month-to-date gas amounts."""

    usage: float | None
    cost: float | None
    coverage: dict[str, Any]
    available: bool
    fixed_cost: float | None
    fixed_cost_source: str
    total_cost: float | None


@dataclass(frozen=True)
class GasSummary:
    """Month and year-to-date gas amounts."""

    has_gas: bool
    month: GasMonth
    year_usage: float | None
    year_cost: float | None
    year_coverage: dict[str, Any]
    year_available: bool

    def as_data(self) -> dict[str, Any]:
        """Return the coordinator data keys for gas."""
        month = self.month
        return {
            "gas_month_to_date": month.usage,
            "gas_month_to_date_cost": month.cost,
            "gas_year_to_date": self.year_usage,
            "gas_year_to_date_cost": self.year_cost,
            "gas_month_to_date_fixed_cost": month.fixed_cost,
            "gas_month_to_date_total_cost": month.total_cost,
            "gas_tariff_coverage": month.coverage,
            "gas_year_to_date_tariff_coverage": self.year_coverage,
            "gas_fixed_cost_source": month.fixed_cost_source,
            "gas_month_data_available": month.available,
            "gas_year_data_available": self.year_available,
            "has_gas": self.has_gas,
            # Keys of earlier versions.
            "gas_usage": month.usage,
            "gas_cost": month.cost,
            "yearly_gas_usage": self.year_usage,
            "fixed_cost_gas": month.fixed_cost,
            "total_cost_gas": month.total_cost,
        }


def _no_intervals(complete: bool) -> dict[str, Any]:
    return {
        "complete": complete,
        "required_intervals": 0,
        "matched_intervals": 0,
        "missing_intervals_count": 0,
        "missing_intervals": [],
    }


def _keeps_previous_month(
    gas: MeterReadings,
    previous: Mapping[str, Any],
    period: RefreshPeriod,
) -> bool:
    """Return whether this month's earlier amounts beat the new response.

    They do after a failed request, and after an empty answer that contradicts
    them.
    """
    usage = previous.get("gas_month_to_date")
    if (
        not period.same_month(previous)
        or previous.get("gas_month_data_available") is False
        or usage is None
    ):
        return False
    return not gas.month.fetched or (
        not gas.month.rows
        and (usage != 0 or previous.get("gas_fixed_cost_source") == "account_cache")
    )


def _previous_month_amounts(previous: Mapping[str, Any]) -> GasMonth:
    cost = previous.get("gas_month_to_date_cost")
    return GasMonth(
        usage=previous["gas_month_to_date"],
        cost=cost,
        coverage=previous.get("gas_tariff_coverage", _no_intervals(cost is not None)),
        available=True,
        fixed_cost=previous.get("gas_month_to_date_fixed_cost"),
        fixed_cost_source=previous.get("gas_fixed_cost_source", "unavailable"),
        total_cost=previous.get("gas_month_to_date_total_cost"),
    )


def _calculated_month(
    gas: MeterReadings,
    tariffs: ConsumptionTariffs,
    period: RefreshPeriod,
) -> GasMonth:
    usage: float | None = None
    cost: float | None = None
    if gas.month.fetched:
        usage, cost, coverage = usage_and_variable_cost(gas.month.rows, tariffs.hourly.gas)
        cost, coverage = reconcile_current_month_variable_cost(
            usage,
            cost,
            coverage,
            gas.year.rows,
            period.current_month_start,
        )
    else:
        coverage = unavailable_tariff_coverage("gas_usage_unavailable")

    fixed_cost: float | None = sum_account_cache_fixed_costs(gas.month.rows) or 0.0
    fixed_cost_source = "account_cache"
    if abs(fixed_cost) <= 0.01:
        fixed_cost, fixed_cost_source = None, "unavailable"

    return GasMonth(
        usage=usage,
        cost=cost,
        coverage=coverage,
        available=gas.month.fetched,
        fixed_cost=fixed_cost,
        fixed_cost_source=fixed_cost_source,
        total_cost=cost + fixed_cost if cost is not None and fixed_cost is not None else None,
    )


def summarize_gas(
    gas: MeterReadings,
    has_gas: bool,
    tariffs: ConsumptionTariffs,
    previous: Mapping[str, Any],
    period: RefreshPeriod,
) -> GasSummary:
    """Calculate the gas amounts; all zero for an account without gas."""
    if not has_gas:
        month = GasMonth(0.0, 0.0, _no_intervals(True), True, 0.0, "not_applicable", 0.0)
        return GasSummary(False, month, 0.0, 0.0, _no_intervals(True), True)

    month = (
        _previous_month_amounts(previous)
        if _keeps_previous_month(gas, previous, period)
        else _calculated_month(gas, tariffs, period)
    )

    january = period.now.month == 1
    cached_year = None
    if previous.get("gas_year_data_available") is not False:
        cached_year = reusable_year_total(
            previous, "gas_year_to_date", gas.year, same_year=period.same_year(previous)
        )
    year_usage = year_to_date_usage(month.usage, gas.year, cached_year, january=january)
    year_cost, year_coverage = year_to_date_variable_cost(
        gas.year.rows,
        gas.daily.rows,
        month.cost,
        month.coverage,
        tariffs.gas_daily.all_in,
        period.current_month_start,
        authoritative_fetch_succeeded=gas.year.fetched and cached_year is None,
        daily_fetch_succeeded=gas.daily.fetched,
        daily_tariff_succeeded=tariffs.gas_daily.fetched,
    )
    return GasSummary(
        has_gas=True,
        month=month,
        year_usage=year_usage,
        year_cost=year_cost,
        year_coverage=year_coverage,
        year_available=month.available if january else year_usage is not None,
    )

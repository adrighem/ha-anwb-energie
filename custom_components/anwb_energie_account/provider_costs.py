"""Provider electricity costs and account reconciliation for ANWB Energie."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from typing import Any

from .cost_math import (
    combine_tariff_coverage,
    unavailable_tariff_coverage,
    usage_and_variable_cost,
    usage_matches,
)
from .export_valuation import (
    ExportCreditBreakdown,
    booked_breakdown,
    booked_market_value,
)
from .kraken_costs import (
    CostsUnavailable,
    KrakenElectricityCosts,
    KrakenPeriodCosts,
)
from .time_utils import local_date_for_api_datetime


@dataclass(frozen=True)
class PeriodAmounts:
    """Month and year-to-date amounts in euro with their tariff coverage."""

    month: float | None
    month_coverage: dict[str, Any]
    year: float | None
    year_coverage: dict[str, Any]


@dataclass(frozen=True)
class ProviderElectricityCosts:
    """Electricity costs from Kraken statistics plus an hourly calculated tail."""

    import_cost: PeriodAmounts
    export_credit: PeriodAmounts
    export_market_value: PeriodAmounts
    fixed_cost: float
    covered_through: date | None
    export_month_breakdown: ExportCreditBreakdown
    export_year_breakdown: ExportCreditBreakdown


def _cache_usage_per_closed_month(
    data_list: list[dict[str, Any]],
    current_month_start: date,
) -> dict[date, float] | None:
    """Sum account-cache MONTH rows per closed local month."""
    totals: dict[date, float] = {}
    for data in data_list:
        local_date = local_date_for_api_datetime(data.get("startDate"))
        if local_date is None:
            return None
        month = local_date.replace(day=1)
        if month < current_month_start:
            totals[month] = totals.get(month, 0.0) + data.get("usage", 0.0)
    return totals


def _months_match(
    cache_usage: dict[date, float],
    provider_usage: dict[date, float],
) -> bool:
    return all(
        usage_matches(cache_usage.get(month, 0.0), provider_usage.get(month, 0.0))
        for month in set(cache_usage) | set(provider_usage)
    )


def _split_at_provider_coverage(
    data_list: list[dict[str, Any]],
    covered_through: date | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split hourly rows into days covered by Kraken and the remaining tail."""
    covered: list[dict[str, Any]] = []
    tail: list[dict[str, Any]] = []
    for data in data_list:
        local_date = local_date_for_api_datetime(data.get("startDate"))
        if covered_through is not None and local_date is not None and local_date <= covered_through:
            covered.append(data)
        else:
            tail.append(data)
    return covered, tail


def _provider_coverage(
    days: int,
    covered_through: date | None,
    tail_coverage: dict[str, Any],
) -> dict[str, Any]:
    provider = {
        "complete": True,
        "required_intervals": days,
        "matched_intervals": days,
        "missing_intervals_count": 0,
        "missing_intervals": [],
    }
    coverage = combine_tariff_coverage(provider, tail_coverage)
    coverage["provider_costs_through"] = (
        covered_through.isoformat() if covered_through is not None else None
    )
    return coverage


def provider_electricity_costs(
    provider: KrakenElectricityCosts,
    *,
    import_data: list[dict[str, Any]],
    export_data: list[dict[str, Any]],
    import_year_data: list[dict[str, Any]] | None,
    export_year_data: list[dict[str, Any]] | None,
    price_map: dict[str, float],
    export_price_map: dict[str, float],
    market_price_map: dict[str, float],
    current_month_start: date,
) -> ProviderElectricityCosts | CostsUnavailable:
    """Combine Kraken daily costs with hourly costs for uncovered intervals.

    Returns ``CostsUnavailable`` when the provider data does not match the
    account-cache usage, so the caller can keep the calculated estimates.
    ``*_year_data`` is ``None`` when the MONTH request failed; the closed-month
    comparison is then skipped and Kraken is trusted on its own.
    """
    for year_data, provider_usage in (
        (import_year_data, provider.closed_month_import_usage),
        (export_year_data, provider.closed_month_export_usage),
    ):
        if year_data is None:
            continue
        cache_usage = _cache_usage_per_closed_month(year_data, current_month_start)
        if cache_usage is None:
            return CostsUnavailable("account_cache_month_invalid")
        if not _months_match(cache_usage, provider_usage):
            return CostsUnavailable("closed_month_usage_mismatch")

    through = provider.covered_through
    covered_import, tail_import = _split_at_provider_coverage(import_data, through)
    covered_export, tail_export = _split_at_provider_coverage(export_data, through)
    if not usage_matches(
        sum(data.get("usage", 0.0) for data in covered_import),
        provider.month_import.usage,
    ) or not usage_matches(
        sum(data.get("usage", 0.0) for data in covered_export),
        provider.month_export.usage,
    ):
        return CostsUnavailable("current_month_usage_mismatch")

    _, tail_import_cost, tail_import_coverage = usage_and_variable_cost(tail_import, price_map)
    tail_kwh, tail_export_cost, tail_export_coverage = usage_and_variable_cost(
        tail_export, export_price_map
    )
    _, tail_market_value, tail_market_coverage = usage_and_variable_cost(
        tail_export, market_price_map
    )

    def _with_tail(provider_amount: float, tail: float | None) -> float | None:
        return provider_amount + tail if tail is not None else None

    def _amounts(
        value: Callable[[KrakenPeriodCosts], float | None],
        month: KrakenPeriodCosts,
        year: KrakenPeriodCosts,
        tail_coverage: dict[str, Any],
    ) -> PeriodAmounts:
        def coverage(period: KrakenPeriodCosts) -> dict[str, Any]:
            result = _provider_coverage(period.days, through, tail_coverage)
            # With a fully priced tail, only an unknown market split is missing.
            if value(period) is None and result["complete"]:
                return unavailable_tariff_coverage("kraken_market_split_unknown", result)
            return result

        return PeriodAmounts(value(month), coverage(month), value(year), coverage(year))

    # Kraken reports generation as negative costs; sensors expose a credit.
    return ProviderElectricityCosts(
        import_cost=_amounts(
            lambda period: _with_tail(period.variable_cost, tail_import_cost),
            provider.month_import,
            provider.year_import,
            tail_import_coverage,
        ),
        export_credit=_amounts(
            lambda period: _with_tail(-period.variable_cost, tail_export_cost),
            provider.month_export,
            provider.year_export,
            tail_export_coverage,
        ),
        export_market_value=_amounts(
            lambda period: booked_market_value(period, tail_market_value),
            provider.month_export,
            provider.year_export,
            tail_market_coverage,
        ),
        fixed_cost=(provider.month_import.standing_charge + provider.month_export.standing_charge),
        covered_through=through,
        export_month_breakdown=booked_breakdown(
            provider.month_export,
            unbooked_kwh=tail_kwh,
            unbooked_credit=tail_export_cost,
        ),
        export_year_breakdown=booked_breakdown(
            provider.year_export,
            unbooked_kwh=tail_kwh,
            unbooked_credit=tail_export_cost,
        ),
    )

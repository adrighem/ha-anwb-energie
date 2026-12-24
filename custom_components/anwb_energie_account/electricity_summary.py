"""Electricity amounts of one refresh."""

from __future__ import annotations

import functools
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

from .account_cache import sum_account_cache_fixed_costs, total_usage
from .account_usage import MeterReadings, reusable_year_total, year_to_date_usage
from .consumption_tariffs import ConsumptionTariffs
from .cost_math import (
    reconcile_current_month_variable_cost,
    usage_and_variable_cost,
    year_to_date_variable_cost,
)
from .kraken_costs import CostsUnavailable, KrakenElectricityCosts
from .provider_costs import (
    PeriodAmounts,
    ProviderElectricityCosts,
    provider_electricity_costs,
)
from .refresh_period import RefreshPeriod
from .tariffs import NET_METERING_END_DATE

_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class ElectricitySummary:
    """Import, export, fixed and total amounts, and where they came from."""

    import_usage: float
    export_usage: float
    yearly_import_usage: float | None
    yearly_export_usage: float | None
    imports: PeriodAmounts
    export_credit: PeriodAmounts
    export_market: PeriodAmounts
    fixed_cost: float | None
    fixed_cost_source: str
    total_cost: float | None
    provider: ProviderElectricityCosts | None
    provider_status: str
    export_price_basis: str

    def as_data(self) -> dict[str, Any]:
        """Return the coordinator data keys for electricity."""
        provider = self.provider
        return {
            "electricity_import_month_to_date": self.import_usage,
            "electricity_import_month_to_date_cost": self.imports.month,
            "electricity_export_month_to_date": self.export_usage,
            "electricity_export_month_to_date_credit": self.export_credit.month,
            "electricity_import_year_to_date": self.yearly_import_usage,
            "electricity_import_year_to_date_cost": self.imports.year,
            "electricity_export_year_to_date": self.yearly_export_usage,
            "electricity_export_year_to_date_credit": self.export_credit.year,
            "electricity_month_to_date_fixed_cost": self.fixed_cost,
            "electricity_month_to_date_total_cost": self.total_cost,
            "electricity_import_tariff_coverage": self.imports.month_coverage,
            "electricity_export_tariff_coverage": self.export_credit.month_coverage,
            "electricity_import_year_to_date_tariff_coverage": self.imports.year_coverage,
            "electricity_export_year_to_date_tariff_coverage": self.export_credit.year_coverage,
            "electricity_fixed_cost_source": self.fixed_cost_source,
            "electricity_export_month_to_date_market_value": self.export_market.month,
            "electricity_export_year_to_date_market_value": self.export_market.year,
            "electricity_export_market_value_tariff_coverage": (
                self.export_market.month_coverage
            ),
            "electricity_export_year_to_date_market_value_tariff_coverage": (
                self.export_market.year_coverage
            ),
            "electricity_export_month_to_date_credit_breakdown": (
                provider.export_month_breakdown.as_attributes()
                if provider is not None and self.export_credit.month is not None
                else None
            ),
            "electricity_export_year_to_date_credit_breakdown": (
                provider.export_year_breakdown.as_attributes()
                if provider is not None and self.export_credit.year is not None
                else None
            ),
            "export_price_basis": self.export_price_basis,
            "electricity_year_to_date_cost_calculation_method": (
                "kraken_daily_statistics_hourly_tail"
                if provider is not None
                else "daily_closed_months_hourly_current_month"
            ),
            "electricity_cost_source": (
                "kraken_statistics" if provider is not None else "calculated"
            ),
            "electricity_provider_costs_status": self.provider_status,
            "electricity_provider_costs_through": (
                provider.covered_through.isoformat()
                if provider is not None and provider.covered_through is not None
                else None
            ),
            # Keys of earlier versions.
            "import_usage": self.import_usage,
            "import_cost": self.imports.month,
            "export_usage": self.export_usage,
            "export_cost": self.export_credit.month,
            "yearly_import_usage": self.yearly_import_usage,
            "yearly_export_usage": self.yearly_export_usage,
            "fixed_cost": self.fixed_cost,
            "total_cost": self.total_cost,
        }


def _electricity_amounts(
    readings: MeterReadings,
    price_map: dict[str, float],
    daily_price_map: dict[str, float],
    provider: PeriodAmounts | None,
    current_month_start: date,
    *,
    year_authoritative: bool,
    daily_tariff_succeeded: bool,
) -> PeriodAmounts:
    """Return reconciled month and year amounts, preferring Kraken's.

    Without Kraken amounts, the month is priced hourly and closed months daily.
    A month rejected by the reconciliation also invalidates its year total.
    ``year_authoritative`` says whether the MONTH rows may back a year total.
    """
    usage, month, month_coverage = usage_and_variable_cost(readings.month.rows, price_map)
    if provider is not None:
        month, month_coverage = provider.month, provider.month_coverage
    month, month_coverage = reconcile_current_month_variable_cost(
        usage, month, month_coverage, readings.year.rows, current_month_start
    )
    if provider is None:
        year, year_coverage = year_to_date_variable_cost(
            readings.year.rows,
            readings.daily.rows,
            month,
            month_coverage,
            daily_price_map,
            current_month_start,
            authoritative_fetch_succeeded=year_authoritative,
            daily_fetch_succeeded=readings.daily.fetched,
            daily_tariff_succeeded=daily_tariff_succeeded,
        )
    elif month is not None:
        year, year_coverage = provider.year, provider.year_coverage
    else:
        year, year_coverage = None, month_coverage
    return PeriodAmounts(month, month_coverage, year, year_coverage)


def _fixed_costs(
    imports: MeterReadings,
    provider: ProviderElectricityCosts | None,
) -> tuple[float | None, str]:
    """Return the month's fixed costs and their source.

    Without a provider figure the fixed costs are unknown: grid fees differ
    per grid operator, so no built-in constant would be right.
    """
    if provider is not None:
        return provider.fixed_cost, "kraken_statistics"
    cached = sum_account_cache_fixed_costs(imports.month.rows) or 0.0
    if abs(cached) > 0.01:
        return cached, "account_cache"
    return None, "unavailable"


def summarize_electricity(
    imports: MeterReadings,
    exports: MeterReadings,
    tariffs: ConsumptionTariffs,
    provider_result: KrakenElectricityCosts | CostsUnavailable,
    previous: Mapping[str, Any],
    period: RefreshPeriod,
) -> ElectricitySummary:
    """Calculate the electricity amounts.

    Prefer the amounts Kraken calculates (the figures shown in the ANWB app):
    they price every hour, include the provider's net-metering and real fixed
    charges, and switch to market-price export automatically. Intervals after
    the last covered day keep the hourly calculation.
    """
    same_year = period.same_year(previous)
    january = period.now.month == 1
    cached_import = reusable_year_total(
        previous, "electricity_import_year_to_date", imports.year, same_year=same_year
    )
    cached_export = reusable_year_total(
        previous, "electricity_export_year_to_date", exports.year, same_year=same_year
    )

    # A kept year total means this MONTH response cannot back a year amount.
    import_authoritative = imports.year.fetched and cached_import is None
    export_authoritative = exports.year.fetched and cached_export is None

    provider: ProviderElectricityCosts | None = None
    if isinstance(provider_result, CostsUnavailable):
        provider_status = provider_result.reason
    else:
        provider_split = provider_electricity_costs(
            provider_result,
            import_data=imports.month.rows,
            export_data=exports.month.rows,
            import_year_data=imports.year.rows if import_authoritative else None,
            export_year_data=exports.year.rows if export_authoritative else None,
            price_map=tariffs.hourly.electricity,
            export_price_map=tariffs.export,
            market_price_map=tariffs.hourly.electricity_market,
            current_month_start=period.current_month_start,
        )
        if isinstance(provider_split, CostsUnavailable):
            provider_status = provider_split.reason
            _LOGGER.debug(
                "Kraken cost statistics rejected (%s), using calculated costs",
                provider_split.reason,
            )
        else:
            provider = provider_split
            provider_status = "ok"

    amounts = functools.partial(
        _electricity_amounts,
        current_month_start=period.current_month_start,
        daily_tariff_succeeded=tariffs.electricity_daily.fetched,
    )
    import_amounts = amounts(
        imports,
        tariffs.hourly.electricity,
        tariffs.electricity_daily.all_in,
        provider.import_cost if provider else None,
        year_authoritative=import_authoritative,
    )
    export_credit = amounts(
        exports,
        tariffs.export,
        tariffs.export_daily,
        provider.export_credit if provider else None,
        year_authoritative=export_authoritative,
    )
    export_market = amounts(
        exports,
        tariffs.hourly.electricity_market,
        tariffs.electricity_daily.market,
        provider.export_market_value if provider else None,
        year_authoritative=export_authoritative,
    )

    import_usage = total_usage(imports.month.rows)
    export_usage = total_usage(exports.month.rows)
    fixed_cost, fixed_cost_source = _fixed_costs(imports, provider)
    total_cost = (
        import_amounts.month - export_credit.month + fixed_cost
        if import_amounts.month is not None
        and export_credit.month is not None
        and fixed_cost is not None
        else None
    )

    return ElectricitySummary(
        import_usage=import_usage,
        export_usage=export_usage,
        yearly_import_usage=year_to_date_usage(
            import_usage, imports.year, cached_import, january=january
        ),
        yearly_export_usage=year_to_date_usage(
            export_usage, exports.year, cached_export, january=january
        ),
        imports=import_amounts,
        export_credit=export_credit,
        export_market=export_market,
        fixed_cost=fixed_cost,
        fixed_cost_source=fixed_cost_source,
        total_cost=total_cost,
        provider=provider,
        provider_status=provider_status,
        export_price_basis="market" if period.now >= NET_METERING_END_DATE else "all_in",
    )

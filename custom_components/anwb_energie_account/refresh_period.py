"""The calendar periods one consumption refresh reports on."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from .time_utils import (
    account_cache_query_boundaries,
    as_utc,
    statistics_query_start,
)


@dataclass(frozen=True)
class RefreshPeriod:
    """Month and year of a refresh, as local dates and account-cache boundaries."""

    now: datetime
    monthly_period_start: str
    yearly_period_start: str
    current_month_start: date
    month_start: datetime
    hourly_start: str
    end: str
    contract_start: str

    @classmethod
    def at(cls, now: datetime) -> RefreshPeriod:
        """Return the periods that contain the local time ``now``."""
        month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        _, end, contract_start = account_cache_query_boundaries(now)
        return cls(
            now=now,
            monthly_period_start=month_start.isoformat(),
            yearly_period_start=month_start.replace(month=1).isoformat(),
            current_month_start=now.date().replace(day=1),
            month_start=as_utc(month_start),
            hourly_start=statistics_query_start(now),
            end=end,
            contract_start=contract_start,
        )

    def same_month(self, previous: Mapping[str, Any]) -> bool:
        """Return whether ``previous`` data describes this month."""
        return previous.get("monthly_period_start") == self.monthly_period_start

    def same_year(self, previous: Mapping[str, Any]) -> bool:
        """Return whether ``previous`` data describes this year."""
        return previous.get("yearly_period_start") == self.yearly_period_start

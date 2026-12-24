"""Time calculation and timezone helpers for ANWB Energie."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone, tzinfo
from typing import Any
from zoneinfo import ZoneInfo

from homeassistant.util import dt as dt_util

# ANWB aggregates days, months and years in this timezone.
PROVIDER_TIME_ZONE = ZoneInfo("Europe/Amsterdam")


def as_utc(value: datetime) -> datetime:
    """Return a timezone-aware UTC datetime."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def as_local(value: datetime) -> datetime:
    """Return a local datetime using Home Assistant's configured timezone."""
    value = as_utc(value)
    try:
        local_value = dt_util.as_local(value)
    except AttributeError, TypeError, ValueError:
        local_value = None

    if isinstance(local_value, datetime):
        return local_value

    return value.astimezone()


def parse_api_datetime(value: str | None) -> datetime | None:
    """Parse an ANWB API datetime value as a timezone-aware datetime."""
    if not value:
        return None

    normalized = value.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        parsed = dt_util.parse_datetime(value)

    if not isinstance(parsed, datetime):
        return None

    return as_utc(parsed)


def normalize_api_datetime_key(value: str | None) -> str | None:
    """Normalize an ANWB API datetime to the hourly UTC key used internally."""
    parsed = parse_api_datetime(value)
    if parsed is None:
        return None

    return parsed.replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%dT%H:00:00.000Z")


def local_date_for_api_datetime(value: str | None) -> date | None:
    """Return the Home Assistant local date for an ANWB API datetime."""
    parsed = parse_api_datetime(value)
    if parsed is None:
        return None

    return as_local(parsed).date()


def configured_time_zone() -> tzinfo:
    """Return Home Assistant's configured timezone with a safe UTC fallback."""
    configured = getattr(dt_util, "DEFAULT_TIME_ZONE", None)
    return configured if isinstance(configured, tzinfo) else timezone.utc


def configured_time_zone_name() -> str:
    """Return the configured timezone name used by the tariff cache."""
    configured = configured_time_zone()
    key = getattr(configured, "key", None)
    return key if isinstance(key, str) else str(configured)


def format_account_cache_datetime(value: datetime) -> str:
    """Format an account-cache timestamp as an exact UTC boundary."""
    utc_value = as_utc(value)
    return f"{utc_value.isoformat(timespec='milliseconds').removesuffix('+00:00')}Z"


def account_cache_query_boundaries(now: datetime) -> tuple[str, str, str]:
    """Return UTC month start/end and year start for account-cache queries."""
    month_start = now.replace(
        day=1,
        hour=0,
        minute=0,
        second=0,
        microsecond=0,
    )
    next_month_start = (
        month_start.replace(year=month_start.year + 1, month=1)
        if month_start.month == 12
        else month_start.replace(month=month_start.month + 1)
    )
    year_start = month_start.replace(month=1)

    return (
        format_account_cache_datetime(month_start),
        format_account_cache_datetime(as_utc(next_month_start) - timedelta(milliseconds=1)),
        format_account_cache_datetime(year_start),
    )


STATISTICS_TAIL_DAYS = 7


def statistics_query_start(now: datetime) -> str:
    """Return the UTC start of the hourly account-cache query.

    ANWB delivers a day's usage the day after, so the last day of a month only
    arrives once the month has ended. The hourly query therefore starts a few
    days before the current month. Rows before the month start feed the
    statistics import only, never the month-to-date sensors.

    In January the query starts at the month start: a query that starts before
    1 January is unverified against the ANWB API, and the sensors must not
    depend on it. See prior_year_tail_boundaries.
    """
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if now.month == 1:
        return format_account_cache_datetime(month_start)
    return format_account_cache_datetime(month_start - timedelta(days=STATISTICS_TAIL_DAYS))


def prior_year_tail_boundaries(now: datetime) -> tuple[str, str, str] | None:
    """Return UTC start, end and contract start for the December statistics tail.

    Only during the first days of January, when the last days of December can
    still arrive. Returns None otherwise.
    """
    if now.month != 1 or now.day > STATISTICS_TAIL_DAYS:
        return None
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return (
        format_account_cache_datetime(month_start - timedelta(days=STATISTICS_TAIL_DAYS)),
        format_account_cache_datetime(as_utc(month_start) - timedelta(milliseconds=1)),
        format_account_cache_datetime(month_start.replace(year=month_start.year - 1)),
    )


def split_rows_at(
    rows: list[dict[str, Any]],
    boundary: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split API rows into those starting before the boundary and the rest.

    Rows without a parseable start date stay in the second list, so they are
    treated exactly as before the query was widened.
    """
    before: list[dict[str, Any]] = []
    rest: list[dict[str, Any]] = []
    for row in rows:
        start = parse_api_datetime(row.get("startDate"))
        (before if start is not None and start < boundary else rest).append(row)
    return before, rest


def used_local_dates(data_list: list[dict[str, Any]]) -> set[date]:
    """Return local dates containing non-zero usage that require a tariff."""
    used_dates: set[date] = set()
    for data in data_list:
        if data.get("usage", 0.0) == 0:
            continue
        if local_date := local_date_for_api_datetime(data.get("startDate")):
            used_dates.add(local_date)
    return used_dates


def stat_start_datetime(value: Any) -> datetime | None:
    """Return a timezone-aware UTC datetime for a recorder statistic start value."""
    if isinstance(value, datetime):
        return as_utc(value)
    if isinstance(value, (float, int)):
        return datetime.fromtimestamp(value, timezone.utc)
    if isinstance(value, str):
        return parse_api_datetime(value)
    return None

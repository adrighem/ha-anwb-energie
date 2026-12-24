"""Test the small rules a consumption refresh is built from."""

import datetime
from zoneinfo import ZoneInfo

import pytest

# Import the coordinator tests first: they install the Home Assistant mocks.
from tests.test_coordinator import coord_mod  # noqa: F401

# isort: split
from custom_components.anwb_energie_account.account_usage import (
    CacheRows,
    reusable_year_total,
    year_to_date_usage,
)
from custom_components.anwb_energie_account.refresh_period import RefreshPeriod

ROWS = [{"usage": 2.0}, {"usage": 3.0}]


@pytest.mark.parametrize(
    ("cached", "year", "same_year", "expected"),
    [
        (7.0, CacheRows([], fetched=False), True, 7.0),
        (7.0, CacheRows([], fetched=True), True, 7.0),
        (0.0, CacheRows([], fetched=True), True, None),
        (7.0, CacheRows(ROWS, fetched=True), True, None),
        (7.0, CacheRows([], fetched=False), False, None),
        (None, CacheRows([], fetched=False), True, None),
    ],
)
def test_reusable_year_total(cached, year, same_year, expected):
    """An earlier total survives only responses that cannot replace it."""
    assert reusable_year_total({"total": cached}, "total", year, same_year=same_year) == expected


@pytest.mark.parametrize(
    ("year", "cached", "january", "expected"),
    [
        (CacheRows(ROWS, fetched=True), 7.0, True, 1.0),
        (CacheRows(ROWS, fetched=True), 7.0, False, 7.0),
        (CacheRows(ROWS, fetched=True), None, False, 5.0),
        (CacheRows([], fetched=False), None, False, None),
    ],
)
def test_year_to_date_usage(year, cached, january, expected):
    """January uses the month; other months the kept or fetched year."""
    assert year_to_date_usage(1.0, year, cached, january=january) == expected


def test_refresh_period_in_january_does_not_reach_into_the_old_year():
    """Every boundary of a January refresh starts at the new year."""
    now = datetime.datetime(2027, 1, 3, 9, tzinfo=ZoneInfo("Europe/Amsterdam"))

    period = RefreshPeriod.at(now)

    assert period.current_month_start == datetime.date(2027, 1, 1)
    assert period.hourly_start == period.contract_start == "2026-12-31T23:00:00.000Z"
    assert period.same_year({"yearly_period_start": period.yearly_period_start})
    assert not period.same_month({})

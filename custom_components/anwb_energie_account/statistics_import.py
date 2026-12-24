"""Recorder statistics insertion helpers for ANWB Energie Account."""

from __future__ import annotations

import logging
import math
from datetime import datetime, timedelta
from typing import Any

from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.models import (
    StatisticData,
    StatisticMeanType,
    StatisticMetaData,
)
from homeassistant.components.recorder.statistics import (
    async_add_external_statistics,
    get_last_statistics,
    statistics_during_period,
)
from homeassistant.const import CURRENCY_EURO, UnitOfEnergy, UnitOfVolume
from homeassistant.core import HomeAssistant

from .const import DOMAIN
from .tariff_data import finite_number
from .tariffs import NET_METERING_END_DATE
from .time_utils import (
    normalize_api_datetime_key,
    parse_api_datetime,
    stat_start_datetime,
)

_LOGGER = logging.getLogger(__name__)

# Stored rows are read from this long before the import window, so the last
# row before a missing day is found and a restarted `sum` can be recognised.
SUM_LOOKBACK = timedelta(days=7)
# How far back to search for the last stored row when the first hour to write
# has no stored row near it, for example after a long outage.
SUM_DEEP_LOOKBACK = timedelta(days=62)
_SUM_ABS_TOLERANCE = 1e-6


def _stored_rows(stat: Any, statistic_id: str) -> list[tuple[datetime, dict[str, Any]]]:
    """Return the recorder rows of one statistic, oldest first."""
    rows = stat.get(statistic_id) if isinstance(stat, dict) else None
    stored = [
        (stat_start, row)
        for row in rows or []
        if (stat_start := stat_start_datetime(row.get("start"))) is not None
    ]
    stored.sort(key=lambda item: item[0])
    return stored


async def _async_sum_before(
    hass: HomeAssistant,
    statistic_id: str,
    existing_stats: list[tuple[datetime, dict[str, Any]]],
    first_time: datetime,
) -> float:
    """Return the cumulative sum to continue from for rows starting at first_time.

    In order: the last stored row before first_time; the own base of a stored
    row at first_time, so stored sums are never shifted; the last stored row
    found further back; and 0 for a statistic without earlier rows.
    """
    preceding = [row for stat_start, row in existing_stats if stat_start < first_time]
    if preceding:
        return finite_number(preceding[-1].get("sum")) or 0.0
    first_existing = next((row for start, row in existing_stats if start == first_time), None)
    if first_existing is not None:
        existing_sum = finite_number(first_existing.get("sum"))
        existing_state = finite_number(first_existing.get("state"))
        if existing_sum is not None and existing_state is not None:
            return existing_sum - existing_state

    executor = get_instance(hass).async_add_executor_job
    earlier = _stored_rows(
        await executor(
            statistics_during_period,
            hass,
            first_time - SUM_DEEP_LOOKBACK,
            first_time,
            {statistic_id},
            "hour",
            None,
            {"sum"},
        ),
        statistic_id,
    )
    if not earlier:
        # get_last_statistics returns the newest row overall, so it only helps
        # when nothing is stored at or after first_time.
        earlier = [
            (start, row)
            for start, row in _stored_rows(
                await executor(
                    get_last_statistics,
                    hass,
                    1,
                    statistic_id,
                    True,
                    {"sum"},
                ),
                statistic_id,
            )
            if start < first_time
        ]
    return (finite_number(earlier[-1][1].get("sum")) or 0.0) if earlier else 0.0


def _restarted_starts(
    existing_stats: list[tuple[datetime, dict[str, Any]]],
) -> set[datetime]:
    """Return starts of stored rows whose sum restarted at 0 despite earlier usage.

    Versions up to 1.5.1 did this on the first hour after a missing day. Only
    this exact signature triggers a repair; a sum that merely differs from the
    running total, such as one adjusted by the user, does not. Rows after any
    rewritten hour are always rewritten too, continuing from the row before it.
    """
    restarted: set[datetime] = set()
    previous_sum: float | None = None
    for stat_start, row in existing_stats:
        row_sum = finite_number(row.get("sum"))
        row_state = finite_number(row.get("state"))
        if (
            previous_sum is not None
            and row_sum is not None
            and row_state is not None
            and not math.isclose(previous_sum, 0.0, abs_tol=_SUM_ABS_TOLERANCE)
            and math.isclose(row_sum, row_state, rel_tol=1e-9, abs_tol=_SUM_ABS_TOLERANCE)
        ):
            restarted.add(stat_start)
        previous_sum = row_sum
    return restarted


async def async_insert_statistics(
    hass: HomeAssistant,
    account_number: str,
    import_data: list[dict[str, Any]],
    export_data: list[dict[str, Any]],
    price_map: dict[str, float],
    gas_data: list[dict[str, Any]],
    gas_price_map: dict[str, float],
    export_price_map: dict[str, float],
    *,
    skip_missing_tariff_before: datetime | None = None,
) -> None:
    """Insert ANWB statistics.

    Cost statistics stop at the first hour with usage but no tariff, and
    continue once the tariff is known. Hours before skip_missing_tariff_before
    are skipped instead, so an old tariff gap cannot hold back newer hours.
    """
    for sensor_type, is_cost, data_list, p_map in [
        ("import_usage", False, import_data, price_map),
        ("export_usage", False, export_data, price_map),
        ("import_cost", True, import_data, price_map),
        ("export_cost", True, export_data, export_price_map),
        ("gas_usage", False, gas_data, gas_price_map),
        ("gas_cost", True, gas_data, gas_price_map),
    ]:
        if not data_list:
            continue

        unit_class = (
            None
            if is_cost
            else ("energy" if "import" in sensor_type or "export" in sensor_type else "volume")
        )
        unit = (
            CURRENCY_EURO
            if is_cost
            else (
                UnitOfEnergy.KILO_WATT_HOUR
                if "import" in sensor_type or "export" in sensor_type
                else UnitOfVolume.CUBIC_METERS
            )
        )
        statistic_id = f"{DOMAIN}:{sensor_type}_{account_number}".lower().replace(
            "-", "_"
        )

        parsed_data = [
            (start_time, data)
            for data in data_list
            if (start_time := parse_api_datetime(data.get("startDate"))) is not None
        ]
        # A repeated hour would be counted twice and rewritten on every refresh.
        parsed_data = sorted(dict(parsed_data).items(), key=lambda item: item[0])
        if not parsed_data:
            continue

        from_time = parsed_data[0][0]
        start = from_time - SUM_LOOKBACK
        stat = await get_instance(hass).async_add_executor_job(
            statistics_during_period,
            hass,
            start,
            None,
            {statistic_id},
            "hour",
            None,
            {"state", "sum"},
        )

        existing_stats = _stored_rows(stat, statistic_id)
        existing_by_start = dict(existing_stats)

        desired_values: list[tuple[datetime, float]] = []
        for start_time, data in parsed_data:
            usage = data.get("usage", 0.0)
            if is_cost:
                timestamp = normalize_api_datetime_key(data.get("startDate"))
                price_cents = (
                    finite_number(p_map.get(timestamp))
                    if timestamp is not None
                    else None
                )
                if price_cents is None:
                    if (
                        usage != 0
                        and skip_missing_tariff_before is not None
                        and start_time < skip_missing_tariff_before
                    ):
                        # Keep a stored hour in the running sum; a rewrite that
                        # passes over it must not shift the rows after it.
                        stored_state = finite_number(
                            existing_by_start.get(start_time, {}).get("state")
                        )
                        if stored_state is not None:
                            desired_values.append((start_time, stored_state))
                        continue
                    if usage != 0:
                        if sensor_type == "export_cost" and start_time >= NET_METERING_END_DATE:
                            _LOGGER.warning(
                                "Missing electricity market tariff for export statistics "
                                "insertion at %s",
                                start_time.isoformat(),
                            )
                        break
                    value = 0.0
                else:
                    value = (usage * price_cents) / 100.0
            else:
                value = usage

            desired_values.append((start_time, value))

        if not desired_values:
            continue

        restarted = _restarted_starts(existing_stats)
        write_from = None
        for index, (start_time, value) in enumerate(desired_values):
            existing = existing_by_start.get(start_time)
            if existing is None or start_time in restarted:
                write_from = index
                break

            existing_state = finite_number(existing.get("state"))
            if existing_state is not None and not math.isclose(
                existing_state,
                value,
                rel_tol=1e-9,
                abs_tol=1e-9,
            ):
                write_from = index
                break

        if write_from is None:
            continue

        running_sum = await _async_sum_before(
            hass, statistic_id, existing_stats, desired_values[write_from][0]
        )

        statistics = []
        for start_time, value in desired_values[write_from:]:
            running_sum += value
            statistics.append(
                StatisticData(
                    start=start_time,
                    state=value,
                    sum=running_sum,
                )
            )

        if statistics:
            name = sensor_type.replace("_", " ").title()
            metadata = StatisticMetaData(
                mean_type=StatisticMeanType.NONE,
                has_sum=True,
                name=f"ANWB Account {account_number} {name}",
                source=DOMAIN,
                statistic_id=statistic_id,
                unit_class=unit_class,
                unit_of_measurement=unit,
            )
            async_add_external_statistics(hass, metadata, statistics)

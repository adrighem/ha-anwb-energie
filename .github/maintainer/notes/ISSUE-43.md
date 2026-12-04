# ISSUE:43 - Last day of month missing from statistics, sum restarts on the 1st

Status: Closed, fixed in v1.5.2 (PR:45, commit `8637f5c`).

Intent: Reporter @nomissz found that all six external statistics miss the last
day of every month and that `sum` restarts at 0 on the 1st, which the Energy
dashboard shows as a large negative value.

Cause: the hourly account-cache query started on the 1st of the current month,
while ANWB delivers a day's usage the day after. The import looked one hour
back for the previous `sum` and fell back to 0.

Verified on 2026-12-04:
- Maintainer install: no rows for 30 November, `sum == state` on 1 December.
- Live probe: an HOUR query from 24 November to 3 December returns every day;
  `contractStartDate` made no difference; tariffs 10 days back are available.
- Home Assistant 2026.3.1 source: `get_last_statistics` and
  `statistics_during_period` signatures and the half-open period.

Verified on the maintainer install after updating to v1.5.2 (2026-12-04 17:07):
- All 24 hours of 30 November imported for import and export usage and cost.
- 1 December continues from 30 November (`import_usage` 349.596 -> 350.032),
  no negative daily change from 29 November through 3 December.

Not verified:
- A query that starts before 1 January (the maintainer account has no 2025
  data). Check the December rows in early January 2027.

Known limits, accepted:
- 31 October and the 1 November dip on the reporter's install are not
  repaired; the reply points to Adjust sum.
- A gap of more than 62 days with later rows already stored starts from 0.
- A restart with a gap of more than 7 days and no missing row is not detected.
- `has_gas` can read false on 1 January until the first January rows arrive,
  which delays the December gas rows by a day.

Public reply: https://github.com/adrighem/ha-anwb-energie/issues/43#issuecomment-7416740646

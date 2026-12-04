# Maintainer Decisions

## 2026-06-09: Energy dashboard setup clarification

Clarified Energy Dashboard setup documentation based on user confusion in Issue #8.

Evidence: ISSUE:8 discussion and documentation updates.

## 2026-06-14: Release PR verification and DNS grace period

Hold PR:10 until the local DNS grace-period test fix is committed to main or
included before the next release. PR:10 itself is a routine release-please bump,
but local pytest was failing before the fix.

Evidence: PR:10 assessment and `tests/test_coordinator.py`.

## 2026-06-14: Consumption coordinator DNS cache fallback

Consumption coordinator cache fallback should stay narrow: reuse cached data
only for DNS-like `UpdateFailed` errors within 24 hours of the last successful
update; other consumption failures should surface.

Evidence: `custom_components/anwb_energie_account/coordinator.py` and regression
tests in `tests/test_coordinator.py`.

## 2026-07-08: Expose market electricity price

For ISSUE:11, keep `Electricity current price` as the all-in Energy Dashboard
price and add `Electricity market price` as a separate canonical sensor. Also
include `market_price` in all-in price attribute records for charting without
changing existing `price` semantics.

Evidence: ISSUE:11, commit `af904b3`, and test coverage.

## 2026-07-29: Account usage and cost sources

Use account-cache `usage` as the quantity source. Do not treat the currently
observed zero-valued account-cache cost fields as authoritative billing values.
Calculate variable costs from public ANWB tariffs.

Evidence: `docs/api-observations.md`, observations from 2026-06-15 and
2026-06-17.


## 2026-07-29: Tariff cache safety

Persist only finite public tariff values. Never persist account usage or
credentials in the tariff cache. Require complete tariff coverage for non-zero
usage before publishing an estimate.

Evidence: `docs/api-observations.md` and commit `50374a9`.

## 2026-07-29: Entity compatibility

Use canonical entities for clean installs. Preserve enabled or user-managed
legacy aliases so upgrades do not break dashboards, automations, or history.

Evidence: `README.md` and commit `c4fe3c1`.

## 2026-07-29: Release ownership

Use conventional commits and let Release Please update the changelog, manifest
version, tag, and GitHub release.

Evidence: `release-please-config.json` and `.github/workflows/release-please.yml`.

## 2026-07-29: Diagnostics data and privacy

Read diagnostics from the separate consumption and pricing coordinators in
`ANWBEnergieAccountData`. Recursively redact account numbers, account addresses,
and OAuth credentials before returning diagnostics.

Evidence: the runtime-data mismatch found during the 2026-07-29 maintenance
audit and regression coverage in `tests/test_diagnostics.py`.

## 2026-07-29: OAuth callback binding

Every manual setup and reauthentication request must generate a unique state.
Accept a callback only when its scheme, origin, effective port, path, code, and
state exactly match the authorization request.

Evidence: callback hardening and regression coverage in
`tests/test_config_flow.py`.

## 2026-07-29: Probe credential handling

Never place credential-bearing callback URLs in command arguments. Read them
through a hidden prompt, discard upstream error bodies, expose only allowlisted
status context, and create local secret files with mode `0600` before writing.

Evidence: `scripts/anwb_api_probe.py`, `docs/api-observations.md`, and
`tests/test_anwb_api_probe.py`.

## 2026-07-29: `hasGap` semantics

Treat `hasGap` only as an advisory completeness or provenance signal. Do not
discard otherwise usable account-cache rows or change calculations based on the
field without an official definition or stronger observations.

Evidence: authenticated observations, ANWB's missing-meter-data explanation,
the mobile bundle inspection, and the resolution of ISSUE:17.

Exception (2026-10-23): `hasGap: true` marks that row's cost fields as
untrusted. If any HOUR row in the period has a gap, the fixed-charge sum falls
back to the hardcoded constants for the whole period. `hasGap` stays advisory
for usage. Evidence: ISSUE:30 (populated costs on `hasGap: false` rows) and the
2026-06 probes (zero costs on `hasGap: true` rows).

## 2026-10-23: Chunked DAY tariff requests

Merged PR:31 (fixes ISSUE:28). DAY tariff requests stay at most 190 labels per
window with a two-label overlap, because the endpoint returns null prices
after 200 priced rows.

## 2026-10-23: Market-price retries must be bounded

Requested changes on PR:32. Retry missing hourly market prices only for days
on or after `NET_METERING_END_DATE`, and bound retries per day.

## 2026-10-23: Kraken export credit semantics (ISSUE:29)

Do not add a per-month EUR/kWh plausibility guard on the Kraken export credit.
Netting refund lines likely accrue cumulatively, so a month can carry refunds
for more kWh than it exported. Prefer splitting market value from netting
refund via statistic `label` and `value`, and guard only on YTD netted kWh.
The "per month = min(import, export)" rule rests on one account and one month.

## 2026-10-23: Export credit vs export market value (ISSUE:29)

Keep the provider-booked credit (Kraken, incl. net-metering refund) as the
state of the existing export sensors, renamed "Estimated electricity export
credit month/year to date" with unchanged `unique_id`. Add new sensors
"Estimated electricity export market value month/year to date" from Kraken
`GENERATION_SUPPLIER_DYNAMIC_COST` lines plus a market-priced tail. Expose
`booked_market_value`, `booked_net_metering_refund`, `booked_other`,
`unbooked_kwh`, `unbooked_credit` and `cost_source` on the credit sensors,
only when booked from Kraken; the euro attributes add up to the state. Keep
`export_price_basis` as `all_in` or `market` for calculated and unbooked kWh.
A missing market line or a schema that rejects `label` makes the market value
unknown, never zero, and leaves the credit unchanged.

## 2026-10-23: Kraken refund lines track import

Live probe of a second account: GENERATION refund lines carry kWh equal to that
month's import every month. Do not guard export credit on netted kWh vs
min(import, export). If Kraken rejects the `label` field, fall back to the
legacy query and mark the market split unknown instead of dropping provider
costs. Released in v1.5.0 (PR:38).

## 2026-12-04: Month-boundary statistics (ISSUE:43)

The hourly account-cache queries start 7 days before the month. Rows before
the month start feed the statistics import only; sensors never see them. In
January the sensor queries stay at the month start and the last days of
December come from a separate request during 1 to 7 January whose failures are
always ignored, because a query that starts before 1 January is unverified.

The cumulative `sum` continues from the last stored row (7 days, then 62 days,
then the newest row). Only a `sum` that restarted at 0 after earlier usage
triggers a repair; a sum that merely differs is treated as user-managed.
Gaps older than the window are not rebuilt; users are pointed to Adjust sum.

Rejected: a calendar-gated extra fetch on every refresh in the first week of a
month (more requests, lost day when Home Assistant is down), and a generic
"rewrite on any sum mismatch" repair (would undo user adjustments).

Evidence: PR:45, released in v1.5.2. Follow-up ISSUE:44 (split coordinator.py).

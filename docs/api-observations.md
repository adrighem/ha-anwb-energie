# ANWB API Observations

This document records behavior observed from ANWB's undocumented API that affects
integration design. Keep schema-level details in `openapi.yaml`; keep design
implications and interpretation here.

## 2026-06-15 Account Cache Costs

Authenticated probes of the account cache endpoints showed that the cache schema
contains cost objects, but the values should not currently be used as the
integration's cost source.

Endpoints checked:

- `/energy/energy-services/v1/accounts/{account_number}/electricity/cache`
- `/energy/energy-services/v1/accounts/{account_number}/production/cache`
- `/energy/energy-services/v1/accounts/{account_number}/gas/cache`

Intervals checked:

- `HOUR` for current-month hourly rows
- `MONTH` for year-to-date monthly rows

Observed behavior:

- Electricity and production cache responses used `unit: kWh`.
- Gas cache responses used `unit: m3`; the verified account without gas returned
  HTTP 200 with an empty `data` array.
- Electricity and production cache rows included `variabeleKosten` and
  `vasteKosten`.
- In the 2026-06-15 probe those cost objects were all zero in sampled `HOUR` and
  `MONTH` rows, including rows/months with non-zero usage (see the 2026-10
  update below: populated when `hasGap` is false).
- `hasGap` was true for sampled non-zero usage rows, so it is not a sufficient
  reason to discard a row.
- Public tariff endpoints returned non-zero prices for the same electricity and
  production hours, and tariff-based calculations produced non-zero costs.

Follow-up probe on 2026-06-17:

- Used `scripts/anwb_api_probe.py probe --previous-year`.
- Checked `HOUR` and `DAY` for yesterday and the same weekday one week earlier.
- Checked `DAY` and `MONTH` for the previous calendar month.
- Checked `MONTH` for closed months in the current year.
- Checked `MONTH` for the previous calendar year.
- All probed `variabeleKosten.total` and `vasteKosten.total` values were zero
  (all sampled rows had `hasGap: true`).
- This included non-zero usage windows such as:
  - last-week electricity `HOUR`: `0.557 kWh`, tariff-derived cost `0.14456302 EUR`
  - last-week production `HOUR`: `7.81 kWh`, tariff-derived value `1.93535431 EUR`
  - previous-month production `MONTH`: `346.834 kWh`
  - current-year closed-month electricity `MONTH`: `992.375976 kWh`
  - current-year closed-month production `MONTH`: `947.107 kWh`
- The result argues against a simple one-day delay, closed-month backfill, or
  `DAY`/`MONTH`-only population theory for the verified account.
- Remaining uncertainty: sampled non-zero usage rows still had `hasGap: true`,
  so the probe did not disprove a possible `hasGap: false`-only cost behavior.

Design implication:

- Continue using `usage` from account cache endpoints as the source for import,
  export, and gas quantities.
- Continue using the public tariff endpoints as the source for variable cost
  calculations.
- As of 2026-06, `variabeleKosten.total` was not used for cost entities because
  every probed value was zero. The 2026-10 update below shows it can be
  populated; it remains out of scope as a cost source.
- If cost entities are redesigned, document whether they are tariff-estimated
  values or provider-billed values.

### 2026-10 Update: populated when `hasGap` is false (issue #30)

An account owner reported (issue #30) that every `HOUR` row from
`/v1/accounts/{account}/{electricity,gas,production}/cache` for 13 to 16 October
2026 had `hasGap: false`, and that electricity and gas rows carried non-zero
`variabeleKosten` and `vasteKosten` every hour, including VAT.

- Cost fields are populated when `hasGap` is false. Zero was observed when
  `hasGap` is true (2026-06 probes), and on limited accounts.
- `vasteKosten.total` is the hour's share of the fixed costs: delivery fee per
  month divided by days in month and 24, grid fee and energy-tax reduction per
  year divided by 365 and 24. The energy-tax reduction appears on electricity
  rows only.
- `DAY` rows were reported as the sum of that day's `HOUR` rows.
- The integration sums `vasteKosten.total` over all `HOUR` rows of the
  month-to-date fetch for the `account_cache` fixed-cost source. If any row has
  `hasGap: true` or lacks a numeric total, it uses its hardcoded constants for
  the whole month. Reading only the first row, as before, yielded one hour.
  Superseded 2026-12-24: there are no constants any more; without a provider
  figure the fixed costs are unavailable.

## 2026-10-02 Kraken Measurement Cost Statistics

The account-cache cost objects above stayed zero for a verified account with
`hasGap: true` rows (they are populated when `hasGap` is false, see the 2026-10
update). The amounts the ANWB app shows come from Kraken GraphQL:
`account.properties.measurements` with `utilityFilters` on
`electricityFilters.readingFrequencyType` and `readingDirection`
(`CONSUMPTION` or `GENERATION`), selecting `metaData.statistics`.

Observed behavior:

- `HOUR_INTERVAL` readings return usage but an empty `statistics` list.
- `DAY_INTERVAL` readings return statistics for every day, including the
  current month, and a whole year fits in one page of 400. Data runs through
  the previous local day.
- `MONTH_INTERVAL` readings return statistics only when the requested range
  contains no current or future month; including the current month empties the
  statistics of every returned month.
- `QUARTER_INTERVAL` returns `measurements: null`.
- Statistic amounts are euro cents in `costInclTax.estimatedAmount` and
  `costExclTax.estimatedAmount`, as decimal strings.
- Consumption labels: `SUPPLIER_DYNAMIC_COST`, `ENERGY_TAX_STEP_1` and
  `SUPPLIER_PURCHASING_COST` (type `CONSUMPTION_COST`); `SUPPLIER_FIXED_COST`,
  `GRID_FEE` and `ENERGY_TAX_REDUCTION` (type `STANDING_CHARGE_COST`).
- Generation labels: `GENERATION_SUPPLIER_DYNAMIC_COST` over all exported kWh,
  and `GENERATION_ENERGY_TAX_STEP_1` and `GENERATION_SUPPLIER_PURCHASING_COST`
  as the net-metering refund, all negative. The first reading that the refund
  covers only netted kWh was wrong, see the 2026-10-23 section.
- Daily statistics summed per month equal the `MONTH_INTERVAL` statistics, and
  daily usage equals the account-cache `MONTH` usage for closed months.
- Superseded by the 2026-10-23 section: "Kraken nets per month: the netted kWh
  is the smaller of that month's import and export." This was based on a
  single summer month of one account and does not hold.

## 2026-10-23 Kraken Export Credit And Refund Booking

Re-verified live on one account over several months (issue
[#29](https://github.com/adrighem/ha-anwb-energie/issues/29)):

- `DAY_INTERVAL` statistics accept the per-statistic fields `label` and
  `value` (kWh). Requesting `unit` is rejected with HTTP 400.
- `GENERATION_SUPPLIER_DYNAMIC_COST` is the market value of the exported kWh;
  its `value` equals the export kWh.
- `GENERATION_ENERGY_TAX_STEP_1` and `GENERATION_SUPPLIER_PURCHASING_COST` are
  the net-metering refund. Their `value` kWh equalled that month's import in
  every month checked, including months where export was far below import.
  The rate was about EUR 0.12885/kWh including VAT in 2026. The refund mirrors
  the import energy-tax and purchasing lines.
- Inference, not verified: netting is provisionally booked against all import
  when the yearly export exceeds the yearly import. Accounts with yearly
  import above export are unverified.
- The earlier rule "Kraken limits the refund to netted kWh, the smaller of
  import and export per month" is superseded and wrong.
- Account-cache cost fields: only `HOUR` rows carry them. `DAY` and `MONTH`
  rows show zero. A full-month `HOUR` request returns no future rows.
- Consequence: a month's Kraken export credit per exported kWh can be far above
  any price (issue #29 reported EUR 9.07 for 2.55 kWh). This is real provider
  accounting, not a calculation error.
- The integration selects only `label`. If Kraken rejects it (HTTP 400 or a
  GraphQL validation error), the integration retries once without `label`,
  keeps the costs and credit, and reports the export market value as unknown
  until it reloads.

## 2026-07-23 Historical Tariff Ranges

A public, unauthenticated follow-up checked the v2 electricity and gas tariff
endpoints with historical multi-day ranges:

- `interval=HOUR` returned HTTP 500 for seven-day and month-long ranges.
  On 2026-12-24 the same ranges returned HTTP 200, see the 2026-12-24 section.
- `interval=DAY` returned one daily tariff point per completed day.
- A January-through-July `interval=DAY` request succeeded for both electricity
  and gas in one request per commodity.

Issue [#28](https://github.com/adrighem/ha-anwb-energie/issues/28) subsequently
reported a 200-price limit for both `DAY` endpoints: longer responses still
contain date rows, but prices after the limit are null. The integration splits
long ranges into sequential windows of at most 190 calendar-day labels,
including padding. Adjacent windows overlap by two labels to preserve boundary
coverage. Finite all-in and market prices are merged before entering the cache;
missing prices remain retryable and do not bypass the strict coverage checks.

The integration therefore keeps ANWB account-cache usage separate from its
persisted integration-local tariff cache:

- Month-to-date estimates match `HOUR` usage to `HOUR` tariffs. Complete tariff
  sets for closed local days are persisted, while the current day and tomorrow
  remain refreshable.
- Year-to-date estimates reuse the current-month `HOUR` calculation and add
  completed prior months using `DAY` usage and tariffs. Each finite closed-day
  tariff returned by ANWB is persisted; a result is published only when every
  non-zero usage day has a tariff. January is therefore `HOUR`-only.
- Existing year-to-date usage remains sourced from the verified `MONTH`
  response. The current-period `HOUR` usage sum is checked when its `MONTH` row
  is available. The combined `DAY` usage for completed prior months must match
  the combined authoritative `MONTH` usage before a cost estimate is published.

Superseded 2026-12-24: the boundaries behaved as literal instants, and the
integration now sends exact ones (see "Tariff requests since 2026-12-24"). The
two paragraphs below and the request counts at the end of this section describe
the earlier padded, per-day requests.
The tariff API treats `startDate` and `endDate` as Europe/Amsterdam calendar-day
labels even though the query values end in `Z`. The integration therefore maps
each Home Assistant local day to the one or two overlapping ANWB day labels,
combines those responses, and then keeps only canonical UTC points belonging to
the requested local day. The same trailing-label handling is applied to `DAY`
lookups for Home Assistant installations outside the Amsterdam timezone.

The persisted integration-local tariff cache is shared by the pricing and
consumption coordinators and survives integration reloads and Home Assistant
restarts. Entries are separated by commodity and resolution: `HOUR` points use
their canonical UTC timestamp, while `DAY` points use the Home Assistant local
date. Only finite numeric values from public tariff responses are persisted;
ANWB account-cache usage and credentials are never stored in this cache.

Failed, empty, or partial responses do not evict valid cached values or mark a
period complete. Missing and newly closed periods remain retryable. Strict
coverage still applies: a non-zero usage interval without a matching tariff
makes its cost estimate unavailable rather than implicitly pricing it at zero.
Closed electricity days with complete all-in prices but missing market prices
retain their persisted all-in prices and retry the market gaps after the
30-minute memory TTL. After a restart, an incomplete persisted bucket is
retried on first access. Market-only responses merge with those existing
prices. A failed retry is logged and coordinators continue using available
cached tariffs; missing market prices still leave the affected tariff-based
export estimate unavailable from 2027. Gas does not require market prices.
This bounds refresh traffic, but the completed-month part remains a daily
aggregate estimate rather than an hourly usage-weighted calculation.

For an empty cache, the consumption calculation on 31 December needs at most
31 local-day `HOUR` lookups plus two prior-month `DAY` requests per commodity when
every December day has non-zero usage. In the Amsterdam timezone each lookup is
one HTTP request; another Home Assistant timezone can require two sequential
ANWB day-label requests for one local day. No more than four tariff fetches run
concurrently. Once warm, closed days and completed months make no further
tariff requests; only open or still-missing periods are retried.

## 2026-10-11 Upstream Android App Verification (v6.30.1)

On 2026-10-11, the official Android app `nl.anwb.energie` version `6.30.1` (build `1301`, built with Expo SDK 56) was decompiled and analyzed to verify upstream API alignment.

Observed configuration and endpoint mapping:

- **OAuth Authentication**:
  - The Android client ID remains `57fe1448-00e6-47f2-bb50-c0935640b1fa` (iOS client ID is `e418d1d5-bb4d-4578-886c-e78adbe2b32c`).
  - OAuth endpoints remain `https://login.anwb.nl/49acae90-1d8b-46a5-943a-33da44624219/login/{authorize,token,token/revoke}`.
  - Energy services base URL remains `https://api.anwb.nl/energy/energy-services`.
  - Kraken token exchange endpoint remains `/v1/auth/kraken-token` and GraphQL remains `https://api.anwb-kraken.energy/v1/graphql/`.

- **Account Cache & Telemetry**:
  - Historical electricity consumption, production, and gas telemetry endpoints continue to use `/v1/accounts/{account_number}/{electricity,production,gas}/cache` with `startDate`, `endDate`, `contractStartDate`, and `interval` parameters.

- **Dynamic Tariffs**:
  - The integration's interval endpoints `/v2/tarieven/{electricity,gas}` remain active and are required for querying arbitrary date ranges and intervals (`interval=HOUR`, `interval=DAY`).
    Superseded 2026-12-24: the integration uses `/v1/tarieven/{electricity,gas}`.
  - Upstream introduced `/v3/tarieven/electricity/actueel` and `/v3/tarieven/gas/actueel` for real-time mobile widgets:
    - `/v3/tarieven/electricity/actueel` requires no query parameters and returns a 72-hour rolling hourly price series (`date`, `marktprijs`, `allInPrijs`) covering yesterday, today, and tomorrow.
    - `/v3/tarieven/gas/actueel` requires no query parameters and returns today's 24 hourly points along with a `currentPrices` object indicating prices `until6` (06:00 gas-day boundary) and `after6`.

- **Account Tussenstand**:
  - The upstream app uses `/v3/accounts/{account_number}/tussenstand` for the annual balance projection screen. Probing confirmed this endpoint requires query parameters `maandbedrag` and `contractStartDate`, returning HTTP 401 without a valid Kraken token.

## Re-Verification Workflow

Use `scripts/anwb_api_probe.py` to re-check whether account-cache cost fields are
backfilled later, populated only for specific granularities, or tied to `hasGap`.

The script writes OAuth/Kraken tokens and redacted reports under
`.anwb-api-probe/`. That directory is ignored by git.

```bash
python scripts/anwb_api_probe.py login-url
```

Add `--provider onewelcome` to log in through OneWelcome instead of Akamai.
That login ends on an `nl.anwb.energy://authorizationredirect?...` address
which no browser can open or show in the address bar. Open the developer
tools' network tab before signing in, in the same tab, and copy the address
from the failed `authorizationredirect` request.

Open the printed login URL, then run:

```bash
python scripts/anwb_api_probe.py probe --callback
```

Paste the full callback URL at the hidden prompt. Do not pass it as a command-line
argument, because callback authorization codes can otherwise be retained in shell
history or exposed through the process list. Before exchanging the code, the probe
validates the redirect origin and path and requires the returned state to match
the saved login state.

Subsequent runs can reuse or refresh cached tokens:

```bash
python scripts/anwb_api_probe.py probe
```

To include previous calendar-year monthly rows:

```bash
python scripts/anwb_api_probe.py probe --previous-year
```

Every `probe` run also includes a `current_month` window. It sends the exact
full-month `HOUR` requests the integration sends (local month start through
month end, including future hours, with the same UTC boundary strings) for
electricity, production and gas. Each result gets a `current_month` section with
`rows_after_now`, first and last `startDate`, the last `startDate` with usage,
gap rows with and without usage, capped contiguous `hasGap` ranges, `vasteKosten`
sums over all rows and over `hasGap: false` rows, and the value the integration's
`sum_account_cache_fixed_costs` would return (issue #30). Tariff checks are
skipped for this window. The other windows compare `HOUR` usage with tariffs
from `/v1/tarieven`, the version the integration requests.

To fetch Kraken `DAY_INTERVAL` statistics with per-line detail (issue #29):

```bash
python scripts/anwb_api_probe.py kraken-statistics [--from YYYY-MM-DD] [--to YYYY-MM-DD]
```

The range defaults to the current year to date. The command reuses cached
tokens (or `--callback`), queries `CONSUMPTION` and `GENERATION` and also
selects statistic `label`, `value` and `unit` (the live schema rejected `unit`
with HTTP 400 in 2026-10). Fields the schema rejects are dropped one at a time
and listed by name in `rejected_statistic_fields`. The
report `.anwb-api-probe/kraken-statistics.json` (mode `0600`) holds per-day
statistics, per-month totals per direction and label, and a
`netting_comparison` with monthly and cumulative (per calendar year)
import, export and `min(import, export)` candidate kWh next to the generation label kWh.
`refund_kwh` is the kWh on the `GENERATION_ENERGY_TAX_STEP_1` line and
`refund_basis` names the first candidate it matches (`import`, `export`,
`monthly_min`, `cumulative_min_delta`, or `other`).

The report is written to `.anwb-api-probe/last-report.json` (mode `0600`). It contains only
allowlisted aggregate fields and request status context. Upstream error bodies are
discarded and are never included in reports or error output. The report also
intentionally excludes account number, address, and bearer tokens.

Interpretation:

- Non-zero cost fields only in older windows would support a delayed backfill
  theory.
- Non-zero cost fields only for `DAY` or `MONTH` would support an aggregated-only
  theory.
- Non-zero cost fields only when `hasGap` is false would support a gap-gated
  theory.
- Zero cost fields across yesterday, last week, previous month, and closed
  monthly rows with `hasGap: true` was observed in 2026-06. The 2026-10 update
  (issue #30) confirmed the gap-gated reading: populated when `hasGap` is false.

## 2026-12-04 Account Cache Hourly Ranges And Delivery Lag

Probe on one account for issue #43, counting rows per local day only.

- An `interval=HOUR` query for `electricity/cache` and `production/cache` from
  24 November to 31 December returned 24 rows for every day from 24 November
  through 3 December. A range that crosses a month boundary works.
- At 16:10 on 4 December the last day returned was 3 December. Usage arrives
  one day late.
- `contractStartDate` set to 1 January or to 24 November returned the same
  rows.
- Hourly tariffs for 23 to 25 November returned 71 of 72 hours with an all-in
  price, for electricity and gas. The missing hour is the known null on the
  last hour of a requested window.
- Not verified: an hourly range that starts before 1 January. The account has
  no data before 2026, so empty answers for December 2025 prove nothing.
- Not verified: `gas/cache`, because the account has no gas.

## 2026-12-24 Android App 7.31.0 And Tariff Range Probe

App `nl.anwb.energie` 7.31.0 (build `1335`, updated on Google Play on
2026-12-22) was pulled from a phone with `adb` and compared with 7.4.0 (build
`1328`, from a public mirror). Both carry the same signing certificate, use
Expo SDK 57 and ship a Hermes bytecode bundle, read with `hermes-dec`. No
6.30.1 copy was kept, so "new" below means new since 7.4.0 unless stated.
Public tariff endpoints were probed without a token. Authenticated endpoints
were re-probed the same day, see the next section.

### Unchanged for the integration

- Android client ID, Akamai OAuth URLs, `/v1/auth/kraken-token`, the
  account-cache paths and their four query parameters, and both
  `/v2/tarieven` paths are still present.
- `/v1/min-supported-mobile-app-version` returned
  `{"ios":"1355","android":"1335"}`: 7.31.0 is the minimum Android build.

### Login migration to OneWelcome

- 7.31.0 defines a remote feature flag `onewelcome-login`, default `false`,
  with the description "Logs customers in with OneWelcome instead of Akamai.
  Rolled out in batches." In 7.4.0 the same switch was only a developer
  setting.
- OneWelcome issuer: `https://login.anwb.nl/oauth`, client `energie-client`,
  redirect scheme `nl.anwb.energy`, path `authorizationredirect`. Its public
  discovery document lists `/oauth/v1/authorize` and `/oauth/v1/token`.
- Until this test the integration only used the Akamai login
  (`login.anwb.nl/<tenant>/login`), whose discovery document still answered
  on 2026-12-24.
- The app posts a JSON body to `/v1/auth/kraken-token` with `appVersion`,
  `appFingerprint`, `appBuildNumber`, `appLaunchSource`, `platform` and
  `authProvider` (`akamai` or `onewelcome`). The integration sends no body.
- When the flag changes, the app logs the user out to switch provider.
- Login test with a customer account that the app still logs in through
  Akamai (2026-12-24, `scripts/anwb_api_probe.py login-url --provider
  onewelcome`):
    - OneWelcome forwards the login to Akamai through a broker
      (`acr: urn:onewelcome:broker:v1:anwbakamai:default`), so an Akamai
      account can log in before its migration.
    - `energie-client` is a public client with PKCE `S256`. The only accepted
      redirect is `nl.anwb.energy://authorizationredirect` and the only
      accepted scope is `openid` (`offline_access` gives `invalid_scope`).
      Browsers cannot open that redirect and do not show it in the address
      bar; it has to be copied from the developer tools.
    - The token response still contains a refresh token. Access tokens are
      JWTs valid for 60 minutes; the refresh token is opaque and rotates on
      every refresh. Its maximum lifetime is unknown.
    - `/v1/auth/kraken-token` accepts the OneWelcome access token without a
      request body, also after a refresh, and the Kraken token works as usual.
    - The device authorization grant is refused for this client
      (`unauthorized_client`).
- Not verified: whether Akamai tokens keep working for a migrated customer,
  when the rollout ends, and how long a OneWelcome refresh token lives.
- Refreshing the waiting page (`/token-url`) is not a reliable way to see the
  redirect again: it worked once with the probe script and failed in the
  Home Assistant test of 2026-12-24. The developer tools have to be open
  before the login starts, in the same tab.
- The OneWelcome authorization code is short-lived: in the Home Assistant
  test of 2026-12-24 a code pasted after a pause got HTTP 400 from the token
  endpoint (also on a second try with the same code), while a code submitted
  about 24 seconds at most after the login was accepted. The exact lifetime
  is not measured.
- `/v1/auth/kraken-token` answered 401 or 403 to a OneWelcome access token
  used within about a second after it was issued (twice, 2026-12-24); the
  same token was accepted a few minutes later. How long the refusal lasts is
  not measured. The integration retries after 2, 5, 10, 20 and 30 seconds before it
  asks for a new login.
- Design decision: the setup and reauthentication flow offers OneWelcome as
  the main login, because it already works for accounts that are not migrated
  and is the login that stays. The Akamai link is offered next to it while it
  lasts. Both links carry the same `state` and PKCE challenge; the pasted
  address decides which token endpoint gets the code. The config entry stores
  the provider (`login_provider`), because a refresh token only works at the
  login that issued it. Entries without that key are Akamai entries.
- OneWelcome is called without `prompt`; only the request without it was
  tested.

### Endpoints seen in the app

- New in 7.31.0: `/v0/accounts/{nr}/maandbedrag-bounds` (query `maandbedrag`)
  and `/v0/accounts/{nr}/lichtpunten` with `/lichtpunten/feedback` (a
  campaign behind the `lichtpunten` feature flag). No endpoint was removed.
- Present in both versions and missing from the earlier notes:
  `/v0/accounts/{nr}/end-of-netting`, `/v0/accounts/{nr}/balance`,
  `/v0/accounts/{nr}/state-of-account`, `/v0/accounts/{nr}/monthly-payment`,
  `/v1/accounts/{nr}/facturen`, `/v2/accounts/{nr}/invoicing` with
  `/{invoiceId}/pdf` and `/dashboard-summary`,
  `/v3/accounts/{nr}/invoicing/dashboard-summary`, `/v1/auth/refresh-token`
  and `/v1/auth/check-anwb-auth`. `openapi.yaml` lists them under
  `x-anwb-app-endpoints`, with the response fields observed in the
  authenticated re-probe.
- `/v3/accounts/{nr}/tussenstand` is also called with `settlementYear`.
- Net metering: the app switches at `2027-01-01T00:00:00.000+01:00`, the same
  instant as `NET_METERING_END_DATE_STR`. Its texts state that from then on
  there is only an export compensation, without extra export fees. The rate
  itself is not in the app.

### Ranged tariffs: v1, v2 and v3

The app calls the ranged tariffs through `/v1/tarieven/{electricity,gas}` and
the current tariffs through `/v3/tarieven/{electricity,gas}/actueel`. Neither
bundle references `/v2/tarieven/*` (used by the integration up to 1.5.2) or the ranged
`/v3/tarieven/*` outside the endpoint table.

Probe results for identical queries:

| | v1 | v2 | v3 |
|---|---|---|---|
| Response body | same bytes as v2 | same bytes as v1 | same `data` rows |
| `interval` field | yes | yes | no |
| `statistics` (min, max, average) | no | no | yes |
| Used by the app | yes | no | no |
| Used by the integration | no | yes | no |

Behaviour shared by all three versions:

- `interval` accepts `HOUR`, `DAY`, `MONTH` and `YEAR`. `QUARTER` returns
  HTTP 400 ("interval should be one of: HOUR, DAY, MONTH or YEAR"), as does a
  missing `interval`, `startDate` or `endDate`.
- `startDate` and `endDate` are literal instants. A `00:00:00.000Z` start
  returned hourly rows from `01:00+01:00` in December and `02:00+02:00` in
  July. Local-offset values such as `2026-12-20T00:00:00.000+01:00`, which the
  app sends, are accepted. The Amsterdam calendar-day label reading from
  2026-07-23 was not reproduced.
- A bucket has prices only when it lies completely inside the range. A partly
  covered bucket is still returned, with null prices. This explains the
  "last hour is null" rule: with `endDate=...T23:59:59.999` the last hour, day,
  month or year is null, and with the exact boundary (the next midnight) every
  bucket is priced. It also explains the null first day of a `DAY` request
  that starts at `00:00:00.000Z`, which is 01:00 or 02:00 Amsterdam time.
  Checked for all four intervals, including the open current day.
- Multi-day `HOUR` ranges return HTTP 200 (HTTP 500 on 2026-07-23).
- Only the first 200 buckets of a response are priced, for every interval;
  later rows are null. `HOUR` ranges of 9, 61 and 354 days and `DAY` ranges of
  250 and 300 days each returned exactly 200 priced rows. Eight full days of
  `HOUR` (192 buckets) fit in one request.
- v3 `statistics` ignore the null rows.
- Rows for hours that are not published yet are null.

Design implications (superseded the same day, see "Tariff requests since
2026-12-24" below):

- No change is required. The integration's padded requests (one trailing day
  for `HOUR`, one leading and one trailing day for `DAY`, windows of 190 days)
  remain valid under the partial-bucket rule.
- v2 is not called by the current app, so it could be withdrawn without
  affecting the app. v1 returns the same bytes and is the version the app
  depends on.
- Possible simplifications, not implemented: end a request on the exact
  boundary instead of padding a trailing day, and fetch up to eight closed
  days of `HOUR` tariffs in one request instead of one request per day.

## 2026-12-24 Authenticated Re-Probe

Read-only probe of one account (electricity with solar export, no gas,
contract start 1 January 2026), using the Akamai login. Only `GET` requests
and the Kraken token exchange were sent. Endpoints that change account state
(instalment, payment method, cancellation, feedback) were not called. Raw
responses stay in the ignored `.anwb-api-probe/reprobe/` directory.

### Authentication

- The Akamai login, the refresh token and `/v1/auth/kraken-token` still work.
  The ANWB access token is a JWT issued by the Akamai tenant with the Android
  client ID as audience and a lifetime of 3600 s.
- `/v1/auth/kraken-token` returned HTTP 201 with `expiresIn: 3599` without a
  body, with `{"authProvider": "akamai"}` and with
  `{"authProvider": "onewelcome"}`. The body is neither required nor checked
  against the token.
- `/v1/auth/check-anwb-auth` returned `{"success": true}` for the ANWB token
  and HTTP 401 for the Kraken token. Account endpoints returned HTTP 401
  (`AE-102`) for the ANWB token.
- `/v1/tarieven/electricity` returned the same bytes with and without the
  Kraken token.

### Account cache: `hasGap` follows the request, not the data

Controlled test on a closed window (10 to 12 November, Amsterdam time), where
only the boundaries changed:

| `startDate` / `endDate` | `hasGap` | Costs |
|---|---|---|
| local midnight / local midnight | false on all rows | populated |
| local midnight / 1 ms before local midnight | true on all rows | zero |
| local midnight / 1 ms after local midnight | true on all rows | zero |
| local midnight / mid-hour or noon | true on all rows | zero |
| 30 minutes past or noon / local midnight | true on all rows | zero |
| `00:00:00.000Z` / `00:00:00.000Z` (01:00 local) | true on all rows | zero |
| local midnight / any moment in the future | false on all rows | populated |

- The same holds for `DAY` rows and for `production`. For `MONTH`, a range
  that ends 1 ms early flags only the last month; a range that ends on a local
  midnight inside a month is clean.
- `usage` is identical in every variant. `hasGap` is therefore no statement
  about missing meter data.
- A future `endDate` is clamped: the last row ends at the end of the available
  data, which is a local midnight. Data ran through the previous local day.
- With aligned boundaries, `vasteKosten` and `variabeleKosten` are populated
  on `HOUR`, `DAY` and `MONTH` rows, back to the first contract day.
- This supersedes the earlier readings in this document: the zero costs of
  2026-06 were caused by the probe's `T00:00:00.000Z` to `T23:59:59.999Z`
  windows, not by delayed backfill or by the account. The 2026-10 statements
  "populated when `hasGap` is false" and the 2026-10-23 statement "only `HOUR`
  rows carry them" described the effect of the request shape. Since
  2026-12-24 `scripts/anwb_api_probe.py probe` queries its closed windows and
  its tariffs from local midnight to local midnight.
- The integration's requests start on a local month or year start and end
  1 ms before the next local month start, which lies in the future, so they
  are answered without gaps. A request for a closed period that ends 1 ms
  before midnight would be flagged.

Other account-cache facts:

- `interval` accepts `HOUR`, `DAY` and `MONTH`. `YEAR` and `QUARTER` return
  HTTP 400 `INTERVAL_INVALID_VALUE`. `interval` and `contractStartDate` are
  required.
- No row limit: a full-year `HOUR` request returned 8568 rows in one response.
- `contractStartDate` after the requested range returns zero rows. A value
  years before the contract start changes nothing.
- Local-offset timestamps (`2026-12-22T00:00:00.000+01:00`) are accepted.
- An hourly range that starts before 1 January returned rows from the contract
  start only. The account has no earlier contract, so ranges across a year
  boundary with data on both sides remain unverified.
- `gas/cache` returned HTTP 200, `unit: m3` and no rows.

### Account cache costs compared with Kraken

Aligned `MONTH` rows for 2026 next to the Kraken `DAY_INTERVAL` statistics
summed per month. Amounts are euro including VAT.

- Import, variable: equal in every month. `dynamischeKosten` is
  `SUPPLIER_DYNAMIC_COST`, `inkoopKosten` is `SUPPLIER_PURCHASING_COST`, and
  `energieBelasting1 + energieBelasting2` is `ENERGY_TAX_STEP_1`. The cache
  splits energy tax into bands; Kraken reports one label.
- Import, fixed: `verminderingEnergieBelasting` equals `ENERGY_TAX_REDUCTION`
  and `netbeheerKosten` matches `GRID_FEE` within a few cents. The cache books
  `abonnementsKosten` as a flat 8.50 per month, Kraken spreads
  `SUPPLIER_FIXED_COST` per day (7.83 to 8.68). Over the year the totals are
  equal.
- Export: both agree on kWh and on the market value (`dynamischeKosten`
  equals `GENERATION_SUPPLIER_DYNAMIC_COST`). They differ on the netting
  refund. The cache multiplies every exported kWh by purchasing costs and
  energy tax. Kraken books the refund on the imported kWh of the month. Over
  2026 the cache credit was 38.54 euro larger than Kraken's, which is the
  refund rate of 0.1288 euro/kWh on the 299 kWh exported beyond the yearly
  import.
- Kraken labels are unchanged: the nine labels listed in the 2026-10
  sections. The refund kWh equalled the monthly import in all twelve months,
  including October to December when import exceeded export. Yearly export
  still exceeds yearly import on this account, so the other case stays
  unverified.

### Account endpoints from the app

Field lists are in `openapi.yaml` under `x-anwb-app-endpoints`. Notes:

- `/v0/accounts` and `/v0/accounts/{nr}` return the account number, address,
  `products` (electricity and gas booleans), `hasSmartMeter`, `maandbedrag`,
  `status`, `contractType` and `validFrom`, the contract start that the app
  passes as `contractStartDate`.
- `/v3/accounts/{nr}/tussenstand` needs `maandbedrag` and `contractStartDate`.
  `settlementYear` is optional: omitted or `2026` gave the 2026 overview,
  `2027` gave `status: PENDING` with null values. The response holds the
  instalment bounds, a predicted annual bill and twelve months of `expected`
  and `actual`. `actual` equals the aligned cache import total plus the cache
  production total, so it assumes full netting of every exported kWh.
- `/v0/accounts/{nr}/maandbedrag-bounds` returns `current`, `lowerBound` and
  `upperBound`. Its bounds differ from those in `tussenstand`.
- `/v0/accounts/{nr}/end-of-netting` returns a marketing estimate of the
  yearly impact of the end of net metering (a text range in euro) and a
  competitor price. It holds no tariff or rate for 2027.
- Invoices: `/v2/accounts/{nr}/invoicing` (`state`, `amount`, `openAmount` in
  euro), `/v1/accounts/{nr}/facturen` (pre-signed PDF links that expire within
  about an hour) and legacy `/v0/accounts/{nr}/bills` (`grossAmount` in cents).
  `/v0/accounts/{nr}/payments` still returns HTTP 500 (`AE-103`).
- `/v0/accounts/{nr}/lichtpunten` is a year-in-review campaign with display
  strings. `/v1/anwb-energy-app-notification` is public and returned `[]`.

### Design implications

- No change is required for the current release.
- The account cache can serve provider-calculated import costs per hour, day
  and month when requests are aligned to local midnight, without Kraken
  GraphQL. Its export credit is not the booked amount.
- `hasGap: true` should be read as "request not aligned", and the fallback in
  `sum_account_cache_fixed_costs` as a guard against misaligned requests.
- Nothing in the app or the API reveals the export compensation that applies
  from 1 January 2027. Re-run the cache and Kraken comparison after that date.

## Tariff requests since 2026-12-24

The integration's requests were changed to the behaviour verified above. This
supersedes the v2 endpoint, the padded days, the 190-day overlapping windows,
the one request per day and the "not implemented" simplifications.

- `/v1/tarieven/{electricity,gas}`, the version the app calls.
- `startDate` and `endDate` are exact instants formatted
  `YYYY-MM-DDTHH:MM:SS.000Z`.
- `HOUR`: from Home Assistant local midnight of the first day to local midnight
  after the last day, rounded outward to whole UTC hours. At most 8 days per
  request, shared by all days in that window during one refresh.
- `DAY`: from Europe/Amsterdam midnight of the day before the first missing date
  to Amsterdam midnight after the day following the last one, in
  non-overlapping windows of at most 200 days.
- A failed shared `HOUR` request affects every day in its window until the next
  refresh. Cached tariffs stay in use.

## Account endpoints used by the integration

Since 2026-12-24 the consumption refresh (every 6 hours) also sends, with the
Kraken token:

1. `GET /v0/accounts/{nr}/state-of-account`, for `lastReadingReceivedAt`.
2. `GET /v0/accounts/{nr}`, for `maandbedrag` and `validFrom`.
3. `GET /v3/accounts/{nr}/tussenstand` with `maandbedrag` and
   `contractStartDate` (the UTC form of `validFrom`), without `settlementYear`.

`annualBill.prediction` is exposed unchanged. Its sign is unverified: on the one
probed account the positive value matched a refund to the customer (instalments
paid minus net cost). These requests are optional and never fail the refresh.
A refused token (401 or 403) counts as an ordinary failure, without a token
refresh, because the usage requests of the same refresh have just proven the
token. After a failure the earlier meter reading time is kept. The earlier
`tussenstand` values are kept only while their `annualBill.date` lies ahead;
after that date, or when there is none, they are unknown.

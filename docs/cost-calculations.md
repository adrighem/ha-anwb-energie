# Calculating total energy costs

The integration exposes estimated variable usage costs and export values. A
clean installation does not create combined total-cost entities because the
ANWB API does not reliably provide account-specific fixed charges.

Use the entities below together with the fixed charges from your own contract
or invoice to create account-specific totals. These calculations are intended
for overview cards. Do not use them as Energy Dashboard inputs.

## Provider cost statistics for electricity

When available, electricity costs come from ANWB's daily cost statistics: the
Kraken `measurements` query with `DAY_INTERVAL` readings, which the ANWB app
uses as well. Each day lists its cost lines in euro cents including VAT:

- `CONSUMPTION_COST` lines are variable costs: market price, purchasing costs
  and energy tax for import, and the export value for generation. Under net
  metering (saldering), Kraken also books an energy-tax and purchasing refund
  on generation. Observed refund kWh equalled the month's import, not the
  smaller of import and export (see `docs/api-observations.md`).
- `STANDING_CHARGE_COST` lines are the daily fixed delivery charge, grid fee
  and energy-tax reduction.

The integration uses these statistics only when every closed day of the year is
covered and the usage matches the account-cache `MONTH` rows for closed months
and the `HOUR` rows for covered days of the current month. Hours after the last
covered day, usually today, use the hourly tariff calculation below. If the
statistics are missing, rejected or temporarily unavailable, the last complete
statistics of the same year are reused, or the calculation below is used.

The `cost_source` attribute shows `kraken_statistics` or `calculated`. Gas
always uses the calculation below.

These statistics price every hour, book net metering as a refund against
import kWh, include the account's real fixed charges, and switch export to
market prices on 1 January 2027 by themselves.

## Fixed charges reported by ANWB

The fixed-charge and combined-total entities that existing installations still
have use only figures from ANWB:

1. electricity: the `STANDING_CHARGE_COST` lines above, else the account-cache
   `vasteKosten` of the current month;
2. gas: the account-cache `vasteKosten` of the current month.

Without such a figure the fixed charge is unknown, and so is every total that
includes it: the entities are unavailable and `fixed_cost_source` is
`unavailable`. No built-in amount replaces it. Grid fees depend on the grid
operator, and ANWB does not publish every fee in advance. Use your own contract
amounts as described below.

## Export credit, market value and dashboard statistic

Three different export numbers exist. They answer different questions and are
not expected to match.

- Estimated electricity export credit (month or year to date): what ANWB books
  for export. With Kraken statistics it is the market value plus the
  net-metering refund, plus days not yet booked at the all-in price. Without
  Kraken it is the calculated value. Attributes: `cost_source`,
  `export_price_basis` and, only when booked from Kraken and available,
  `booked_market_value`, `booked_net_metering_refund`, `booked_other`,
  `unbooked_kwh` and `unbooked_credit`. The four euro attributes add up to
  the state within rounding. A booked component is unknown (`null`) when
  Kraken does not split it.
- `export_price_basis` tells how calculated and not yet booked kWh are
  priced: `all_in` before 1 January 2027, `market` from then on.
- Estimated electricity export market value (month or year to date): only the
  market part. With Kraken it is the booked
  `GENERATION_SUPPLIER_DYNAMIC_COST` plus not yet booked kWh at the hourly
  market price. Without Kraken it is export kWh times the hourly market price
  for the current month and times the daily average market price for closed
  months. That year-to-date value may overstate the market value, because
  solar export peaks in hours with low prices. When a Kraken export day has
  variable costs but no `GENERATION_SUPPLIER_DYNAMIC_COST` line, or Kraken
  rejects the `label` field, the market value of the affected period is
  unavailable while the credit stays available.
- Energy Dashboard export cost statistic: hourly export kWh times the all-in
  price. It is unchanged and differs from the credit sensor by design,
  potentially by a lot before 2027, because the provider's refund follows
  import kWh and is booked per month.

Synthetic example for one month with 100 kWh import and 40 kWh export, a
0.05 EUR/kWh average market price, a 0.20 EUR/kWh all-in price and a 0.13
EUR/kWh refund rate:

| Number | Calculation | Result |
| --- | --- | --- |
| Market value | 40 x 0.05 | EUR 2.00 |
| Net-metering refund | 100 x 0.13 (refund kWh = import) | EUR 13.00 |
| Export credit | 2.00 + 13.00 | EUR 15.00 |
| Dashboard export cost | 40 x 0.20 | EUR 8.00 |

A credit far above any per-kWh price (for example EUR 9.07 for 2.55 kWh in
issue #29) is real provider accounting: the refund is tied to import kWh, not
to the few exported kWh.

### Why the export credit differs from the ANWB app

Import costs match the ANWB app per month. The export credit does not, for
contracts with net metering (saldering, until 1 January 2027):

- Both pay the market value of every exported kWh.
- The net-metering part (energy tax plus purchasing fee, about € 0.13 per kWh
  in 2026) is paid by the app per exported kWh, in the month of export. ANWB's
  billing figures, which this integration uses, pay it per imported kWh, in
  the month of import.
- Per month the two therefore differ by about (import kWh minus export kWh)
  times that amount: the integration shows a higher credit in months with
  more import than export, typically winter, and a lower one in summer.
- Over a year the totals are equal when import is at least as large as
  export. With more export than import, the app also pays the net-metering
  part on the surplus, which billing values at market price only. The app
  marks its figure as an estimate until the annual settlement.

Checked against one account for all months of 2026: import identical, export
credit differing exactly by this rule. From 1 January 2027 net metering ends
and both show the market value.

### When net metering ends

The export statistic and the calculated export values apply all-in tariffs to
exported kWh through 31 December 2026. Starting 1 January 2027, when the Dutch
net-metering scheme ([salderingsregeling][net-metering]) ends, export
calculations switch to the bare market price (`marktprijs`).

Historical recorder statistics created before upgrading retain the calculation
applied at insertion time and are not retroactively rewritten.

## What the integration calculates

For each non-zero usage interval, the integration requires a matching ANWB
all-in tariff. Prices returned by the API are in cents per unit:

```text
electricity import cost = sum(import kWh × all-in cents/kWh ÷ 100)
electricity export value = sum(export kWh × all-in cents/kWh ÷ 100)
gas usage cost = sum(gas m³ × all-in cents/m³ ÷ 100)
```

Month-to-date estimates match `HOUR` usage to `HOUR` tariffs. Complete tariff
sets for closed local days come from the persisted integration-local tariff
cache, while the current day remains refreshable. Year-to-date estimates
combine:

- the current-month `HOUR` calculation used by the month-to-date entities; and
- `DAY` usage and individually persisted finite `DAY` tariffs for completed
  prior months.

January has no completed prior month, so its year-to-date estimate is
`HOUR`-only.

The daily historical calculation keeps API traffic bounded, but it makes the
year-to-date values estimates rather than provider-billed amounts. The current
month remains calculated at hourly granularity. Before publishing an estimate,
the integration checks the current-month hourly usage sum when its monthly row
is available. It also checks that combined daily usage for all completed prior
months matches the combined authoritative monthly usage.

The persisted integration-local tariff cache is restart-safe and shared by the
pricing and consumption coordinators. It stores only finite values from public
tariff responses, never ANWB account-cache usage or credentials. Failed, empty,
or partial responses leave valid cached tariffs intact and the affected period
retryable. They do not relax the requirement for complete tariff coverage.

The English display names of the clean-install entities are:

| Period | Electricity import | Electricity export | Gas |
| --- | --- | --- | --- |
| Month to date | `Estimated electricity import usage cost month to date` | `Estimated electricity export credit month to date` | `Estimated gas usage cost month to date` |
| Year to date | `Estimated electricity import usage cost year to date` | `Estimated electricity export credit year to date` | `Estimated gas usage cost year to date` |

Home Assistant may localize the generated `sensor.*` entity IDs. Find the exact
IDs for your installation under **Settings → Devices & services → Entities**
before copying the examples below.

## Total-cost formulas

For either month to date or year to date:

```text
electricity total = electricity import cost
                  - electricity export value
                  + net electricity fixed charges

gas total = gas usage cost + net gas fixed charges
```

Credits and tax reductions must use negative values. Do not add variable taxes
or markups again: they are already included in the all-in tariffs used by the
integration.

Variable costs stop at the latest available metered interval. The month-to-date
fixed-charge example accrues the full current calendar day's share, so that
component may extend beyond the last metered interval. Neither calculation
forecasts usage or prices for the rest of the month or year.

### Fixed charges month to date

Use the signed net fixed amount from your own contract. It may include fixed
delivery charges, grid-operator charges, and an electricity energy-tax
reduction.

If the contract gives a full-month amount and was active for the entire month:

```text
fixed charges month to date
  = net fixed charges for the full month
  × current calendar day
  ÷ number of days in the month
```

If charges are quoted per day, multiply the signed net daily rate by the number
of active contract days instead. Use active days as well when a contract starts,
ends, or changes rate partway through a month.

### Fixed charges year to date

Rates and contracts can change during a year, so do not multiply the current
month's rate by the elapsed part of the year. Calculate each rate period
separately:

```text
fixed charges year to date
  = sum(net daily fixed rate × active days for each rate period)
```

If only monthly rates are available, prorate each affected month by its active
days and then add the results. The number entered in the year-to-date helper
below should be this signed accrued total.

## Create totals with Home Assistant helpers

Home Assistant has no dedicated helper for subtraction combined with
availability handling, so Template Helpers are appropriate here. Create them
through the UI rather than adding YAML to `configuration.yaml`.

### 1. Create fixed-charge Number helpers

Go to **Settings → Devices & services → Helpers → Create helper → Number**.
Create the helpers you need:

- `Electricity net fixed charges current month`
- `Gas net fixed charges current month`
- `Electricity net fixed charges year to date`
- `Gas net fixed charges year to date`

Use `€` as the unit, a step of `0.01`, and allow a sufficiently low negative
minimum for electricity tax reductions. Enter full-month signed amounts in the
current-month helpers and already-accrued signed amounts in the year-to-date
helpers.

The generated `input_number.*` IDs may differ from those in the examples.

### 2. Create month-to-date Template Helpers

Go to **Settings → Devices & services → Helpers → Create helper → Template**,
choose **Sensor**, and create the helpers below. Use the **Monetary** device
class and `€` as the unit. Leave the state class unset; these overview helpers
reset and should not be used in the Energy Dashboard.

Replace every example entity ID with the actual ID from your installation.

#### Electricity total month to date

Availability template:

```jinja
{{ is_number(states('sensor.replace_with_electricity_import_cost_mtd'))
   and is_number(states('sensor.replace_with_electricity_export_value_mtd'))
   and is_number(states(
     'input_number.electricity_net_fixed_charges_current_month'
   )) }}
```

State template:

```jinja
{% set month_start = now().replace(
  day=1, hour=0, minute=0, second=0, microsecond=0
) %}
{% set next_month = (
  month_start.replace(year=month_start.year + 1, month=1)
  if month_start.month == 12
  else month_start.replace(month=month_start.month + 1)
) %}
{% set days_in_month = (next_month - month_start).days %}
{% set fixed_month = states(
  'input_number.electricity_net_fixed_charges_current_month'
) | float %}
{% set fixed_to_date = fixed_month * now().day / days_in_month %}
{{ (
  states('sensor.replace_with_electricity_import_cost_mtd') | float
  - states('sensor.replace_with_electricity_export_value_mtd') | float
  + fixed_to_date
) | round(2) }}
```

#### Gas total month to date

Availability template:

```jinja
{{ is_number(states('sensor.replace_with_gas_usage_cost_mtd'))
   and is_number(states(
     'input_number.gas_net_fixed_charges_current_month'
   )) }}
```

State template:

```jinja
{% set month_start = now().replace(
  day=1, hour=0, minute=0, second=0, microsecond=0
) %}
{% set next_month = (
  month_start.replace(year=month_start.year + 1, month=1)
  if month_start.month == 12
  else month_start.replace(month=month_start.month + 1)
) %}
{% set days_in_month = (next_month - month_start).days %}
{% set fixed_month = states(
  'input_number.gas_net_fixed_charges_current_month'
) | float %}
{% set fixed_to_date = fixed_month * now().day / days_in_month %}
{{ (
  states('sensor.replace_with_gas_usage_cost_mtd') | float
  + fixed_to_date
) | round(2) }}
```

### 3. Create year-to-date Template Helpers

Create two more Template Sensor helpers with the **Monetary** device class and
`€` as the unit.

#### Electricity total year to date

Availability template:

```jinja
{{ is_number(states('sensor.replace_with_electricity_import_cost_ytd'))
   and is_number(states('sensor.replace_with_electricity_export_value_ytd'))
   and is_number(states(
     'input_number.electricity_net_fixed_charges_year_to_date'
   )) }}
```

State template:

```jinja
{% set import_cost = states(
  'sensor.replace_with_electricity_import_cost_ytd'
) | float %}
{% set export_value = states(
  'sensor.replace_with_electricity_export_value_ytd'
) | float %}
{% set fixed_to_date = states(
  'input_number.electricity_net_fixed_charges_year_to_date'
) | float %}
{{ (import_cost - export_value + fixed_to_date) | round(2) }}
```

#### Gas total year to date

Availability template:

```jinja
{{ is_number(states('sensor.replace_with_gas_usage_cost_ytd'))
   and is_number(states(
     'input_number.gas_net_fixed_charges_year_to_date'
   )) }}
```

State template:

```jinja
{% set usage_cost = states(
  'sensor.replace_with_gas_usage_cost_ytd'
) | float %}
{% set fixed_to_date = states(
  'input_number.gas_net_fixed_charges_year_to_date'
) | float %}
{{ (usage_cost + fixed_to_date) | round(2) }}
```

## Limitations

- Every non-zero usage interval must have a finite matching tariff. If coverage
  is incomplete, the source cost entity and the Template Helper are
  unavailable instead of treating the missing tariff as €0.
- Zero and negative tariffs are valid.
- Home Assistant is assumed to run in the `Europe/Amsterdam` time zone. ANWB's
  account cache returns cost figures only for requests aligned to Amsterdam
  midnight. In other time zones it returns none, so the fixed and total cost
  sensors depend on Kraken's cost statistics alone and are otherwise
  unavailable. Kraken provides these for electricity only, so the gas fixed
  and total cost sensors stay unavailable.
- Calculated export value uses the electricity all-in tariff until 2027. Under
  annual saldering it is not the final compensation on the provider's annual
  settlement. Provider statistics book the net-metering refund per month
  against import kWh, which is closer to what ANWB shows but may still change
  in the annual settlement. Accounts with yearly import above export are
  unverified.
- The export credit and the Energy Dashboard export cost differ by design, see
  above.
- Do not clamp a negative export value to zero. Subtracting a negative value
  correctly increases the estimated net electricity cost.
- Persisted `DAY` tariffs make the completed-month part of a year-to-date value
  less precise than an hourly weighted calculation.
- Hourly calculations match timestamps directly; daylight-saving days may have
  23 or 25 intervals.
- API and meter data can lag, so "to date" means through the latest available
  metered interval.
- Fixed charges, tax reductions, contract dates, and rate changes must come
  from your own account documents.
- The visible source entities are rounded to cents. A helper based on those
  states can differ slightly from calculations that retain full internal
  precision.

[net-metering]: https://www.rijksoverheid.nl/themas/klimaat-milieu-en-natuur/energie-thuis/salderingsregeling

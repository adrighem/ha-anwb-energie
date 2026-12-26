# Entities and statistics

Reference for every sensor and long-term statistic the integration creates.
For setup, see the [README](../README.md).

The names below are the English display names. Home Assistant may translate
them and may generate localized `sensor.*` entity IDs. Find the exact IDs for
your installation under **Settings** > **Devices & services** > **Entities**.

All sensors are read-only. Usage and cost sensors refresh every 6 hours, price
sensors every 30 minutes.

## Electricity

| Entity | Unit | Description |
| --- | --- | --- |
| `Electricity import month to date` | kWh | Imported electricity in the current calendar month. |
| `Electricity export month to date` | kWh | Exported electricity in the current calendar month. |
| `Electricity import year to date` | kWh | Imported electricity in the current calendar year. |
| `Electricity export year to date` | kWh | Exported electricity in the current calendar year. |
| `Estimated electricity import usage cost month to date` | € | Variable import cost estimated from hourly usage and all-in tariffs. |
| `Estimated electricity export credit month to date` | € | Export credit as ANWB books it, including the net-metering refund, plus unbooked days at all-in prices. Falls back to hourly export times all-in tariffs. |
| `Estimated electricity export market value month to date` | € | Market part of the export credit: booked market value plus unbooked days at hourly market prices. |
| `Estimated electricity import usage cost year to date` | € | Estimated variable import cost for the current year. |
| `Estimated electricity export credit year to date` | € | Estimated export credit for the current year. |
| `Estimated electricity export market value year to date` | € | Estimated export market value for the current year. |
| `Electricity current all-in price` | €/kWh | Current all-in tariff. The `prices` attribute contains available schedules. |
| `Electricity current bare market price` | €/kWh | Current bare market price without the other all-in components. |

An all-in price is the price per unit including taxes and ANWB's purchasing
fee. The bare market price is the hourly market price without those.

The cost and credit sensors carry attributes that explain where a value comes
from:

| Attribute | On | Meaning |
| --- | --- | --- |
| `cost_source` | Cost and credit sensors | `kraken_statistics` when the value comes from ANWB's own daily cost statistics, `calculated` when the integration multiplied usage by tariffs. |
| `export_price_basis` | Export credit sensors | How calculated and not yet booked export kWh are priced: `all_in` before 1 January 2027, `market` from then on. |
| `booked_market_value`, `booked_net_metering_refund`, `booked_other`, `unbooked_credit` | Export credit sensors | Parts of the credit in euro. Present when the credit comes from ANWB's statistics. They add up to the state. |
| `unbooked_kwh` | Export credit sensors | Export that ANWB has not booked yet. |

How these values are calculated, and why the export credit differs from the
ANWB app, is described in [cost-calculations.md](cost-calculations.md).

## Gas

Gas entities are created only when current-month or year-to-date account data
indicates that the account has gas. They are added automatically if gas is
detected later.

| Entity | Unit | Description |
| --- | --- | --- |
| `Gas usage month to date` | m³ | Gas usage in the current calendar month. |
| `Gas usage year to date` | m³ | Gas usage in the current calendar year. |
| `Estimated gas usage cost month to date` | € | Variable gas cost estimated from usage and matching all-in tariffs. |
| `Estimated gas usage cost year to date` | € | Estimated variable gas cost for the current year. |
| `Gas current all-in price` | €/m³ | Current all-in gas tariff. The `prices` attribute contains available schedules. |

ANWB does not expose an explicit gas-contract flag through the data used by the
integration. Gas availability is inferred from account data and revalidated at
the start of a new year. Temporary API gaps do not remove registered entities.

## Account

| Entity | Unit | Description |
| --- | --- | --- |
| `Last meter reading received` | time | When ANWB last received a reading from your meter. Diagnostic entity. |
| `Predicted annual settlement` | € | ANWB's projection for the annual bill, unchanged. Attributes: `settlement_date`, `settlement_status`, `remaining_billing_months`, `monthly_instalment`, `proposed_monthly_instalment` and `sign_convention`. |

Both values come straight from ANWB and are not estimates made by the
integration. The sign of the predicted settlement is not documented by ANWB and
not verified: on the one account checked, a positive value matched a refund to
the customer (instalments paid minus net cost). Compare it with the ANWB app
before you build an automation on it. While ANWB reports the status `PENDING`,
the state is unknown. If ANWB does not answer or refuses the request, the
integration logs a warning and updates everything else as usual. It keeps the
earlier meter reading time, and keeps the earlier settlement values only until
their settlement date has passed.

## Long-term statistics

The integration imports separate hourly statistics for:

- electricity import and export usage;
- estimated electricity import cost and export credit; and
- gas usage and estimated gas cost, when applicable.

Their display names start with `ANWB Account <account number>`, followed by
`Import Usage`, `Import Cost`, `Export Usage`, `Export Cost`, `Gas Usage` or
`Gas Cost`. Raw statistic IDs start with `anwb_energie_account:` and can be
found under **Developer tools** > **Statistics**. These are the statistics to
select in the Energy dashboard, see the
[README](../README.md#energy-dashboard).

On first installation, hourly statistics are backfilled for the current
calendar month and the last seven days of the previous month. Older periods
are not rebuilt automatically. Daily, monthly, and yearly views in Home
Assistant are aggregates of those hourly statistics.

ANWB publishes a day's usage the day after, so the last day of a month arrives
after the new month has started. The hourly usage query therefore also covers
the last seven days of the previous month. Those hours are added to the
statistics only; month-to-date sensors still count the current month. For
December this is a separate request during the first seven days of January,
because it is not yet confirmed that ANWB answers a query across 1 January.
If that request fails, only those December hours are missing.

If the statistics are not visible immediately, allow the initial ANWB refresh
and one Recorder statistics cycle to complete. Also confirm that Recorder is
not configured to exclude the integration's sensors.

### Negative value on the first day of a month

The cumulative `sum` of each statistic continues from the last stored hour,
also after a gap. Versions up to 1.5.1 skipped the last day of each month and
restarted `sum` at 0 on the 1st, which shows as a large negative value on that
day. After an update, the integration adds the missing day and corrects the
later `sum` values, provided the update happens in the month right after the
gap, or in the first seven days of January for 31 December. Cost statistics
for an added day need its tariff, and follow once ANWB returns it. Older gaps
are not rebuilt; a remaining negative value can be corrected with
**Developer tools** > **Statistics** > **Adjust sum**.

## Upgrades and legacy entities

Installations that started on an older version may have entities that a clean
installation does not create.

Renamed in UI: the `Estimated electricity export value` sensors are now named
`Estimated electricity export credit`. Entity IDs and unique IDs are unchanged
on existing installations. Dashboards or automations that match friendly names
may need updating.

Older names such as `Yearly import usage`, `Monthly import usage`, and
`Current electricity price` are compatibility aliases. Clean installations do
not create them. User-enabled or user-managed aliases remain available so
existing dashboards and automations continue to work. Untouched aliases that
were still disabled by the integration are removed.

Fixed-charge and combined-total entities are also compatibility-only. Their
fixed charges come only from ANWB: the daily cost statistics first, then the
account cache. When neither reports them, the fixed-charge and combined-total
entities are unavailable instead of showing a guess or a partial sum. There are
no built-in default amounts, because grid fees differ per grid operator and
ANWB does not publish every fee in advance. This can happen on the first day of
a month, before any usage has arrived, when the cost statistics are also
unavailable. The `fixed_cost_source` attribute reports `kraken_statistics` or
`account_cache`; diagnostics show `unavailable` when there is no figure.

To build totals with the fixed charges from your own contract, see
[cost-calculations.md](cost-calculations.md).

Review dashboards, automations, and history before removing a legacy entity.

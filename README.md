<p align="center">
  <img
    src="icon.svg"
    width="150"
    alt="ANWB Energie Account integration icon"
  >
</p>

# ANWB Energie Account for Home Assistant

An unofficial Home Assistant custom integration for Dutch ANWB Energie
customers. It imports electricity and gas usage, exposes dynamic tariffs, and
calculates tariff-based cost estimates for dashboards and long-term statistics.

This project is not affiliated with or supported by ANWB. It depends on ANWB's
cloud services and undocumented account APIs, which may change without notice.

[Releases](https://github.com/adrighem/ha-anwb-energie/releases) |
[Changelog](CHANGELOG.md) |
[Issues](https://github.com/adrighem/ha-anwb-energie/issues) |
[GPL-3.0 license](LICENSE)

## What it provides

- Electricity import and export totals for the current month and year.
- Gas totals for the current month and year when a gas contract is detected.
- Estimated variable usage costs and export values based on matching tariffs.
- Current all-in electricity and gas prices, plus the bare electricity market
  price.
- Price schedules for today and, when ANWB publishes them, tomorrow.
- Imported hourly usage and cost statistics for the Energy dashboard.
- English and Dutch entity translations.
- Redacted diagnostics for troubleshooting.

The integration is read-only. It provides sensors and statistics, but no
control actions.

## Requirements and scope

- Home Assistant 2026.3.0 or newer.
- An active ANWB Energie account.
- Internet access from Home Assistant and browser access to the ANWB login page.
- One ANWB account per Home Assistant instance.
- Home Assistant running in the `Europe/Amsterdam` time zone is assumed. ANWB's
  account cache returns cost figures only for requests aligned to Amsterdam
  midnight. In other time zones it returns none, so the fixed and total cost
  sensors depend on Kraken's cost statistics alone and are otherwise
  unavailable. Kraken provides these for electricity only, so the gas fixed and
  total cost sensors stay unavailable.

If an ANWB login has multiple active energy accounts, the integration currently
uses the first account returned by ANWB. There is no account selector.

## Installation

### HACS

[![Open your Home Assistant instance and open this repository in HACS.][hacs-badge]][hacs-link]

This integration is included in the default HACS repository list.

1. Open the link above, or open HACS and search for **ANWB Energie Account**.
2. Open the repository and select **Download**.
3. Select the latest version.
4. Restart Home Assistant.

### Manual installation

1. Download the source archive for the
   [latest release](https://github.com/adrighem/ha-anwb-energie/releases/latest).
2. Copy `custom_components/anwb_energie_account` into the
   `/config/custom_components` directory on your Home Assistant instance.
3. Confirm that
   `/config/custom_components/anwb_energie_account/manifest.json` exists.
4. Restart Home Assistant.

Manual installations do not receive update notifications from HACS.

## Configuration

1. Go to **Settings** > **Devices & services**.
2. Select **Add integration** and search for **ANWB Energie Account**.
3. ANWB ends the login on an address that only its app can open, so the
   address has to be copied from the browser's developer tools. Open them
   before signing in: open a new browser tab on a computer, press F12 and
   choose the **Network** tab.
4. Right-click the login link in the setup form, copy its address and open it
   in that tab.
5. Sign in on the ANWB page. The page then keeps saying "We zijn je gegevens
   aan het controleren". This is expected. A pop-up about opening an
   application may appear; close it.
6. In the Network list, right-click the red line that starts with
   `authorizationredirect` and choose **Copy** > **Copy URL**.
7. Paste the address into the original Home Assistant setup form and submit
   straight away. The address stops working shortly after signing in.

Pasted the address from the address bar instead? The form recognises it and
shows the steps again. The login then has to be done once more, because the
developer tools only record the address while they are open.

The form also links to the old ANWB login. That one ends on a blank or error
page whose address can be copied straight from the address bar, which helps
on a phone or tablet. ANWB is replacing it with the login above, so it may
stop working without notice. An existing installation keeps the login it was
set up with until Home Assistant asks to sign in again.

> **Security:** The copied address contains a short-lived authorization code and
> login transaction data. Paste it only into the active Home Assistant setup
> form. Never share it in an issue, log, screenshot, or message. If setup is
> interrupted, start a new flow instead of reusing the URL.

Configuration is UI-only. No YAML or separate API credentials are required.

## Data updates

| Data | Refresh behavior |
| --- | --- |
| Account usage | Polled every 6 hours from ANWB's account cache. It is not real-time meter data. |
| Tariffs | Checked every 30 minutes. The current-price sensor advances from the cached schedule on each hour. |
| Tomorrow's electricity tariffs | Requested after 13:00 local time and exposed when ANWB has published a complete schedule. |
| Tomorrow's gas tariffs | Requested after 06:00 local time and exposed when ANWB has published a complete schedule. |
| Last meter reading and predicted settlement | Polled every 6 hours together with the account usage. |

The integration retains complete public tariffs for closed periods so restarts
and temporary API failures do not force the same tariff data to be fetched
again.

## Entities

The names below are the English display names. Home Assistant may translate
them and may generate localized `sensor.*` entity IDs. Find the exact IDs for
your installation under **Settings** > **Devices & services** > **Entities**.

### Electricity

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

### Gas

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

### Account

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

### Long-term statistics

The integration imports separate hourly statistics for:

- electricity import and export usage;
- estimated electricity import cost and export credit; and
- gas usage and estimated gas cost, when applicable.

Their display names start with `ANWB Account <account number>`. Raw statistic
IDs start with `anwb_energie_account:` and can be found under
**Developer tools** > **Statistics**.

On first installation, hourly statistics are backfilled for the current
calendar month and the last seven days of the previous month. Older periods
are not rebuilt automatically. Daily, monthly, and
yearly views in Home Assistant are aggregates of those hourly statistics.

ANWB publishes a day's usage the day after, so the last day of a month arrives
after the new month has started. The hourly usage query therefore also covers
the last seven days of the previous month. Those hours are added to the
statistics only; month-to-date sensors still count the current month. For
December this is a separate request during the first seven days of January,
because it is not yet confirmed that ANWB answers a query across 1 January.
If that request fails, only those December hours are missing.

The cumulative `sum` of each statistic continues from the last stored hour,
also after a gap. Versions up to 1.5.1 skipped the last day of each month and
restarted `sum` at 0 on the 1st, which shows as a large negative value on that
day. After an update, the integration adds the missing day and corrects the
later `sum` values, provided the update happens in the month right after the
gap, or in the first seven days of January for 31 December. Cost statistics for an added day need its tariff, and follow once ANWB
returns it. Older gaps are not rebuilt; a remaining negative value can be
corrected with **Developer tools** > **Statistics** > **Adjust sum**.

If the statistics are not visible immediately, allow the initial ANWB refresh
and one Recorder statistics cycle to complete. Also confirm that Recorder is
not configured to exclude the integration's sensors.

## Energy dashboard

Go to **Settings** > **Dashboards** > **Energy**. Use the imported ANWB
statistics so hourly usage and its matching tariff stay aligned.

### Electricity grid

| Energy setting | Select |
| --- | --- |
| Grid consumption | `ANWB Account <account number> Import Usage` |
| Grid consumption cost | Select **Use an entity tracking total costs**, then `ANWB Account <account number> Import Cost` |
| Return to grid | `ANWB Account <account number> Export Usage` |
| Return compensation | Select **Use an entity tracking total costs**, then `ANWB Account <account number> Export Cost`, only if you accept the export estimate described below |

### Gas source

| Energy setting | Select |
| --- | --- |
| Gas consumption | `ANWB Account <account number> Gas Usage` |
| Gas cost | Select **Use an entity tracking total costs**, then `ANWB Account <account number> Gas Cost` |

Do not use **Use an entity with current price** with the ANWB usage entities.
Usage arrives in six-hour batches, so Home Assistant would apply one current
price to a multi-hour usage change. The imported cost statistics instead match
each usage interval to its tariff.

Do not select month-to-date or year-to-date overview sensors as substitutes for
the imported hourly statistics. Those sensors are intended for entity cards,
automations, and summary dashboards.

### Export compensation

The integration's export statistic and export-value entities apply all-in
tariffs to exported kWh through 31 December 2026. Starting 1 January 2027,
when the Dutch net-metering scheme ([salderingsregeling][net-metering]) ends,
export calculations switch to the bare market price (`marktprijs`).
Export credit sensors expose the basis for calculated and not yet booked
export kWh in the `export_price_basis` attribute (`all_in` before 2027,
`market` from 2027). The `cost_source` attribute tells whether the credit
itself comes from ANWB's statistics.

Historical recorder statistics created before upgrading retain the calculation
applied at insertion time and are not retroactively rewritten.

## Cost estimates

All cost entities and imported cost statistics are estimates. They are not
amounts billed by ANWB.

Electricity month-to-date and year-to-date costs, export values, and fixed
charges come from ANWB's own daily cost statistics (Kraken `measurements`,
ANWB's billing figures) when they are available and agree with the
account-cache usage. Those statistics price every hour, apply net metering
(saldering) as a refund booked against import kWh, include the account's real
fixed charges, and switch export to market prices on 1 January 2027 by
themselves. Hours after the last available day use the tariff calculation
below. The `cost_source` attribute reports `kraken_statistics` or
`calculated`. Otherwise:

- Month-to-date values match `HOUR` usage to `HOUR` all-in tariffs.
- Year-to-date values combine the current month's hourly calculation with
  `DAY` usage and tariffs for completed prior months.
- January has no completed prior month, so its year-to-date estimate uses only
  hourly data.
- Every non-zero usage interval must have a matching tariff.
- Current-month and prior-month usage aggregates must agree within a small
  rounding tolerance.

If coverage or reconciliation is incomplete, the affected estimate becomes
unavailable instead of silently treating missing prices as zero. Failed or
partial tariff responses remain retryable and do not overwrite valid cached
tariffs.

The export credit sensors can be far above the exported kWh times any price,
because the provider's refund follows import kWh. When the credit comes from
ANWB's statistics, its `booked_market_value`, `booked_net_metering_refund`,
`booked_other` and `unbooked_credit` attributes add up to the state, and
`unbooked_kwh` is the export not yet booked. The market value sensors show
only the market part and are unavailable when ANWB's statistics do not split
it. The Energy Dashboard export cost statistic stays hourly
export times all-in price and differs from the credit by design. See
[docs/cost-calculations.md](docs/cost-calculations.md).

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

Clean installations do not create combined total-cost sensors with generic
fixed charges. Use the [cost calculation guide](docs/cost-calculations.md) to
build account-specific totals from the charges on your contract or invoice.
That guide also documents the formulas and availability behavior in more
detail.

### Upgrades and legacy entities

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

Review dashboards, automations, and history before removing a legacy entity.

## Example dashboards

These examples require the
[ApexCharts Card](https://github.com/RomRider/apexcharts-card), installed
separately through HACS. Add a **Manual** card to a dashboard and paste the
example YAML.

Replace each `sensor.your_account_*` placeholder with the matching entity ID
from **Settings** > **Devices & services** > **Entities**. For the historic
usage example, find the exact `anwb_energie_account:*` IDs under
**Developer tools** > **Statistics** and replace the example IDs.

![Bar chart of lower and higher hourly electricity prices across one day.](docs/electricity_prices.png)

<details>
<summary>Electricity prices</summary>

```yaml
type: custom:apexcharts-card
experimental:
  color_threshold: true
header:
  show: true
  title: Electricity Prices Today
  show_states: true
  colorize_states: true
graph_span: 24h
span:
  start: day
now:
  show: true
  label: Now
series:
  - entity: sensor.your_account_electricity_current_all_in_price
    type: column
    data_generator: |
      return (entity.attributes.prices ?? []).map((record) => {
        return [new Date(record.start_time).getTime(), record.price];
      });
    color_threshold:
      - value: -1
        color: '#4CAF50'
      - value: 0
        color: '#8BC34A'
      - value: 0.15
        color: '#FFC107'
      - value: 0.25
        color: '#FF9800'
      - value: 0.35
        color: '#F44336'
      - value: 0.5
        color: '#E91E63'
```

Set `graph_span: 48h` to include tomorrow after ANWB publishes the schedule.

</details>

<details>
<summary>Gas prices</summary>

```yaml
type: custom:apexcharts-card
experimental:
  color_threshold: true
header:
  show: true
  title: Gas Prices Today
  show_states: true
  colorize_states: true
graph_span: 24h
span:
  start: day
now:
  show: true
  label: Now
series:
  - entity: sensor.your_account_gas_current_all_in_price
    type: column
    data_generator: |
      return (entity.attributes.prices ?? []).map((record) => {
        return [new Date(record.start_time).getTime(), record.price];
      });
    color_threshold:
      - value: 0
        color: '#4CAF50'
      - value: 1
        color: '#8BC34A'
      - value: 1.2
        color: '#FFC107'
      - value: 1.4
        color: '#FF9800'
      - value: 1.6
        color: '#F44336'
      - value: 1.8
        color: '#E91E63'
```

</details>

<details>
<summary>Yesterday's electricity import and export</summary>

```yaml
type: custom:apexcharts-card
header:
  show: true
  title: Historic Usage (Yesterday)
graph_span: 24h
span:
  start: day
  offset: -1d
stacked: true
yaxis:
  - decimals: 2
series:
  - entity: sensor.your_account_electricity_import_month_to_date
    name: Import
    type: column
    color: '#3498db'
    data_generator: |
      const statisticId =
        'anwb_energie_account:import_usage_a_xxxxxxxx';
      const stats = await hass.callWS({
        type: 'recorder/statistics_during_period',
        start_time: start.toISOString(),
        end_time: end.toISOString(),
        statistic_ids: [statisticId],
        period: 'hour',
      });
      return (stats[statisticId] ?? []).map((row) => [
        row.start,
        row.state,
      ]);
  - entity: sensor.your_account_electricity_export_month_to_date
    name: Export
    type: column
    color: '#f1c40f'
    invert: true
    data_generator: |
      const statisticId =
        'anwb_energie_account:export_usage_a_xxxxxxxx';
      const stats = await hass.callWS({
        type: 'recorder/statistics_during_period',
        start_time: start.toISOString(),
        end_time: end.toISOString(),
        statistic_ids: [statisticId],
        period: 'hour',
      });
      return (stats[statisticId] ?? []).map((row) => [
        row.start,
        row.state,
      ]);
```

</details>

## Privacy and security

- Authentication takes place on ANWB's login page. The integration does not
  collect the ANWB password.
- Home Assistant stores the OAuth tokens in the integration's config entry.
- The integration's own persistent tariff cache contains public tariff data
  only, not account usage or credentials.
- Home Assistant Recorder stores entity history and the imported usage and cost
  statistics according to the instance's Recorder configuration.
- Diagnostics redact known account identifiers, addresses, and tokens. Always
  inspect a diagnostics file before sharing it publicly.

## Troubleshooting and support

### The integration is not available after installing it

Confirm that Home Assistant is version 2026.3.0 or newer, that HACS completed
the download, and that Home Assistant was restarted afterward.

### Login fails or the copied address is rejected

- "That is not the address this login ends on": the address must come from the
  login link of the setup form that is open now. It contains one-time values
  and must not be reused or edited.
- "ANWB did not accept the login code": the code is valid for a short time and
  only once. Sign in again through the login link, then copy and submit the
  new address straight away. The same address never works a second time.
- "Could not reach the ANWB login": the address was fine but ANWB did not
  answer. Submit it again in a moment.
- No red `authorizationredirect` line: the developer tools were opened after
  signing in. Open them first, then open the login link in that same tab and
  sign in again. Refreshing the waiting page does not bring the line back.

### An entity or statistic is missing from the Energy dashboard

Wait for the initial account refresh and a Recorder statistics cycle. Then
check **Developer tools** > **Statistics** for the ANWB statistic and any
reported issue. Also confirm that Recorder is not excluding the integration's
sensors. Home Assistant's
[missing Energy entity checklist][energy-troubleshooting] covers the required
device class, state class, unit, and statistics checks.

### A cost estimate is unavailable

This normally means that usage is missing a matching tariff or that ANWB's
hourly, daily, and monthly aggregates do not reconcile. Wait for the next
scheduled refresh. If the problem persists, reload the integration and inspect
its diagnostics.

### Gas entities are missing

Gas entities appear only after current-month or year-to-date ANWB data indicates
a gas contract. They are added automatically when gas is detected. If the ANWB
portal shows gas data but the entities remain absent after a refresh, include
diagnostics in an issue.

### Reporting an issue

1. Go to **Settings** > **Devices & services**.
2. Open **ANWB Energie Account**.
3. Open the three-dot menu and select **Download diagnostics**.
4. Review the file and remove anything you do not want to share.
5. Open a [GitHub issue](https://github.com/adrighem/ha-anwb-energie/issues)
   with the integration version, Home Assistant version, symptoms, relevant
   log messages, and diagnostics.

Never include an ANWB login URL, callback URL, authorization code, or token.

## Removal

1. Go to **Settings** > **Devices & services**.
2. Open **ANWB Energie Account**, open the three-dot menu, and select
   **Delete**.
3. In HACS, open the repository, open its three-dot menu, and select
   **Remove**.
4. Restart Home Assistant.

Removing the integration does not purge existing Home Assistant history,
external statistics, backups, or the integration's persisted public tariff
cache. Manage Recorder retention separately if those records also need to be
removed.

## Development

Contributions are welcome. The repository uses Python 3.14 in CI. Before
opening a pull request, run:

```bash
python -m pip install -r requirements_test.txt
python -m ruff check .
python -m pytest
python -m compileall custom_components tests
```

Implementation notes about the undocumented ANWB API are in
[docs/api-observations.md](docs/api-observations.md). The observed schema is in
[openapi.yaml](openapi.yaml).

[hacs-badge]: https://my.home-assistant.io/badges/hacs_repository.svg
[hacs-link]: https://my.home-assistant.io/redirect/hacs_repository/?owner=adrighem&repository=ha-anwb-energie&category=integration
[net-metering]: https://www.rijksoverheid.nl/themas/klimaat-milieu-en-natuur/energie-thuis/salderingsregeling
[energy-troubleshooting]: https://www.home-assistant.io/docs/energy/faq/#troubleshooting-missing-entities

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
- Home Assistant running in the `Europe/Amsterdam` time zone. In other time
  zones some cost figures are unavailable, see the
  [limitations](docs/cost-calculations.md#limitations).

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

When setup completes, a device named `ANWB Account <account number>` appears
with the usage, cost and price sensors. The first refresh also imports the
hourly statistics for the Energy dashboard.

## Energy dashboard

Go to **Settings** > **Dashboards** > **Energy**. Use the imported ANWB
statistics so hourly usage and its matching tariff stay aligned.

### Electricity grid

| Energy setting | Select |
| --- | --- |
| Grid consumption | `ANWB Account <account number> Import Usage` |
| Grid consumption cost | Select **Use an entity tracking total costs**, then `ANWB Account <account number> Import Cost` |
| Return to grid | `ANWB Account <account number> Export Usage` |
| Return compensation | Select **Use an entity tracking total costs**, then `ANWB Account <account number> Export Cost`, only if you accept the export estimate described in the [cost calculation guide](docs/cost-calculations.md#export-credit-market-value-and-dashboard-statistic) |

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

The statistics cover the current month and the last seven days of the previous
month on first installation. Details are in
[docs/entities.md](docs/entities.md#long-term-statistics).

## Entities

| Group | Sensors |
| --- | --- |
| Electricity usage | Import and export in kWh, month to date and year to date. |
| Electricity costs | Estimated import cost, export credit and export market value in €, month to date and year to date. |
| Electricity prices | Current all-in price and current bare market price in €/kWh. The `prices` attribute holds the schedule for today and, once published, tomorrow. |
| Gas | Usage in m³, estimated usage cost in €, and current all-in price in €/m³. Created only when the account has gas. |
| Account | Last meter reading received, and ANWB's predicted annual settlement. |

An all-in price includes taxes and ANWB's purchasing fee. The bare market price
is the hourly market price without those.

The full list with units, attributes, statistics and legacy entities from
older versions is in [docs/entities.md](docs/entities.md).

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

## Cost estimates

All cost entities and imported cost statistics are estimates. They are not
amounts billed by ANWB.

- Electricity costs come from ANWB's own daily cost statistics when those are
  available, and otherwise from usage multiplied by the matching tariff. The
  `cost_source` attribute tells which one applies.
- If a tariff is missing or ANWB's figures do not add up, the estimate becomes
  unavailable instead of silently treating missing prices as zero.
- The export credit does not match the ANWB app per month while net metering
  (saldering) applies, until 1 January 2027. The yearly totals do match when
  import is at least as large as export.
- Fixed charges are not included. Grid fees differ per grid operator, so the
  integration does not guess them.

The [cost calculation guide](docs/cost-calculations.md) explains the formulas,
the export credit difference, and how to build totals that include the fixed
charges from your own contract.

## Example dashboards

![Bar chart of lower and higher hourly electricity prices across one day.](docs/electricity_prices.png)

Ready-to-paste chart cards for electricity prices, gas prices and yesterday's
import and export are in [docs/dashboards.md](docs/dashboards.md). They use the
[ApexCharts Card](https://github.com/RomRider/apexcharts-card).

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

Development setup, the checks to run and the repository layout are in
[CONTRIBUTING.md](CONTRIBUTING.md).

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) before
opening a pull request.

## License

[GPL-3.0](LICENSE)

[hacs-badge]: https://my.home-assistant.io/badges/hacs_repository.svg
[hacs-link]: https://my.home-assistant.io/redirect/hacs_repository/?owner=adrighem&repository=ha-anwb-energie&category=integration
[energy-troubleshooting]: https://www.home-assistant.io/docs/energy/faq/#troubleshooting-missing-entities

# Example dashboards

Chart cards for the price and usage data of the integration. For the built-in
Energy dashboard, see the [README](../README.md#energy-dashboard).

These examples require the
[ApexCharts Card](https://github.com/RomRider/apexcharts-card), installed
separately through HACS. Add a **Manual** card to a dashboard and paste the
example YAML.

Replace each `sensor.your_account_*` placeholder with the matching entity ID
from **Settings** > **Devices & services** > **Entities**. For the historic
usage example, find the exact `anwb_energie_account:*` IDs under
**Developer tools** > **Statistics** and replace the example IDs.

![Bar chart of lower and higher hourly electricity prices across one day.](electricity_prices.png)

## Electricity prices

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

## Gas prices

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

## Yesterday's electricity import and export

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

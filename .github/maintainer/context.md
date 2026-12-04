# Maintainer Context

## Project

`adrighem/ha-anwb-energie` is a HACS custom integration for Home Assistant that
natively integrates the ANWB Energie account. It securely reads ANWB Energie
account electricity usage and public tariffs for display in the Home Assistant
Energy dashboard and long-term statistics. It targets users in the Netherlands
and currently requires Home Assistant 2026.3.0 or newer.

Current release: `v1.5.1`

## Priorities

1. Stability and seamless integration with the native Home Assistant Energy dashboard.
2. Keep usage and tariff estimates correct across local calendar boundaries,
   DST transitions, partial API responses, and restarts.
3. Support Long-Term Statistics and preserve user-managed entities, statistics,
   dashboards, and automations during entity-model changes.
4. Fail safely when data is incomplete without masking authentication or API
   failures.
5. Never persist or disclose credentials or account data. Persisted tariff
   cache data must remain public and non-sensitive.
6. Explain estimates, API uncertainty, and Energy Dashboard setup clearly with
   clear documentation for users.

## Boundaries

- No custom dashboard cards (rely on ApexCharts and native HA dashboard).

## Validation Baseline

- Python 3.14
- Ruff
- Pytest
- Python bytecode compilation
- Home Assistant hassfest
- HACS validation

Run local commands with a minimal allowlisted environment so inherited
credentials cannot enter test logs or artifacts.

## Communication

Public replies should be helpful, clear, friendly, short, and limited to the
user's topic. Separate verified behavior from inference when discussing the
undocumented ANWB API.


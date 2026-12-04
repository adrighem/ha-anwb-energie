# ISSUE:11 - Expose bare Marktprijs alongside all-in price

Status: Open.

Intent: User wants the EPEX/bare market electricity price (`marktprijs`) exposed in addition to the existing all-in electricity price (`allInPrijs`). Reporter verified the existing tariff endpoint already returns both fields in the same hourly objects.

Assessment: High actionability, low API risk. The existing pricing coordinator already fetches `/energy/energy-services/v2/tarieven/electricity`; the missing piece was preserving `marktprijs` from the response.

Implemented on 2026-07-08:
- Added `market_prices_today` and `_raw_market_price_map` in `ANWBPricingCoordinator`.
- Added canonical `electricity_market_price` sensor routed through the pricing coordinator.
- Added `market_price` to all-in electricity price attribute records when available.
- Updated English/Dutch entity names, README, OpenAPI notes, and tests.
- Pushed commit `af904b34a18b647176a8a642fec1daaec7758492` to `main`.
- Posted public update: https://github.com/adrighem/ha-anwb-energie/issues/11#issuecomment-4919284966
- Edited the public update to ask the reporter to validate with their account once the next release is available.

Verification:
- `.venv/bin/python -m pytest -q` -> `14 passed in 0.11s`.
- `python -m ruff check custom_components tests` -> passed with globally installed Ruff.
- JSON files validated with `.venv/bin/python -m json.tool`.
- `python -m pytest -q` with system Python failed because `aiohttp` is not installed outside the repo venv.

Recommended next step: Review/merge release-please PR:12 after checks are acceptable, then close ISSUE:11 after release or reporter validation.

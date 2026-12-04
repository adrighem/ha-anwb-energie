# Local Work - Consumption DNS Grace Period

Source: Local `python -m pytest -q` during the 2026-06-14 maintainer run.

Problem: `tests/test_coordinator.py::test_dns_failure_grace_period` expected cached consumption data to be reused only for DNS failures within 24 hours, but `ANWBConsumptionCoordinator` reused cached data for any `UpdateFailed`.

Change: Added DNS-like failure detection and a 24-hour cache grace check on the base coordinator, then used it for consumption coordinator fallback. Pricing fallback behavior was left unchanged.

Test isolation: `tests/test_coordinator.py` now reloads the coordinator module after installing its Home Assistant mocks and uses its own `UpdateFailed` class, avoiding collection-order pollution from other test modules.

Verification: `python -m pytest -q` -> `7 passed in 0.16s`.

Risk: DNS detection is string-based because resolver failures are wrapped by aiohttp/Home Assistant exceptions. Markers cover common resolver messages such as `dns`, `getaddrinfo failed`, and `temporary failure in name resolution`.

"""Errors shared by the coordinators and the API clients."""

from __future__ import annotations

from homeassistant.helpers.update_coordinator import UpdateFailed


class KrakenTokenExpired(UpdateFailed):
    """Raised when the Kraken authentication token is expired or invalid."""

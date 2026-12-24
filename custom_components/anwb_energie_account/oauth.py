"""Provide oauth implementations for the ANWB Energie Account integration."""

from __future__ import annotations

from typing import Any

from homeassistant.core import HomeAssistant
from homeassistant.helpers import config_entry_oauth2_flow

from .login_providers import AKAMAI, LoginProvider


class ANWBEnergieAccountImplementation(
    config_entry_oauth2_flow.LocalOAuth2ImplementationWithPkce
):
    """ANWB Energie Account OAuth2 implementation for one login provider."""

    def __init__(
        self, hass: HomeAssistant, domain: str, provider: LoginProvider = AKAMAI
    ) -> None:
        """Initialize OAuth2 implementation."""
        super().__init__(
            hass,
            domain,
            provider.client_id,
            provider.authorize_url,
            provider.token_url,
        )
        self._provider = provider

    @property
    def name(self) -> str:
        """Name of the implementation."""
        return "ANWB Energie Account"

    @property
    def redirect_uri(self) -> str:
        """Return the redirect uri."""
        return self._provider.redirect_uri

    @property
    def extra_authorize_data(self) -> dict[str, Any]:
        """Extra data that needs to be appended to the authorize url."""
        data: dict[str, Any] = {
            "prompt": "login",
        }
        data.update(super().extra_authorize_data)
        return data

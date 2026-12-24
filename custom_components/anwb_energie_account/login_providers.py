"""ANWB login providers the integration can authenticate against."""

from __future__ import annotations

import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .const import CLIENT_ID, OAUTH2_AUTHORIZE, OAUTH2_SCOPES, OAUTH2_TOKEN

CONF_LOGIN_PROVIDER = "login_provider"


@dataclass(frozen=True, slots=True)
class LoginProvider:
    """OAuth2 settings of one ANWB login service."""

    key: str
    client_id: str
    authorize_url: str
    token_url: str
    redirect_uri: str
    scopes: tuple[str, ...]
    prompt: str | None = None

    def authorization_url(self, state: str, code_challenge: str) -> str:
        """Return the login link for a PKCE authorization request."""
        params = {
            "client_id": self.client_id,
            "redirect_uri": self.redirect_uri,
            "response_type": "code",
            "scope": " ".join(self.scopes),
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
            "state": state,
        }
        if self.prompt is not None:
            params["prompt"] = self.prompt
        return f"{self.authorize_url}?{urllib.parse.urlencode(params)}"


# The login ANWB is phasing out. Its callback is an ordinary https page, so the
# address bar shows it.
AKAMAI = LoginProvider(
    key="akamai",
    client_id=CLIENT_ID,
    authorize_url=OAUTH2_AUTHORIZE,
    token_url=OAUTH2_TOKEN,
    redirect_uri=(
        "https://login.anwb.nl/49acae90-1d8b-46a5-943a-33da44624219/login/callback"
    ),
    scopes=tuple(OAUTH2_SCOPES),
    prompt="login",
)

# The login ANWB is moving to. It only redirects to the app's own address
# scheme, which a desktop browser cannot open, and only grants "openid". It
# hands the sign-in itself to another service, so it takes no "prompt".
ONEWELCOME = LoginProvider(
    key="onewelcome",
    client_id="energie-client",
    authorize_url="https://login.anwb.nl/oauth/v1/authorize",
    token_url="https://login.anwb.nl/oauth/v1/token",
    redirect_uri="nl.anwb.energy://authorizationredirect",
    scopes=("openid",),
)

_PROVIDERS: dict[str, LoginProvider] = {
    provider.key: provider for provider in (AKAMAI, ONEWELCOME)
}


def login_provider_for_entry(entry_data: Mapping[str, Any]) -> LoginProvider:
    """Return the provider that issued a config entry's tokens.

    Entries created before the provider was stored were all issued by Akamai.
    """
    key = entry_data.get(CONF_LOGIN_PROVIDER, AKAMAI.key)
    try:
        return _PROVIDERS[key]
    except (KeyError, TypeError) as err:
        raise ValueError(f"Unknown ANWB login provider: {key!r}") from err

"""Config flow for ANWB Energie Account."""

from __future__ import annotations

import base64
import hashlib
import logging
import os
import secrets
import time
from typing import Any

import aiohttp
import voluptuous as vol
from homeassistant.config_entries import ConfigEntry, ConfigFlow, ConfigFlowResult
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .const import DOMAIN
from .login_callback import (
    AuthorizationCode,
    authorization_code_from_paste,
    is_login_page_address,
)
from .login_providers import AKAMAI, CONF_LOGIN_PROVIDER, ONEWELCOME

_LOGGER = logging.getLogger(__name__)

CONF_PASTED_ADDRESS = "auth_code_url"
STEP_COPY_ADDRESS = "copy_address"
_TOKEN_TIMEOUT = aiohttp.ClientTimeout(total=30)


def generate_pkce() -> tuple[str, str]:
    """Generate a PKCE verifier and challenge."""
    verifier = base64.urlsafe_b64encode(os.urandom(32)).rstrip(b"=").decode("utf-8")
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("utf-8")).digest())
        .rstrip(b"=")
        .decode("utf-8")
    )
    return verifier, challenge


def _validated_tokens(token_data: Any) -> dict[str, Any]:
    """Return a token response Home Assistant can keep refreshing.

    Without a refresh token or a lifetime the entry would break at its first
    refresh instead of at login, so such a response is refused here.
    """
    if not isinstance(token_data, dict):
        raise ValueError("Token response is not an object")
    for key in ("access_token", "refresh_token"):
        if not isinstance(token_data.get(key), str) or not token_data[key]:
            raise ValueError(f"Token response holds no {key}")
    try:
        expires_in = int(token_data["expires_in"])
    except (KeyError, TypeError, ValueError) as err:
        raise ValueError("Token response holds no usable expires_in") from err
    return {
        **token_data,
        "expires_in": expires_in,
        "expires_at": time.time() + expires_in,
    }


# Error codes of RFC 6749 section 5.2. Only these are logged: free text from
# the login service could repeat part of the login transaction.
_OAUTH_ERRORS = frozenset(
    {
        "invalid_request",
        "invalid_client",
        "invalid_grant",
        "unauthorized_client",
        "unsupported_grant_type",
        "invalid_scope",
    }
)


async def _async_oauth_error(resp: aiohttp.ClientResponse) -> str:
    """Return the standard OAuth error code of a refused token request."""
    try:
        body = await resp.json(content_type=None)
    except (aiohttp.ClientError, ValueError):
        return "unreadable"
    error = body.get("error") if isinstance(body, dict) else None
    # Hand back our own constant, never a value taken from the response.
    return next((known for known in _OAUTH_ERRORS if known == error), "other")


def _exchange_error(err: Exception) -> str:
    """Return the form error for a failed code exchange.

    A 4xx answer or an unusable token response means the code was refused;
    anything else means ANWB could not be reached properly.
    """
    if isinstance(err, aiohttp.ClientResponseError):
        return "token_exchange_failed" if 400 <= err.status < 500 else "cannot_connect"
    if isinstance(err, ValueError):
        return "token_exchange_failed"
    return "cannot_connect"


class ANWBConfigFlow(ConfigFlow, domain=DOMAIN):
    """Config flow that logs in through a pasted login callback address.

    ANWB only redirects to addresses Home Assistant cannot receive, so the
    user copies the callback from the browser. One login request serves both
    providers: the pasted address tells which one handled the login.
    """

    VERSION = 1

    def __init__(self) -> None:
        """Initialize."""
        self._code_verifier: str | None = None
        self._oauth_state: str | None = None
        self._login_links: dict[str, str] = {}
        self._reauth_entry: ConfigEntry | None = None

    def _prepare_authorization(self) -> None:
        """Prepare a PKCE authorization request for this flow."""
        self._code_verifier, challenge = generate_pkce()
        self._oauth_state = secrets.token_urlsafe(32)
        self._login_links = {
            "auth_url": ONEWELCOME.authorization_url(self._oauth_state, challenge),
            "legacy_auth_url": AKAMAI.authorization_url(self._oauth_state, challenge),
        }

    async def _async_exchange_code(
        self, authorization: AuthorizationCode
    ) -> dict[str, Any]:
        """Exchange an authorization code for tokens."""
        provider = authorization.provider
        session = async_get_clientsession(self.hass)
        async with session.post(
            provider.token_url,
            data={
                "client_id": provider.client_id,
                "grant_type": "authorization_code",
                "code": authorization.code,
                "redirect_uri": provider.redirect_uri,
                "code_verifier": self._code_verifier,
            },
            timeout=_TOKEN_TIMEOUT,
        ) as resp:
            if resp.status >= 400:
                _LOGGER.error(
                    "ANWB %s login answered HTTP %s to the authorization code: %s",
                    provider.key,
                    resp.status,
                    await _async_oauth_error(resp),
                )
            resp.raise_for_status()
            token_data = await resp.json()

        return _validated_tokens(token_data)

    async def _async_finish(
        self, authorization: AuthorizationCode, token_data: dict[str, Any]
    ) -> ConfigFlowResult:
        """Store the tokens in a new entry or in the entry being reauthenticated."""
        data = {
            "auth_implementation": DOMAIN,
            CONF_LOGIN_PROVIDER: authorization.provider.key,
            "token": token_data,
        }
        if self._reauth_entry is not None:
            return self.async_update_reload_and_abort(self._reauth_entry, data=data)

        await self.async_set_unique_id(DOMAIN)
        self._abort_if_unique_id_configured()
        return self.async_create_entry(title="ANWB Energie Account", data=data)

    async def _async_step_paste(
        self, step_id: str, user_input: dict[str, Any] | None
    ) -> ConfigFlowResult:
        """Show a paste form, or act on the address the user pasted into it."""
        if self._oauth_state is None:
            self._prepare_authorization()

        errors: dict[str, str] = {}
        if user_input is not None:
            # The paste holds login transaction data: never log it.
            pasted = str(user_input.get(CONF_PASTED_ADDRESS, ""))
            authorization = authorization_code_from_paste(pasted, self._oauth_state)
            if authorization is not None:
                try:
                    token_data = await self._async_exchange_code(authorization)
                except (aiohttp.ClientError, TimeoutError, ValueError) as err:
                    # Neither the code nor the response body may be logged.
                    _LOGGER.error(
                        "ANWB %s login did not exchange the authorization code: "
                        "%s (HTTP status %s)",
                        authorization.provider.key,
                        type(err).__name__,
                        getattr(err, "status", "none"),
                    )
                    errors["base"] = _exchange_error(err)
                else:
                    return await self._async_finish(authorization, token_data)
            elif is_login_page_address(pasted):
                # The address bar still shows the login page: explain how to
                # reach the callback the browser could not open.
                step_id = STEP_COPY_ADDRESS
            else:
                errors["base"] = "invalid_auth"

        return self.async_show_form(
            step_id=step_id,
            description_placeholders=dict(self._login_links),
            data_schema=vol.Schema({vol.Required(CONF_PASTED_ADDRESS): str}),
            errors=errors,
        )

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Handle a flow start."""
        return await self._async_step_paste("user", user_input)

    async def async_step_reauth(self, entry_data: dict[str, Any]) -> ConfigFlowResult:
        """Perform reauth upon an API authentication error."""
        self._reauth_entry = self.hass.config_entries.async_get_entry(
            self.context["entry_id"]
        )
        self._oauth_state = None
        return await self.async_step_reauth_confirm()

    async def async_step_reauth_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Confirm reauth."""
        return await self._async_step_paste("reauth_confirm", user_input)

    async def async_step_copy_address(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Guide the user to the callback address the browser hides."""
        return await self._async_step_paste(STEP_COPY_ADDRESS, user_input)

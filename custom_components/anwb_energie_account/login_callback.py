"""Recognise what a user pasted into the login step."""

from __future__ import annotations

import re
import secrets
import urllib.parse
from dataclasses import dataclass

from .login_providers import AKAMAI, ONEWELCOME, LoginProvider

_LOGIN_HOST = "login.anwb.nl"
_AKAMAI_CALLBACK = urllib.parse.urlsplit(AKAMAI.redirect_uri)
# Browsers offer several ways to copy a request ("Copy URL", "Copy as cURL",
# "Copy link address"), so the app callback is searched for inside the text.
# The query runs over printable ASCII up to a quote, bracket or backslash, so
# typographic quotes and invisible characters around it are left out.
_APP_CALLBACK = re.compile(
    re.escape(ONEWELCOME.redirect_uri) + r"\?(?:(?![\"'<>\\])[!-~])+"
)
# "Copy as cURL (cmd)" on Windows escapes characters such as & with a caret.
_CARET_ESCAPE = re.compile(r"\^(.)")


@dataclass(frozen=True, slots=True)
class AuthorizationCode:
    """An authorization code and the provider that issued it."""

    provider: LoginProvider
    code: str


def _code_for_state(query: str, expected_state: str) -> str | None:
    """Return the single code of a callback query that carries our state."""
    params = urllib.parse.parse_qs(query, keep_blank_values=True)
    codes = params.get("code", [])
    states = params.get("state", [])
    if (
        len(codes) != 1
        or not codes[0]
        or len(states) != 1
        or not secrets.compare_digest(states[0].encode(), expected_state.encode())
    ):
        return None
    return codes[0]


def _split(address: str) -> urllib.parse.SplitResult | None:
    """Split an address, treating a malformed one as not an address."""
    try:
        parts = urllib.parse.urlsplit(address)
        _ = parts.port
    except ValueError:
        return None
    return parts


def _is_https_login_host(parts: urllib.parse.SplitResult) -> bool:
    return (
        parts.scheme == "https"
        and parts.hostname == _LOGIN_HOST
        and parts.username is None
        and parts.password is None
        and parts.port in (None, 443)
    )


def authorization_code_from_paste(
    pasted: str, expected_state: str | None
) -> AuthorizationCode | None:
    """Return the authorization code if the paste is a callback of this login."""
    if expected_state is None:
        return None

    for text in (pasted, _CARET_ESCAPE.sub(r"\1", pasted)):
        for match in _APP_CALLBACK.finditer(text):
            parts = _split(match.group())
            if parts is None:
                continue
            code = _code_for_state(parts.query, expected_state)
            if code is not None:
                return AuthorizationCode(ONEWELCOME, code)

    parts = _split(pasted.strip())
    if (
        parts is not None
        and _is_https_login_host(parts)
        and parts.path == _AKAMAI_CALLBACK.path
    ):
        code = _code_for_state(parts.query, expected_state)
        if code is not None:
            return AuthorizationCode(AKAMAI, code)

    return None


def is_login_page_address(pasted: str) -> bool:
    """Return whether the paste is an ANWB login page instead of a callback.

    That is what the address bar shows while the browser fails to open the
    app callback. The page name is ANWB's to change, so any login page
    without an authorization code counts, except the old login's callback:
    that one is where a failed old login ends.
    """
    parts = _split(pasted.strip())
    if (
        parts is None
        or not _is_https_login_host(parts)
        or parts.path == _AKAMAI_CALLBACK.path
    ):
        return False
    return "code" not in urllib.parse.parse_qs(parts.query, keep_blank_values=True)

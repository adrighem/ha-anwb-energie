"""Tests for recognising what a user pasted into the login step."""

import pytest

from tests.isolated_import import load_integration_module

callback = load_integration_module("login_callback")
providers = load_integration_module("login_providers")

STATE = "expected-state-value"
APP = f"nl.anwb.energy://authorizationredirect?code=app-code&state={STATE}"
WEB = (
    "https://login.anwb.nl/49acae90-1d8b-46a5-943a-33da44624219/login/callback"
    f"?code=web-code&state={STATE}"
)
LOGIN_PAGE = (
    "https://login.anwb.nl/token-url?client_id=some-client&redirect_uri="
    "https%3A%2F%2Flogin.anwb.nl%2Fbroker%2Fauthentication%2Fcallback"
)


@pytest.mark.parametrize(
    "pasted",
    [
        APP,
        f"  {APP}\n",
        f'"{APP}"',
        f"curl '{APP}' -H 'Upgrade-Insecure-Requests: 1'",
        f"{APP}&session_state=extra",
        # Pasted along with characters that are not ASCII.
        f"\u201c{APP}\u201d \u200b caf\u00e9",
        # Chrome "Copy as cURL (cmd)" on Windows.
        f'curl ^"{APP.replace("&", "^&")}^" ^\n  -H ^"Accept: */*^"',
        # A stale callback copied along with the fresh one.
        f"{APP.replace(STATE, 'older-login')} {APP}",
    ],
)
def test_app_callback_is_found_inside_the_paste(pasted):
    found = callback.authorization_code_from_paste(pasted, STATE)

    assert found == callback.AuthorizationCode(providers.ONEWELCOME, "app-code")


def test_web_callback_belongs_to_the_old_login():
    found = callback.authorization_code_from_paste(f" {WEB} ", STATE)

    assert found == callback.AuthorizationCode(providers.AKAMAI, "web-code")


@pytest.mark.parametrize(
    "pasted",
    [
        "",
        "authorizationredirect",
        LOGIN_PAGE,
        APP.replace(STATE, "another-login"),
        APP.replace(STATE, "expected-state-valu\u00e9"),
        APP.replace(f"&state={STATE}", ""),
        APP.replace("code=app-code", "code="),
        f"{APP}&code=second",
        f"{APP}&state=second",
        APP.replace("nl.anwb.energy", "nl.anwb.other"),
        WEB.replace("https://", "http://"),
        WEB.replace("login.anwb.nl", "login.anwb.nl.example.invalid"),
        WEB.replace("login.anwb.nl", "user@login.anwb.nl"),
        WEB.replace("login.anwb.nl", "login.anwb.nl:8443"),
        WEB.replace("/login/callback", "/login/callback/extra"),
        f"see {WEB}",
        "https://[not-an-address",
        "https://login.anwb.nl:port/",
    ],
)
def test_other_text_holds_no_authorization_code(pasted):
    assert callback.authorization_code_from_paste(pasted, STATE) is None


def test_no_code_is_accepted_before_a_login_was_started():
    assert callback.authorization_code_from_paste(APP, None) is None


@pytest.mark.parametrize(
    "pasted",
    [
        LOGIN_PAGE,
        f"\n{LOGIN_PAGE} ",
        "https://login.anwb.nl/",
        "https://login.anwb.nl:443/renamed-waiting-page?state=abc",
        "https://login.anwb.nl/oauth/v1/authorize?code_challenge=abc",
    ],
)
def test_login_page_without_a_code_is_recognised(pasted):
    assert callback.is_login_page_address(pasted)


@pytest.mark.parametrize(
    "pasted",
    [
        "",
        "hello",
        APP,
        WEB,
        WEB.replace(STATE, "another-login"),
        # A failed old login ends on its callback without a code.
        WEB.split("?")[0] + "?error=access_denied",
        "http://login.anwb.nl/token-url",
        "https://www.anwb.nl/token-url",
        "https://user@login.anwb.nl/token-url",
        "https://login.anwb.nl:8443/token-url",
        "https://[not-an-address",
    ],
)
def test_other_text_is_not_a_login_page(pasted):
    assert not callback.is_login_page_address(pasted)


def test_entries_without_a_stored_provider_use_the_old_login():
    assert providers.login_provider_for_entry({"token": {}}) is providers.AKAMAI


def test_entry_provider_is_read_back():
    entry_data = {providers.CONF_LOGIN_PROVIDER: providers.ONEWELCOME.key}

    assert providers.login_provider_for_entry(entry_data) is providers.ONEWELCOME


@pytest.mark.parametrize("key", ["okta", None, ["akamai"]])
def test_unknown_entry_provider_fails_loudly(key):
    with pytest.raises(ValueError, match="Unknown ANWB login provider"):
        providers.login_provider_for_entry({providers.CONF_LOGIN_PROVIDER: key})

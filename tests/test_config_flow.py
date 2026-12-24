# ruff: noqa: E402, E501
"""Test the ANWB Energie Account config flow without requiring a full Home Assistant installation."""

import sys
import urllib.parse
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

# Mock homeassistant before importing config_flow to allow testing without the core library
sys.modules["homeassistant"] = MagicMock()
sys.modules["homeassistant.core"] = MagicMock()
sys.modules["homeassistant.const"] = MagicMock()
sys.modules["homeassistant.exceptions"] = MagicMock()
sys.modules["homeassistant.config_entries"] = MagicMock()
sys.modules["homeassistant.components"] = MagicMock()
sys.modules["voluptuous"] = MagicMock()
sys.modules["homeassistant.components.application_credentials"] = MagicMock()
sys.modules["homeassistant.helpers"] = MagicMock()
sys.modules["homeassistant.helpers.aiohttp_client"] = MagicMock()
sys.modules["homeassistant.helpers.config_entry_oauth2_flow"] = MagicMock()
sys.modules["homeassistant.helpers.storage"] = MagicMock()


class DataUpdateCoordinatorMeta(type):
    def __getitem__(cls, val):
        return cls


class DataUpdateCoordinator(metaclass=DataUpdateCoordinatorMeta):
    def __init__(self, *args, **kwargs):
        self.data = None


sys.modules["homeassistant.helpers.update_coordinator"] = MagicMock()
sys.modules[
    "homeassistant.helpers.update_coordinator"
].DataUpdateCoordinator = DataUpdateCoordinator
sys.modules["homeassistant.util"] = MagicMock()
sys.modules["homeassistant.components.recorder"] = MagicMock()
sys.modules["homeassistant.components.recorder.models"] = MagicMock()
sys.modules["homeassistant.components.recorder.statistics"] = MagicMock()


# Create dummy classes to inject into the mocked modules
class ConfigFlow:
    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__()


sys.modules["homeassistant.config_entries"].ConfigFlow = ConfigFlow

# Now we can import the config flow safely
from custom_components.anwb_energie_account.config_flow import ANWBConfigFlow  # noqa: E402
from custom_components.anwb_energie_account.const import DOMAIN  # noqa: E402
from custom_components.anwb_energie_account.login_providers import (  # noqa: E402
    AKAMAI,
    ONEWELCOME,
)


class AbortFlow(Exception):
    """Stand-in for the exception Home Assistant uses to abort a flow."""


# Mock classes to simulate HA behavior
class MockConfigFlowBase:
    def __init__(self):
        self.context = {}
        self.hass = MagicMock()

    async def async_set_unique_id(self, unique_id):
        pass

    already_configured = False

    def _abort_if_unique_id_configured(self):
        if self.already_configured:
            raise AbortFlow("already_configured")

    def async_create_entry(self, title, data):
        return {"type": "create_entry", "title": title, "data": data}

    def async_show_form(self, step_id, description_placeholders, data_schema, errors):
        return {
            "type": "form",
            "step_id": step_id,
            "description_placeholders": description_placeholders,
            "errors": errors,
        }

    def async_update_reload_and_abort(self, entry, data):
        return {"type": "abort", "reason": "reauth_successful", "data": data}


# Monkeypatch the base class since we mocked it during import
ANWBConfigFlow.__bases__ = (MockConfigFlowBase,)


@pytest.fixture
def flow():
    f = ANWBConfigFlow()
    f.hass = MagicMock()
    return f


INVALID_CALLBACK_CASES = (
    "missing_state",
    "mismatched_state",
    "foreign_scheme",
    "foreign_host",
    "foreign_path",
    "userinfo",
)
MODULE = "custom_components.anwb_energie_account.config_flow"
LOGIN_PAGE = (
    "https://login.anwb.nl/token-url?client_id=test&redirect_uri="
    "https%3A%2F%2Flogin.anwb.nl%2Fbroker%2Fauthentication%2Fcallback"
)


def _authorization_params(form_result, link="auth_url"):
    auth_url = form_result["description_placeholders"][link]
    parsed_auth_url = urllib.parse.urlsplit(auth_url)
    return parsed_auth_url, {
        key: values[0]
        for key, values in urllib.parse.parse_qs(parsed_auth_url.query).items()
    }


def _callback_url(form_result, callback_case="valid", link="legacy_auth_url"):
    _, authorization = _authorization_params(form_result, link)
    callback = urllib.parse.urlsplit(authorization["redirect_uri"])
    query = [("code", "test-authorization-code")]

    if callback_case != "missing_state":
        state = authorization["state"]
        if callback_case == "mismatched_state":
            state = "different-state"
        query.append(("state", state))

    if callback_case == "foreign_scheme":
        callback = callback._replace(scheme="http")
    elif callback_case == "foreign_host":
        callback = callback._replace(netloc="example.invalid")
    elif callback_case == "foreign_path":
        callback = callback._replace(path=f"{callback.path}/unexpected")
    elif callback_case == "userinfo":
        callback = callback._replace(netloc=f"test-user@{callback.netloc}")

    return urllib.parse.urlunsplit(
        callback._replace(query=urllib.parse.urlencode(query))
    )


def _app_callback_url(form_result):
    return _callback_url(form_result, link="auth_url")


def _token_session(token=None, error=None):
    """Return a client session whose token request answers with token or error."""
    response = AsyncMock()
    response.json.return_value = token
    response.raise_for_status = MagicMock(side_effect=error)
    response.status = getattr(error, "status", 200)
    post_context = AsyncMock()
    post_context.__aenter__.return_value = response
    session = MagicMock()
    session.post.return_value = post_context
    return session


def _tokens(prefix="mock"):
    return {
        "refresh_token": f"{prefix}-refresh-token",
        "access_token": f"{prefix}-access-token",
        "type": "Bearer",
        "expires_in": 60,
    }


async def _submit(step, pasted, session):
    with patch(f"{MODULE}.async_get_clientsession", return_value=session):
        return await step({"auth_code_url": pasted})


@pytest.mark.asyncio
async def test_user_step_offers_both_logins_for_one_request(flow):
    result = await flow.async_step_user()

    assert result["type"] == "form"
    assert result["step_id"] == "user"
    new_url, new = _authorization_params(result, "auth_url")
    old_url, old = _authorization_params(result, "legacy_auth_url")
    assert new_url.geturl().startswith(f"{ONEWELCOME.authorize_url}?")
    assert old_url.geturl().startswith(f"{AKAMAI.authorize_url}?")
    assert new["client_id"] == ONEWELCOME.client_id
    assert new["redirect_uri"] == ONEWELCOME.redirect_uri
    assert new["scope"] == "openid"
    assert old["client_id"] == AKAMAI.client_id
    assert "offline_access" in old["scope"]
    assert old["prompt"] == "login"
    assert "prompt" not in new
    assert len(new["state"]) >= 40
    assert new["state"] == old["state"]
    assert new["code_challenge"] == old["code_challenge"]
    assert new["code_challenge_method"] == "S256"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("link", "provider"),
    [("auth_url", ONEWELCOME), ("legacy_auth_url", AKAMAI)],
)
async def test_full_flow_exchanges_code_with_the_provider_that_issued_it(
    flow, link, provider
):
    form_result = await flow.async_step_user()
    session = _token_session(_tokens())

    result = await _submit(
        flow.async_step_user, _callback_url(form_result, link=link), session
    )

    assert result["type"] == "create_entry"
    assert result["title"] == "ANWB Energie Account"
    assert result["data"]["auth_implementation"] == DOMAIN
    assert result["data"]["login_provider"] == provider.key
    assert result["data"]["token"]["access_token"] == "mock-access-token"
    assert "expires_at" in result["data"]["token"]
    (token_url,), kwargs = session.post.call_args
    assert token_url == provider.token_url
    assert kwargs["data"] == {
        "client_id": provider.client_id,
        "grant_type": "authorization_code",
        "code": "test-authorization-code",
        "redirect_uri": provider.redirect_uri,
        "code_verifier": flow._code_verifier,
    }


@pytest.mark.asyncio
async def test_login_page_address_leads_to_copy_address_step(flow):
    form_result = await flow.async_step_user()
    session = _token_session(_tokens())

    hint = await _submit(flow.async_step_user, LOGIN_PAGE, session)

    assert hint["type"] == "form"
    assert hint["step_id"] == "copy_address"
    assert hint["errors"] == {}
    assert hint["description_placeholders"] == form_result["description_placeholders"]
    session.post.assert_not_called()

    result = await _submit(
        flow.async_step_copy_address, _app_callback_url(form_result), session
    )

    assert result["type"] == "create_entry"
    assert result["data"]["login_provider"] == ONEWELCOME.key


@pytest.mark.asyncio
async def test_copy_address_step_stays_put_until_the_callback_is_pasted(flow):
    await flow.async_step_user()
    session = _token_session(_tokens())

    again = await _submit(flow.async_step_copy_address, LOGIN_PAGE, session)
    wrong = await _submit(flow.async_step_copy_address, "authorizationredirect", session)

    assert (again["step_id"], again["errors"]) == ("copy_address", {})
    assert (wrong["step_id"], wrong["errors"]) == (
        "copy_address",
        {"base": "invalid_auth"},
    )
    session.post.assert_not_called()


def _http_error(status):
    return aiohttp.ClientResponseError(MagicMock(), (), status=status)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("token", "error", "reported"),
    [
        (None, _http_error(400), "token_exchange_failed"),
        ({"error": "invalid_grant"}, None, "token_exchange_failed"),
        ("not an object", None, "token_exchange_failed"),
        ({**_tokens(), "refresh_token": ""}, None, "token_exchange_failed"),
        ({**_tokens(), "expires_in": None}, None, "token_exchange_failed"),
        (
            {k: v for k, v in _tokens().items() if k != "expires_in"},
            None,
            "token_exchange_failed",
        ),
        (None, _http_error(503), "cannot_connect"),
        (None, aiohttp.ClientConnectionError("down"), "cannot_connect"),
        (None, TimeoutError(), "cannot_connect"),
    ],
)
async def test_failed_exchange_keeps_the_login_request_for_a_retry(
    flow, token, error, reported
):
    form_result = await flow.async_step_user()
    await _submit(flow.async_step_user, LOGIN_PAGE, _token_session())

    refused = await _submit(
        flow.async_step_copy_address,
        _app_callback_url(form_result),
        _token_session(token, error),
    )

    assert refused["step_id"] == "copy_address"
    assert refused["errors"] == {"base": reported}
    assert refused["description_placeholders"] == form_result["description_placeholders"]

    result = await _submit(
        flow.async_step_copy_address,
        _app_callback_url(form_result),
        _token_session(_tokens()),
    )
    assert result["type"] == "create_entry"


@pytest.mark.asyncio
async def test_only_the_standard_error_code_of_a_refusal_is_logged(flow, caplog):
    form_result = await flow.async_step_user()
    session = _token_session(
        {
            "error": "invalid_grant",
            "error_description": "code test-authorization-code expired",
        },
        _http_error(400),
    )

    with caplog.at_level("ERROR"):
        await _submit(flow.async_step_user, _app_callback_url(form_result), session)

    assert "HTTP 400" in caplog.text
    assert "invalid_grant" in caplog.text
    assert "expired" not in caplog.text
    assert "test-authorization-code" not in caplog.text


@pytest.mark.asyncio
async def test_text_lifetime_is_stored_as_a_number(flow):
    form_result = await flow.async_step_user()

    result = await _submit(
        flow.async_step_user,
        _app_callback_url(form_result),
        _token_session({**_tokens(), "expires_in": "3600"}),
    )

    assert result["data"]["token"]["expires_in"] == 3600
    assert isinstance(result["data"]["token"]["expires_at"], float)


@pytest.mark.asyncio
async def test_already_configured_abort_is_not_reported_as_a_bad_address(flow):
    form_result = await flow.async_step_user()
    flow.already_configured = True

    with pytest.raises(AbortFlow):
        await _submit(
            flow.async_step_user,
            _app_callback_url(form_result),
            _token_session(_tokens()),
        )


@pytest.mark.asyncio
async def test_unexpected_failure_is_not_reported_as_a_bad_address(flow):
    form_result = await flow.async_step_user()

    with pytest.raises(RuntimeError):
        await _submit(
            flow.async_step_user,
            _app_callback_url(form_result),
            _token_session(error=RuntimeError("bug")),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("callback_case", INVALID_CALLBACK_CASES)
async def test_user_rejects_invalid_callback(flow, callback_case):
    """Reject callbacks that are not bound to the user authorization request."""
    form_result = await flow.async_step_user()
    session = _token_session(_tokens())

    result = await _submit(
        flow.async_step_user, _callback_url(form_result, callback_case), session
    )

    assert result["type"] == "form"
    assert result["step_id"] == "user"
    assert result["errors"] == {"base": "invalid_auth"}
    session.post.assert_not_called()


def _start_reauth(flow):
    mock_entry = MagicMock()
    mock_entry.entry_id = "test_entry"
    flow.context = {"entry_id": mock_entry.entry_id}
    flow.hass.config_entries.async_get_entry.return_value = mock_entry
    return flow.async_step_reauth({})


@pytest.mark.asyncio
async def test_reauth_flow_can_move_an_entry_to_the_new_login(flow):
    form_result = await _start_reauth(flow)

    assert form_result["type"] == "form"
    assert form_result["step_id"] == "reauth_confirm"

    session = _token_session(_tokens("new-mock"))
    hint = await _submit(flow.async_step_reauth_confirm, LOGIN_PAGE, session)
    assert hint["step_id"] == "copy_address"

    result = await _submit(
        flow.async_step_copy_address, _app_callback_url(form_result), session
    )

    assert result["type"] == "abort"
    assert result["reason"] == "reauth_successful"
    assert result["data"]["login_provider"] == ONEWELCOME.key
    assert result["data"]["token"]["access_token"] == "new-mock-access-token"


@pytest.mark.asyncio
async def test_reauth_flow_accepts_the_old_login(flow):
    form_result = await _start_reauth(flow)

    result = await _submit(
        flow.async_step_reauth_confirm,
        _callback_url(form_result),
        _token_session(_tokens("new-mock")),
    )

    assert result["type"] == "abort"
    assert result["data"]["login_provider"] == AKAMAI.key


@pytest.mark.asyncio
@pytest.mark.parametrize("callback_case", INVALID_CALLBACK_CASES)
async def test_reauth_rejects_invalid_callback(flow, callback_case):
    """Reject callbacks that are not bound to the reauthorization request."""
    form_result = await _start_reauth(flow)
    session = _token_session(_tokens())

    result = await _submit(
        flow.async_step_reauth_confirm,
        _callback_url(form_result, callback_case),
        session,
    )

    assert result["type"] == "form"
    assert result["errors"] == {"base": "invalid_auth"}
    session.post.assert_not_called()

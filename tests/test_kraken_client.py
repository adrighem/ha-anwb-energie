"""Test the exchange of an ANWB access token for a Kraken token."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# Import the coordinator tests first: they install the Home Assistant mocks.
from tests.test_coordinator import ConfigEntryAuthFailed, UpdateFailed, _FakeResponse

# isort: split
from custom_components.anwb_energie_account import kraken_client
from custom_components.anwb_energie_account.const import KRAKEN_TOKEN_URL

DELAYS = (2.0, 5.0, 10.0, 20.0, 30.0)


def _client(*responses):
    auth = MagicMock()
    auth.async_get_access_token = AsyncMock(return_value="anwb-access-token")
    auth.websession.post = MagicMock(side_effect=list(responses))
    return kraken_client.KrakenClient(auth), auth.websession.post


def _granted():
    return _FakeResponse({"accessToken": "kraken-token", "expiresIn": 3600}, status=201)


async def _fetch(client):
    with patch.object(kraken_client.asyncio, "sleep", new_callable=AsyncMock) as sleep:
        return await client.async_fetch_token(), [c.args[0] for c in sleep.call_args_list]


@pytest.mark.asyncio
async def test_accepted_access_token_is_exchanged_at_once():
    client, post = _client(_granted())

    token, waits = await _fetch(client)

    assert token == "kraken-token"
    assert waits == []
    post.assert_called_once_with(
        KRAKEN_TOKEN_URL, headers={"Authorization": "Bearer anwb-access-token"}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403])
async def test_fresh_access_token_is_retried_until_anwb_accepts_it(status):
    client, post = _client(_FakeResponse(None, status), _FakeResponse(None, status), _granted())

    token, waits = await _fetch(client)

    assert token == "kraken-token"
    assert waits == list(DELAYS[:2])
    assert post.call_count == 3


@pytest.mark.asyncio
async def test_lasting_refusal_asks_for_a_new_login():
    client, post = _client(*[_FakeResponse(None, 401) for _ in range(1 + len(DELAYS))])

    with pytest.raises(ConfigEntryAuthFailed, match="Failed to get kraken token"):
        await _fetch(client)

    assert post.call_count == 1 + len(DELAYS)


@pytest.mark.asyncio
async def test_server_error_is_not_retried_as_a_refusal():
    client, post = _client(_FakeResponse(None, 503))

    with pytest.raises(UpdateFailed, match="Failed to fetch Kraken token"):
        await _fetch(client)

    post.assert_called_once()

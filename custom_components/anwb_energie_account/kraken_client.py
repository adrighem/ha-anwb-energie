"""Requests that need the Kraken token service or the Kraken GraphQL API."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from aiohttp.client_exceptions import ClientError
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.update_coordinator import UpdateFailed

from .api import AsyncConfigEntryAuth
from .const import GRAPHQL_URL, KRAKEN_TOKEN_URL
from .errors import KrakenTokenExpired
from .kraken_graphql import is_auth_error_payload

_ACCOUNT_INFO_QUERY = """{
  viewer {
    accounts {
      number
      ... on AccountType {
        properties {
          address
        }
      }
    }
  }
}"""


def _graphql_headers(token: str | None) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }


class KrakenClient:
    """Talk to Kraken on behalf of one config entry."""

    def __init__(self, auth: AsyncConfigEntryAuth) -> None:
        """Initialize with the OAuth session of the config entry."""
        self._auth = auth

    async def async_fetch_token(self) -> str:
        """Exchange the ANWB access token for a Kraken token."""
        try:
            access_token = await self._auth.async_get_access_token()
        except ClientError as err:
            if getattr(err, "status", None) in (400, 401, 403):
                raise ConfigEntryAuthFailed("Failed to get access token") from err
            raise UpdateFailed(f"Network error fetching access token: {err}") from err

        session = self._auth.websession
        headers = {"Authorization": f"Bearer {access_token}"}

        try:
            async with session.post(KRAKEN_TOKEN_URL, headers=headers) as resp:
                if resp.status in (401, 403):
                    raise ConfigEntryAuthFailed("Failed to get kraken token")
                resp.raise_for_status()
                data = await resp.json()
                return data["accessToken"]
        except ClientError as err:
            if getattr(err, "status", None) in (401, 403):
                raise ConfigEntryAuthFailed("Failed to get kraken token") from err
            raise UpdateFailed(f"Failed to fetch Kraken token: {err}") from err

    async def async_fetch_account_info(self, token: str) -> dict[str, str]:
        """Return the number and address of the first account."""
        session = self._auth.websession

        try:
            async with session.post(
                GRAPHQL_URL,
                json={"query": _ACCOUNT_INFO_QUERY, "variables": {}},
                headers=_graphql_headers(token),
            ) as resp:
                if resp.status in (401, 403):
                    raise KrakenTokenExpired(
                        "Kraken token expired or invalid fetching account number"
                    )
                resp.raise_for_status()
                return _parse_account_info(await resp.json())
        except ClientError as err:
            if getattr(err, "status", None) in (401, 403):
                raise KrakenTokenExpired(
                    "Kraken token expired or invalid fetching account number"
                ) from err
            raise UpdateFailed(f"Failed to fetch account number: {err}") from err

    async def async_post_daily_costs(
        self,
        token: str | None,
        query: str,
        variables: Mapping[str, Any],
    ) -> Any:
        """Return the response payload of one page of a daily costs query."""
        try:
            async with self._auth.websession.post(
                GRAPHQL_URL,
                json={"query": query, "variables": dict(variables)},
                headers=_graphql_headers(token),
            ) as resp:
                status = resp.status
                if status in (401, 403):
                    raise KrakenTokenExpired(
                        f"Kraken token expired or invalid fetching daily costs (HTTP {status})"
                    )
                resp.raise_for_status()
                return await resp.json()
        except ClientError as err:
            status = getattr(err, "status", None)
            if status in (401, 403):
                raise KrakenTokenExpired(
                    f"Kraken token expired or invalid fetching daily costs (HTTP {status})"
                ) from err
            raise


def _parse_account_info(data: Mapping[str, Any]) -> dict[str, str]:
    errors = data.get("errors") or []
    if errors:
        if is_auth_error_payload(data):
            raise KrakenTokenExpired(
                "Kraken token expired or invalid fetching account number"
            )

        messages = [
            str(error.get("message"))
            for error in errors
            if isinstance(error, dict) and error.get("message")
        ]
        message = "; ".join(messages) if messages else "unknown error"
        raise UpdateFailed(f"GraphQL error fetching account number: {message}")

    payload = data.get("data") or {}
    viewer = payload.get("viewer") or {}
    accounts = viewer.get("accounts", [])
    if not accounts:
        raise UpdateFailed("No active accounts found")

    account = accounts[0]
    number = account.get("number", "unknown")
    address = ""
    properties = account.get("properties", [])
    if properties and isinstance(properties, list) and properties[0].get("address"):
        address = properties[0]["address"]

    return {"number": number, "address": address}

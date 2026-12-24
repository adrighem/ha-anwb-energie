"""Decide whether earlier data may stand in for a failed DNS lookup."""

from __future__ import annotations

from datetime import datetime, timedelta

from homeassistant.helpers.update_coordinator import UpdateFailed

_DNS_FAILURE_MARKERS = (
    "dns",
    "getaddrinfo failed",
    "name or service not known",
    "name resolution",
    "nodename nor servname",
    "temporary failure in name resolution",
)
_MAX_DATA_AGE = timedelta(hours=24)


def _is_dns_failure(err: Exception) -> bool:
    """Return whether an exception chain looks like a DNS failure."""
    current: BaseException | None = err
    while current is not None:
        message = str(current).lower()
        if any(marker in message for marker in _DNS_FAILURE_MARKERS):
            return True
        current = current.__cause__ or current.__context__
    return False


def may_reuse_data_after(
    err: Exception,
    last_success: datetime | None,
    now: datetime,
) -> bool:
    """Return whether data from ``last_success`` is recent enough to reuse."""
    if (
        last_success is None
        or not isinstance(err, UpdateFailed)
        or not _is_dns_failure(err)
    ):
        return False

    if now.tzinfo is None and last_success.tzinfo is not None:
        now = now.replace(tzinfo=last_success.tzinfo)
    elif now.tzinfo is not None and last_success.tzinfo is None:
        last_success = last_success.replace(tzinfo=now.tzinfo)

    return now - last_success <= _MAX_DATA_AGE

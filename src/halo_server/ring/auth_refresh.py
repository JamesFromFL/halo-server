# SPDX-License-Identifier: GPL-3.0-or-later
# Adapted from JamesFromFL/halo-gtk c2f99aa3c8da3f75181a23201c53fcb972203309.
"""Halo policy around the Ring SDK's shared token rotation."""

from __future__ import annotations

import contextlib
import json
import random
import time
from contextvars import ContextVar

from ring_doorbell.exceptions import AuthenticationError, RingError


class RingSignInRequired(AuthenticationError):
    """The OAuth endpoint explicitly rejected the saved Ring grant."""

    def __init__(self):
        super().__init__("Ring sign-in needed")


async def check_refresh_response(response) -> None:
    """Validate the bounded, cached body before the SDK can replace its token.

    The SDK owns 429 and 5xx classification before parsing. It still accepts
    a response missing the refresh grant, and does not distinguish revoked
    grants from other 4xx errors. Apply this only to refreshes.
    """
    status = response.status
    if status == 429 or status >= 500:
        return
    if status == 401:
        raise RingSignInRequired()
    if status not in (200, 400, 403):
        raise RingError("Ring token refresh unavailable")
    try:
        payload = json.loads(await response.text())
    except (UnicodeError, ValueError):
        raise RingError("Invalid Ring token refresh response") from None
    if isinstance(payload, dict) and payload.get("error") == "invalid_grant":
        raise RingSignInRequired()
    if (
        status != 200
        or not isinstance(payload, dict)
        or "error" in payload
        or not all(
            isinstance(payload.get(key), str) and payload[key].strip()
            for key in ("access_token", "refresh_token")
        )
    ):
        raise RingError("Incomplete Ring token refresh response")


_registration_owner = ContextVar("ring_registration_owner", default=None)
_put_sent = ContextVar("ring_sdk_put_sent", default=None)


@contextlib.contextmanager
def _bind(variable, value):
    token = variable.set(value)
    try:
        yield
    finally:
        variable.reset(token)


def registration_owner(current):
    """Fence even a registration replay made inside the SDK after a refresh."""
    return _bind(_registration_owner, current)


def check_sdk_attempt(method: str) -> None:
    current = _registration_owner.get()
    if current is not None and not current():
        raise RingError("Ring push registration retired")
    # Auth retries all methods on 401. A camera control must be sent at
    # most once. An expiry detected before sending still permits one PUT.
    if method == "PUT" and _put_sent.get() is not None:
        if _put_sent.get():
            raise RingError("Ring camera command refused")
        _put_sent.set(True)


def install_serialized_auth_refresh(auth) -> None:
    """Let the SDK serialize rotations and coalesce concurrent successes.

    The SDK retries queued refreshes after failure. Run Halo's rejection and
    backoff checks inside its lock so those callers cannot flood Ring. Only
    Halo's separate bounded REST transport needs a stale-request generation.
    """
    if getattr(auth, "_halo_refresh_serialized", False):
        return
    request_token = getattr(auth, "_request_token", None)
    if not callable(request_token):
        return
    auth._halo_refresh_generation = 0
    auth._halo_sign_in_needed = False
    last_result = None
    retry_at = 0.0
    delay = 0.5
    generation = ContextVar("ring_request_refresh_generation", default=None)

    def request_scope():
        return _bind(generation, auth._halo_refresh_generation)

    async def guarded_token(data, headers, *, login=False):
        nonlocal last_result, retry_at, delay
        if login:
            return await request_token(data, headers, login=True)
        if auth._halo_sign_in_needed:
            raise RingSignInRequired()
        observed = generation.get()
        if observed is not None and observed != auth._halo_refresh_generation:
            return last_result
        if time.monotonic() < retry_at:
            raise RingError("Ring token refresh backing off")
        try:
            last_result = await request_token(data, headers)
        except RingSignInRequired:
            auth._halo_sign_in_needed = True
            raise
        except Exception:
            retry_at = time.monotonic() + random.uniform(delay * 0.8, delay)
            delay = min(5.0, 2 * delay)
            raise
        retry_at = 0.0
        delay = 0.5
        auth._halo_refresh_generation += 1
        return last_result

    original_query = auth.async_query

    async def guarded_query(*args, **kwargs):
        if auth._halo_sign_in_needed:
            raise RingSignInRequired()
        with _bind(_put_sent, False):
            return await original_query(*args, **kwargs)

    auth._request_token = guarded_token
    auth._halo_auth_request_scope = request_scope
    auth.async_query = guarded_query
    auth._halo_refresh_serialized = True

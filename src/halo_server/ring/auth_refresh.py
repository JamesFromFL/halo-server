# SPDX-License-Identifier: GPL-3.0-or-later
# Adapted from JamesFromFL/halo-gtk c2f99aa3c8da3f75181a23201c53fcb972203309.
"""Single shared SDK token rotation owner for camera and hub requests."""

from __future__ import annotations

import asyncio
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

    ring-doorbell 0.9.14 parses even a 503 as an OAuth response. In particular,
    a proxy error must never be mistaken for an account rejection. Only apply
    this to refresh grants, not interactive sign-in or individual API calls.
    """
    status = response.status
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


def install_serialized_auth_refresh(auth) -> None:
    """Serialize token rotation and deduplicate stale in-flight request refreshes."""
    if getattr(auth, "_halo_refresh_serialized", False):
        return

    original_refresh = getattr(auth, "async_refresh_tokens", None)
    if not callable(original_refresh):
        return
    refresh_lock = asyncio.Lock()
    auth._halo_refresh_generation = 0
    auth._halo_sign_in_needed = False
    last_result = None
    retry_at = 0.0
    delay = 0.5
    request_refresh_generation: ContextVar[int | None] = ContextVar(
        "ring_request_refresh_generation",
        default=None,
    )

    @contextlib.contextmanager
    def request_scope():
        """Capture the token generation before either SDK or bounded image I/O."""
        token = request_refresh_generation.set(auth._halo_refresh_generation)
        try:
            yield
        finally:
            request_refresh_generation.reset(token)

    async def serialized_refresh():
        nonlocal last_result, retry_at, delay
        observed_refreshes = auth._halo_refresh_generation
        request_generation = request_refresh_generation.get()
        async with refresh_lock:
            if auth._halo_sign_in_needed:
                raise RingSignInRequired()
            if (
                request_generation is not None
                and auth._halo_refresh_generation != request_generation
            ):
                return last_result
            if auth._halo_refresh_generation != observed_refreshes:
                return last_result
            if time.monotonic() < retry_at:
                raise RingError("Ring token refresh backing off")
            try:
                last_result = await original_refresh()
            except RingSignInRequired:
                # Every integration shares this auth object, including requests
                # queued on the lock before we learned the grant was revoked.
                auth._halo_sign_in_needed = True
                raise
            except Exception:
                # Share backoff across event, inventory and control requests.
                retry_at = time.monotonic() + random.uniform(delay * 0.8, delay)
                delay = min(5.0, 2 * delay)
                raise
            retry_at = 0.0
            delay = 0.5
            auth._halo_refresh_generation += 1
            return last_result

    auth.async_refresh_tokens = serialized_refresh
    auth._halo_auth_request_scope = request_scope
    original_query = getattr(auth, "async_query", None)
    if callable(original_query):

        async def generation_tracked_query(*args, **kwargs):
            if auth._halo_sign_in_needed:
                raise RingSignInRequired()
            with request_scope():
                return await original_query(*args, **kwargs)

        auth.async_query = generation_tracked_query
    auth._halo_refresh_serialized = True

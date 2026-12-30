# SPDX-License-Identifier: GPL-3.0-or-later
"""Per-listener compatibility for the pinned Ring legacy Web Push receiver."""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import random
import re
import time
from collections import deque
from importlib.metadata import PackageNotFoundError, version

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.asymmetric import ec
from firebase_messaging import FcmPushClient, FcmRegisterConfig
from http_ece import ECEException
from ring_doorbell import RingEventListener
from ring_doorbell.const import (
    API_URI,
    API_VERSION,
    FCM_API_KEY,
    FCM_APP_ID,
    FCM_PROJECT_ID,
    FCM_RING_SENDER_ID,
    PUSH_ACTION_INTERCOM_UNLOCK,
    SUBSCRIPTION_ENDPOINT,
)

from halo_server.ring.auth_refresh import RingSignInRequired, registration_owner
from halo_server.ring.push_health import PushHealth
from halo_server.sdk_contracts import RING_VERSION

_log = logging.getLogger(__name__)
RENEWAL_TIMEOUT = 30.0
RENEWAL_BACKOFF = (5.0, 10.0)


class RingPushCompatibilityError(RuntimeError):
    """The installed SDK does not provide the reviewed listener contract."""


class _InvalidPushHeader(ValueError):
    """An incoming encryption header is invalid; never retain its value."""


def _header_parameter(header: str, name: str) -> str:
    """Select exactly one named parameter from the legacy Web Push header."""
    if len(header) > 4096 or not header.isascii() or not header.expandtabs(1).isprintable():
        raise _InvalidPushHeader("invalid-push-header")
    selected = None
    for group in header.split(","):
        seen = set()
        for part in group.split(";"):
            key, sep, value = part.partition("=")
            key, value = key.strip().lower(), value.strip()
            if not key or not sep or key in seen:
                raise _InvalidPushHeader("invalid-push-header")
            seen.add(key)
            if value.startswith('"') and value.endswith('"'):
                value = value[1:-1]
            if not value or '"' in value or '"' in key:
                raise _InvalidPushHeader("invalid-push-header")
            if key == name:
                if selected is not None:
                    raise _InvalidPushHeader("invalid-push-header")
                selected = value
    if selected is None:
        raise _InvalidPushHeader("invalid-push-header")
    return selected


def _canonical_header(value: str, expected_bytes: int) -> str:
    max_chars = 4 * ((expected_bytes + 2) // 3)
    if not isinstance(value, str) or not 1 <= len(value) <= max_chars:
        raise _InvalidPushHeader("invalid-push-header")
    if re.fullmatch(r"[A-Za-z0-9_-]+={0,2}", value, flags=re.ASCII) is None:
        raise _InvalidPushHeader("invalid-push-header")
    unpadded = value.rstrip("=")
    padded = unpadded + "=" * (-len(unpadded) % 4)
    try:
        decoded = base64.b64decode(padded, altchars=b"-_", validate=True)
    except (binascii.Error, ValueError):
        raise _InvalidPushHeader("invalid-push-header") from None
    if len(decoded) != expected_bytes:
        raise _InvalidPushHeader("invalid-push-header")
    canonical = base64.urlsafe_b64encode(decoded).decode("ascii")
    if value not in (canonical, canonical.rstrip("=")):
        raise _InvalidPushHeader("invalid-push-header")
    if expected_bytes == 65:
        if decoded[0] != 4:
            raise _InvalidPushHeader("invalid-push-header")
        try:
            ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), decoded)
        except ValueError:
            raise _InvalidPushHeader("invalid-push-header") from None
    return canonical


class _HaloFcmPushClient(FcmPushClient):
    def __init__(self, *args, health=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.health = health or PushHealth()
        self._reset_times = deque()

    async def _reset(self):
        # SDK heartbeat resets bypass its sequential error cutoff entirely.
        if not self.do_listen or (self.reset_lock and self.reset_lock.locked()):
            return
        now = time.monotonic()
        while self._reset_times and now - self._reset_times[0] >= 300:
            self._reset_times.popleft()
        if len(self._reset_times) >= 3:
            self._terminate()
            return
        self._reset_times.append(now)
        self.health.count("transport_resets")
        await super()._reset()

    async def stop(self):
        # SDK 0.4.5 does not initialize its stop lock until start(), and
        # stop() cancels tasks without waiting for their transport teardown.
        if self.stopping_lock is not None:
            await super().stop()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)

    def _app_data_by_key(self, p, key, do_not_raise=False):
        if key not in {"crypto-key", "encryption", "subtype"}:
            return super()._app_data_by_key(p, key, do_not_raise)
        values = [field.value for field in p.app_data if field.key == key]
        if len(values) != 1:
            raise _InvalidPushHeader("invalid-push-header")
        if key == "subtype":
            if values[0] != self.credentials["gcm"]["app_id"]:
                raise _InvalidPushHeader("invalid-push-header")
            return values[0]
        # 0.4.5 removes a fixed prefix before decoding. Give it just the
        # requested parameter without rewriting the original protobuf.
        name = "dh" if key == "crypto-key" else "salt"
        return f"{name}={_header_parameter(values[0], name)}"

    @staticmethod
    def _decrypt_raw_data(credentials, crypto_key_str, salt_str, raw_data):
        # Legacy aesgcm headers use RFC 7515 base64url without padding. Keep
        # compatibility with padded senders, then retain the SDK's authenticated
        # ECDH/AES-GCM decryption and its existing credential handling.
        crypto_key = _canonical_header(crypto_key_str, 65)
        salt = _canonical_header(salt_str, 16)
        return FcmPushClient._decrypt_raw_data(credentials, crypto_key, salt, raw_data)

    def _handle_data_message(self, msg):
        self.health.count("messages")
        try:
            return super()._handle_data_message(msg)
        except _InvalidPushHeader:
            # Returning lets the SDK acknowledge this malformed message rather
            # than redeliver it indefinitely. No payload or identifier is logged.
            self.health.count("header_rejected")
            self._log_warn_with_limit("Ignoring malformed Ring push encryption header")
        except (ECEException, InvalidTag):
            self.health.count("payload_rejected")
            self._log_warn_with_limit("Ignoring unreadable Ring push payload")

    def _log_warn_with_limit(self, msg, *args):
        # The SDK includes a persistent ID in its non-JSON payload warning.
        if msg == "Failed to decrypt data for message %s":
            return super()._log_warn_with_limit("Ring push payload was not JSON")
        return super()._log_warn_with_limit(msg, *args)


class _HaloRingEventListener(RingEventListener):
    """Keep the pinned SDK parsers but never log raw event data or IDs."""

    def __init__(self, *args, health, current, **kwargs):
        super().__init__(*args, **kwargs)
        self.health = health
        self.current = current

    def _create_receiver(self):
        self._receiver = _HaloFcmPushClient(
            self._on_notification,
            FcmRegisterConfig(FCM_PROJECT_ID, FCM_APP_ID, FCM_API_KEY, FCM_RING_SENDER_ID),
            self._credentials,
            self._credentials_updated_cb,
            config=self._config,
            health=self.health,
            http_client_session=self._ring.auth.session,
        )
        return self._receiver

    async def start(self, *, timeout=10):
        # Keep the SDK's serialized startup, registration and login check.
        # Its default start returns True during a five-minute registration
        # outage. Only Halo supervises retries and publishes event readiness.
        async with self._lifecycle_lock:
            if self.started:
                return self.connected
            if not self.current() or not await self._start_locked(timeout):
                return False
            if not self.connected or not self.current():
                return False
            self.session_refresh_task = asyncio.create_task(self._renew_periodically())
            return True

    async def _stop_locked(self, *, clear_callbacks):
        # The SDK clears the receiver reference before awaiting stop. Preserve
        # ownership for Halo's bounded retry if stop fails or is interrupted.
        if self._receiver is not None and self._receiver_start_called:
            await self._receiver.stop()
            self._receiver_start_called = False
        await super()._stop_locked(clear_callbacks=clear_callbacks)

    def _credentials_updated_cb(self, creds):
        if self.current():
            super()._credentials_updated_cb(creds)

    async def add_subscription_to_ring(self, token):
        # Mirror the SDK's PATCH without logging response bodies. Fence stale
        # receivers even if Auth rotates a token and retries inside async_query.
        self.subscribed = False
        if not self.current():
            return
        if not self._ring.session:
            await self._ring.async_create_session()
            if not self.current():
                return
        device = {
            "metadata": {
                "api_version": API_VERSION,
                "device_model": self._device_model,
                "pn_dict_version": "2.0.0",
                "pn_service": "fcm",
            },
            "os": "android",
            "push_notification_token": token,
        }
        auth = self._ring.auth

        with registration_owner(lambda: self.current() and self._ring.auth is auth):
            response = await auth.async_query(
                API_URI + SUBSCRIPTION_ENDPOINT,
                method="PATCH",
                json={"device": device},
                raise_for_status=False,
            )
        if not self.current() or self._ring.auth is not auth:
            return
        if response.status_code in {401, 403}:
            self.health.halt("account-required")
        elif response.status_code == 204:
            if not self._ring.devices_data:
                await self._ring.async_update_devices()
            self.subscribed = self.current()

    async def _renew_periodically(self):
        previous = self._ring.session_refresh_time
        due = (time.monotonic() if previous is None else previous) + self.SESSION_REFRESH_INTERVAL
        while self.started and self.current():
            remaining = due - time.monotonic()
            if remaining > 0:
                await asyncio.sleep(remaining)
                continue
            if not await self._renew_registration():
                if self.started and self.current():
                    self.health.exhaust()
                return
            # Always use a new full interval, even after a delayed wakeup.
            due = time.monotonic() + self.SESSION_REFRESH_INTERVAL

    async def _renew_registration(self) -> bool:
        created = False
        for delay in (0, *RENEWAL_BACKOFF):
            if delay:
                delay = random.uniform(0.8 * delay, delay)
                self.health.schedule(delay, probe=False)
                await asyncio.sleep(delay)
            if not self.started or not self.current():
                return False
            self.health.registering()
            try:
                async with asyncio.timeout(RENEWAL_TIMEOUT):
                    if not created:
                        await self._ring.async_create_session()
                        created = True
                    if not self.started or not self.current() or not self.fcm_token:
                        return False
                    await self.add_subscription_to_ring(self.fcm_token)
                    success = self.subscribed
            except RingSignInRequired:
                self.health.halt("account-required")
                success = False
            except Exception:
                success = False
            if not self.started or not self.current():
                return False
            self.health.registered(success, renewal=True)
            if self.health.halted:
                return False
            if success:
                return True
            _log.warning("Ring event registration renewal failed")
        return False

    def _on_notification(self, notification, persistent_id, obj=None):
        if not self.current():
            return
        self.health.count("callbacks")
        try:
            data = notification["data"]
            event = None
            if "gcmData" in data:
                legacy = json.loads(data["gcmData"])
                if "ding" in legacy or legacy.get("action") == PUSH_ACTION_INTERCOM_UNLOCK:
                    event = self._get_legacy_ring_event(legacy)
            elif data.get("android_config") is not None and data.get("data") is not None:
                # The SDK logs the complete payload if neither ID exists.
                fields = json.loads(data["data"])["event"]
                if (
                    fields["ding"].get("id") is not None
                    or fields.get("eventito", {}).get("timestamp") is not None
                ):
                    event = self._get_ring_event(data)
            if event is None:
                self.health.count("parse_rejected")
                return
            self._check_is_update(event)
        except Exception:
            self.health.count("parse_rejected")
            return
        for callback in self._callbacks.values():
            try:
                callback(event)
            except Exception:
                self.health.count("callback_failures")


def create_ring_event_listener(
    ring, credentials, updated, *, config, health=None, current=lambda: True
):
    """Install an isolated receiver while preserving the SDK's listener lifecycle."""
    try:
        compatible = (
            version("ring-doorbell") == RING_VERSION and version("firebase-messaging") == "0.4.5"
        )
    except PackageNotFoundError:
        compatible = False
    if not compatible:
        raise RingPushCompatibilityError("unsupported-ring-push-contract")

    return _HaloRingEventListener(
        ring, credentials, updated, config=config, health=health or PushHealth(), current=current
    )

# SPDX-License-Identifier: GPL-3.0-or-later
"""Content-free, account-local observations across Ring push receiver replacements."""

import math
import threading
import time


class PushHealth:
    """Only fixed counters and monotonic ages cross the listener thread boundary."""

    def __init__(self):
        self._lock = threading.Lock()
        self._registration = "pending"
        self._registered_at = None
        self._renewed_at = None
        self._callback_at = None
        self._event_at = None
        self._retry_state = "idle"
        self._retry_at = None
        self._retry_exhausted = False
        self._counts = dict.fromkeys(
            (
                "registration_attempts",
                "registration_failures",
                "renewals",
                "renewal_failures",
                "reconnects",
                "transport_resets",
                "messages",
                "header_rejected",
                "payload_rejected",
                "callbacks",
                "parse_rejected",
                "parsed",
                "callback_failures",
            ),
            0,
        )

    def count(self, name: str) -> None:
        with self._lock:
            self._counts[name] += 1
            if name == "callbacks":
                self._callback_at = time.monotonic()
            elif name == "parsed":
                self._event_at = time.monotonic()

    def registering(self) -> None:
        with self._lock:
            self._registration = "pending"
            self._retry_state = "registering"
            self._retry_at = None
            self._counts["registration_attempts"] += 1

    def registered(self, success: bool, *, renewal: bool = False) -> None:
        with self._lock:
            self._registration = "registered" if success else "failed"
            if success:
                self._retry_exhausted = False
                self._retry_state = "idle"
                self._registered_at = time.monotonic()
                if renewal:
                    self._renewed_at = self._registered_at
                    self._counts["renewals"] += 1
            else:
                self._counts["registration_failures"] += 1
                if renewal:
                    self._counts["renewal_failures"] += 1

    @property
    def exhausted(self) -> bool:
        with self._lock:
            return self._retry_exhausted

    def exhaust(self) -> None:
        with self._lock:
            self._retry_exhausted = True

    def schedule(self, delay, *, probe):
        with self._lock:
            self._retry_exhausted = probe
            self._retry_state = "probe" if probe else "backoff"
            self._retry_at = time.monotonic() + delay

    def halt(self, reason):
        with self._lock:
            self._retry_exhausted = True
            self._retry_state = reason
            self._retry_at = None

    @property
    def halted(self):
        with self._lock:
            return self._retry_state in {"account-required", "cleanup-failed"}

    def stopped(self):
        with self._lock:
            if self._retry_at is not None:
                self._retry_state = "idle"
                self._retry_at = None

    def snapshot(self) -> dict:
        with self._lock:
            now = time.monotonic()

            def age(instant):
                return max(0, int(now - instant)) if instant is not None else None

            return {
                **self._counts,
                "registration": self._registration,
                "registration_age_seconds": age(self._registered_at),
                "last_renewal_age_seconds": age(self._renewed_at),
                "last_callback_age_seconds": age(self._callback_at),
                "last_event_age_seconds": age(self._event_at),
                "retry_exhausted": self._retry_exhausted,
                "retry_state": self._retry_state,
                "next_retry_in_seconds": None
                if self._retry_at is None
                else max(0, math.ceil(self._retry_at - now)),
            }

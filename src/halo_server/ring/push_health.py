# SPDX-License-Identifier: GPL-3.0-or-later
"""Content-free, account-local observations across Ring push receiver replacements."""

import threading
import time


class PushHealth:
    """Only fixed counters and monotonic ages cross the listener thread boundary."""

    def __init__(self):
        self._lock = threading.Lock()
        self._registration = "pending"
        self._registered_at = None
        self._callback_at = None
        self._retry_exhausted = False
        self._counts = dict.fromkeys(
            (
                "registration_attempts",
                "registration_failures",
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

    def registering(self) -> None:
        with self._lock:
            self._registration = "pending"
            self._counts["registration_attempts"] += 1

    def registered(self, success: bool) -> None:
        with self._lock:
            self._registration = "registered" if success else "failed"
            if success:
                self._registered_at = time.monotonic()
            else:
                self._counts["registration_failures"] += 1

    def exhaust(self) -> None:
        with self._lock:
            self._retry_exhausted = True

    def snapshot(self) -> dict:
        with self._lock:
            now = time.monotonic()

            def age(instant):
                return max(0, int(now - instant)) if instant is not None else None

            return {
                **self._counts,
                "registration": self._registration,
                "registration_age_seconds": age(self._registered_at),
                "last_callback_age_seconds": age(self._callback_at),
                "retry_exhausted": self._retry_exhausted,
            }

"""Bounded, content-free owner activity fenced by the Ring account epoch."""

from __future__ import annotations

import contextlib
import re
from itertools import islice

from halo_server.api.events import EventJournal, EventJournalError

CAPACITY = 256
OWNER_ACTIONS = frozenset(
    {
        "login",
        "logout",
        "configuration_set",
        "live_smoothing_set",
        "devices_monitoring_set",
        "devices_keypad_policy_set",
        "devices_keypad_brightness_set",
        "devices_keypad_lock_set",
        "devices_light_policy_set",
        "devices_light_set",
        "devices_chime_policy_set",
        "devices_chime_set",
        "devices_alarm_policy_set",
        "devices_alarm_mode_set",
        "devices_bridge_set",
        "devices_bridge_publication_set",
        "devices_bridge_pairing_reveal",
        "devices_bridge_pairing_reset",
        "camera_control",
        "camera_privacy_set",
        "homekit_select",
        "homekit_recording_permission",
        "homekit_recording_warm",
        "homekit_pairing_reveal",
        "homekit_pairing_reset",
        "plugin_pair",
        "plugin_revoke",
        "shutdown",
    }
)
OUTCOMES = frozenset({"accepted", "rejected", "unknown", "pending", "completed"})


class OwnerActivity:
    """No arbitrary messages, arguments, identifiers, or credentials are accepted."""

    def __init__(self, scope_provider):
        self._journal = EventJournal(max_events=CAPACITY)
        self._journal.bind_scope(scope_provider)

    def reset(self):
        self._journal.reset()

    @property
    def epoch(self):
        return self._journal.epoch

    def record(
        self, category, action, outcome, *, camera_id=None, device_id=None, expected_scope=None
    ):
        allowed = (
            category == "owner"
            and action in OWNER_ACTIONS
            and outcome in OUTCOMES
            or category == "connection"
            and action == "ring_events"
            and outcome in {"offline", "connecting", "connected", "disconnected", "error"}
            or category == "event"
            and action in {"motion", "doorbell"}
            and outcome == "received"
        )
        if not allowed:
            raise ValueError("Unknown owner activity category")
        if camera_id is not None and (
            not isinstance(camera_id, str) or not 1 <= len(camera_id) <= 128
        ):
            camera_id = None
        payload = {"action": action, "outcome": outcome}
        if (
            category == "owner"
            and action.startswith("devices_")
            and isinstance(device_id, str)
            and re.fullmatch("[0-9a-f]{64}", device_id)
        ):
            payload["device_id"] = device_id
        # A retired account must never publish into its successor's feed.
        with contextlib.suppress(EventJournalError):
            self._journal.publish(
                category,
                camera_id=camera_id,
                payload=payload,
                expected_scope=expected_scope,
            )

    def snapshot(self, *, offset=0, limit=CAPACITY):
        journal = self._journal
        journal.sync_authority()
        end = max(0, len(journal._events) - offset)
        # All access is on the daemon event loop. Copy only the bounded allowlist.
        return {
            "epoch": journal.epoch,
            "cursor": journal.latest_sequence,
            "capacity": CAPACITY,
            "truncated": journal.latest_sequence > CAPACITY,
            "entries": [
                {
                    "sequence": event.sequence,
                    "at": event.emitted_at,
                    "category": event.type,
                    "action": event.payload["action"],
                    "outcome": event.payload["outcome"],
                    "camera_id": event.camera_id,
                    **(
                        {"device_id": event.payload["device_id"]}
                        if "device_id" in event.payload
                        else {}
                    ),
                }
                for event in islice(journal._events, max(0, end - limit), end)
            ],
        }

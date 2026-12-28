"""One-use permissions for real events. This module owns no media or timers."""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, replace

from halo_server.homekit.models import HomeKitOperationError, MediaScope
from halo_server.media.recording import RecordingConfiguration

EVENT_OPEN_SECONDS = 12.0


@dataclass(frozen=True)
class RecordingAuthority:
    active: bool
    audio_active: bool
    configuration: RecordingConfiguration | None
    owner_opt_in: bool = False
    recording_supported: bool = False

    def __post_init__(self):
        if (
            any(
                type(value) is not bool
                for value in (
                    self.active,
                    self.audio_active,
                    self.owner_opt_in,
                    self.recording_supported,
                )
            )
            or self.configuration is not None
            and not isinstance(self.configuration, RecordingConfiguration)
        ):
            raise HomeKitOperationError("invalid_configuration")

    @property
    def effective_configuration(self):
        if self.configuration is None:
            return None
        return self.configuration if self.audio_active else replace(self.configuration, audio=None)

    @property
    def capture_signature(self):
        # A running job has a frozen output format. New formats apply to later jobs.
        return (
            self.active,
            self.audio_active,
            self.owner_opt_in,
            self.recording_supported,
            self.configuration is not None,
        )

    @property
    def recording_allowed(self):
        return (
            self.active
            and self.owner_opt_in
            and self.recording_supported
            and self.configuration is not None
        )


@dataclass(frozen=True)
class RecordingStatus:
    state: str


@dataclass(frozen=True)
class _Permission:
    scope: MediaScope
    generation: int
    trigger_number: int
    event_at: float
    expires: float
    configuration: RecordingConfiguration


class RecordingPolicyOwner:
    """Match a distinct Ring trigger to a single request from the current Home hub.

    There is no reference to an acquisition API here. A notification, saved
    preference, inventory refresh or restart cannot open or renew a camera.
    """

    def __init__(self, controller, authority, *, clock=time.monotonic):
        self.controller, self._authority = controller, authority
        self._clock = clock
        self._boot = None
        self._pending = {}
        self._last_trigger = {}

    @property
    def warm_budget(self):
        # Compatibility with older administration clients. No warm slots exist.
        return {"capacity": 0, "reserved": 0}

    def _allowed(self, boot, scope):
        if boot is None or self._boot != boot:
            return None
        state = self._authority(scope)
        if not isinstance(state, RecordingAuthority) or not state.recording_allowed:
            return None
        configuration = state.effective_configuration
        try:
            self.controller.authorize(boot, scope, "recording")
            if configuration.audio is not None:
                self.controller.authorize(boot, scope, "recording_audio")
        except HomeKitOperationError:
            return None
        return configuration

    def status(self, scope):
        state = self._authority(scope)
        if not isinstance(state, RecordingAuthority) or not state.recording_supported:
            return RecordingStatus("unavailable")
        if not state.owner_opt_in:
            return RecordingStatus("disabled")
        if not state.active:
            return RecordingStatus("unavailable")
        if state.configuration is None:
            return RecordingStatus("waiting_for_format")
        if self._allowed(self._boot, scope) is None:
            return RecordingStatus("unavailable")
        return RecordingStatus("waiting_for_event")

    async def ready(self, boot):
        self._pending.clear()
        self._last_trigger.clear()
        self._boot = boot

    async def retired(self, boot):
        if self._boot == boot:
            await self.close()

    async def close(self):
        self._boot = None
        self._pending.clear()
        self._last_trigger.clear()

    def _prune(self):
        now = self._clock()
        self._pending = {key: value for key, value in self._pending.items() if value.expires > now}
        self._last_trigger = {
            key: stamp
            for key, stamp in self._last_trigger.items()
            if stamp[2] + EVENT_OPEN_SECONDS > now
        }

    async def refresh(self, boot):
        if self._boot == boot:
            self._prune()
            for key, grant in tuple(self._pending.items()):
                if self._allowed(boot, grant.scope) != grant.configuration:
                    del self._pending[key]

    def offer(self, boot, scope, event, *, expires):
        """At most one grant per trigger, including failed/cancelled opens."""
        if self._boot is None or boot != self._boot:
            return
        key = scope.source_key
        self._prune()
        stamp = (event.generation, event.trigger_number, event.event_at)
        if self._last_trigger.get(key, ()) >= stamp:
            return
        self._last_trigger[key] = stamp
        self._pending.pop(key, None)
        now = self._clock()
        if not math.isfinite(expires) or not event.event_at <= now < expires:
            return
        deadline = min(expires, event.end_at, event.event_at + EVENT_OPEN_SECONDS)
        if deadline <= now:
            return
        configuration = self._allowed(boot, scope)
        if configuration is not None:
            self._pending[scope.source_key] = _Permission(
                scope,
                event.generation,
                event.trigger_number,
                event.event_at,
                deadline,
                configuration,
            )
            return True
        return False

    def authorize_open(self, boot, scope, configuration, event):
        self._prune()
        grant = self._pending.get(scope.source_key)
        if (
            grant is None
            or (grant.scope, grant.generation, grant.trigger_number, grant.event_at)
            != (scope, event.generation, event.trigger_number, event.event_at)
            or not event.event_at <= self._clock() < min(grant.expires, event.end_at)
        ):
            raise HomeKitOperationError("not_ready")
        if grant.configuration != configuration or self._allowed(boot, scope) != configuration:
            raise HomeKitOperationError("policy_denied")
        # Spend before any await, including a failed or cancelled acquisition.
        del self._pending[scope.source_key]

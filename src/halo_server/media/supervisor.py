"""Bounded restart supervision for one active Ring media receiver."""

from __future__ import annotations

import asyncio
import logging
import threading
from dataclasses import dataclass
from functools import partial

from halo_server.media.diagnostic_ingress import ScopedDiagnosticTrace
from halo_server.media.ring_media import (
    EncodedFrameAdapterError,
    MediaCompatibilityError,
    RingMediaCleanupError,
    RingStreamReceiver,
)
from halo_server.media.source_budget import MAX_ATTEMPTS

_log = logging.getLogger(__name__)


@dataclass
class _AttemptState:
    active: bool = True
    ended: bool = False


def _end_attempt(callback, state: _AttemptState, attempt: int, error) -> None:
    if state.ended:
        return
    state.active = False
    if callback is not None:
        callback(attempt, error)
    state.ended = True


def _track_media(callback, state: _AttemptState, stop: threading.Event):
    if callback is None:
        return None

    def wrapped(*args, **kwargs):
        if not state.active or stop.is_set():
            return False
        return callback(*args, **kwargs)

    return wrapped


async def supervise_receiver(
    device,
    on_video,
    on_audio,
    stop: threading.Event,
    *,
    receiver_factory=RingStreamReceiver,
    receiver_kwargs: dict | None = None,
    retry_min: float = 1.0,
    retry_max: float = 30.0,
) -> None:
    """Retry transient errors within a finite, owner-approved attempt budget."""
    device_name = getattr(device, "name", "camera")
    backoff = retry_min
    attempt = 0
    base_kwargs = dict(receiver_kwargs or {})
    on_attempt = base_kwargs.pop("on_attempt", None)
    on_attempt_end = base_kwargs.pop("on_attempt_end", None)
    while not stop.is_set() and attempt < MAX_ATTEMPTS:
        attempt += 1
        if on_attempt is not None and on_attempt(attempt) is False:
            return
        if stop.is_set():
            return
        state = _AttemptState()
        attempt_error = None

        attempt_kwargs = dict(base_kwargs)
        if attempt_kwargs.get("diagnostic_trace") is not None:
            attempt_kwargs["diagnostic_trace"] = ScopedDiagnosticTrace(
                attempt_kwargs["diagnostic_trace"],
                lambda state=state: state.active and not stop.is_set(),
                attempt=attempt,
            )
        if on_attempt_end is not None:
            attempt_kwargs["on_terminating"] = partial(_end_attempt, on_attempt_end, state, attempt)
        for callback_name in (
            "on_encoded_video",
            "on_encoded_audio",
            "on_recording_audio",
            "on_encoded_incompatible",
            "on_source_open",
            "on_source_connection",
            "on_source_clock",
            "on_keyframe_requester",
            "on_encoded_ingress",
            "on_receiver_stats",
            "on_audio_gap",
            "on_decoded_audio",
        ):
            if callback_name in attempt_kwargs:
                attempt_kwargs[callback_name] = _track_media(
                    attempt_kwargs[callback_name],
                    state,
                    stop,
                )

        try:
            await receiver_factory(
                device,
                _track_media(on_video, state, stop),
                _track_media(on_audio, state, stop),
                **attempt_kwargs,
            ).receive(stop)
        except (
            asyncio.CancelledError,
            MediaCompatibilityError,
            EncodedFrameAdapterError,
            RingMediaCleanupError,
        ) as exc:
            attempt_error = exc
            raise
        except Exception as exc:  # noqa: BLE001
            attempt_error = exc
            _log.warning("Ring stream failed for %s: %s", device_name, type(exc).__name__)
        else:
            return
        finally:
            _end_attempt(on_attempt_end, state, attempt, attempt_error)

        if stop.is_set() or attempt >= MAX_ATTEMPTS:
            return

        delay = backoff
        _log.warning("Ring stream ended for %s; retrying in %.1fs", device_name, delay)
        elapsed = 0.0
        while elapsed < delay and not stop.is_set():
            interval = min(0.1, delay - elapsed)
            await asyncio.sleep(interval)
            elapsed += interval
        backoff = min(backoff * 2, retry_max)

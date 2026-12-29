"""One bounded, content-free recording observation per current media scope."""

from __future__ import annotations

import math
import secrets
import time
from collections import OrderedDict
from dataclasses import dataclass, field

_FAILURES = frozenset(
    {
        "source_timeout",
        "no_keyframe",
        "audio_alignment",
        "cadence",
        "continuity",
        "encoder",
        "transport",
        "cleanup_pending",
        "source_failed",
        "timeout",
        "invalid_output",
    }
)
_TIMINGS = (
    "push_received",
    "motion_sent",
    "motion_applied",
    "request",
    "request_received",
    "source_ready",
    "first_idr",
    "first_audio",
    "first_fragment",
    "final_fragment",
    "acknowledged",
    "released",
)


@dataclass
class _Run:
    identity: str | None = field(default=None, repr=False)
    trace_id: str | None = None
    trigger_at: float | None = None
    failure_code: str | None = None
    history_ready: bool | None = None
    prebuffer_ms: int | None = None
    timings: dict = field(default_factory=lambda: dict.fromkeys(_TIMINGS))
    opened: float | None = None
    closed: float | None = None
    deadline: float | None = None
    end_reason: str | None = None
    stages: dict = field(default_factory=dict)
    video_delay_ms: int | None = None
    audio_delay_ms: int | None = None

    def observe(self, key, when):
        if (
            self.timings[key] is None
            and self.trigger_at is not None
            and type(when) in (int, float)
            and math.isfinite(when)
            and self.trigger_at <= when <= self.trigger_at + 300
        ):
            self.timings[key] = round((when - self.trigger_at) * 1000)

    def fail(self, code):
        if self.failure_code is None:
            self.failure_code = code if type(code) is str and code in _FAILURES else "source_failed"

    def note(self, stage, outcome):
        previous = self.stages.get(stage)
        self.stages[stage] = {
            "at": time.time(),
            "outcome": outcome,
            "count": 1 if previous is None else previous["count"] + 1,
        }

    @property
    def active(self):
        return self.opened is not None and self.closed is None

    def snapshot(self, now):
        return {
            "trace_id": self.trace_id
            if self.trigger_at is not None and now - self.trigger_at <= 300
            else None,
            "failure_code": self.failure_code,
            "timings_ms": dict(self.timings),
            "history_ready": self.history_ready,
            "prebuffer_ms": self.prebuffer_ms,
            "stages": {key: dict(value) for key, value in self.stages.items()},
            "active": self.active,
            "owner": "homekit_recording" if self.active else None,
            "elapsed_ms": None
            if self.opened is None
            else max(
                0, round(((now if self.closed is None else self.closed) - self.opened) * 1000)
            ),
            "deadline_ms": max(0, round((self.deadline - now) * 1000)) if self.active else None,
            "end_reason": self.end_reason,
            "video_delay_ms": self.video_delay_ms,
            "audio_delay_ms": self.audio_delay_ms,
        }


class RecordingTrace:
    """Never a source of authority. Unmatched late notices cannot alter a new job."""

    def __init__(self, *, clock=time.monotonic):
        self._clock = clock
        self._rows = OrderedDict()

    def clear(self):
        self._rows.clear()

    def _row(self, scope):
        if scope not in self._rows:
            if len(self._rows) >= 256:
                self._rows.popitem(last=False)
            self._rows[scope] = _Run()
        self._rows.move_to_end(scope)
        return self._rows[scope]

    def snapshot(self, scope):
        row = self._rows.get(scope)
        return row.snapshot(self._clock()) if row is not None else None

    def format(self, scope, outcome):
        self._row(scope).note("format", outcome)

    def trigger(self, scope, outcome, *, started_at=None, received_at=None):
        row = self._row(scope)
        if not row.active:
            row = self._reset(scope, row, ("format",))
            row.trigger_at = started_at
            row.trace_id = secrets.token_hex(6)
            if received_at is not None and received_at <= self._clock():
                row.observe("push_received", received_at)
        row.note("trigger", outcome)

    def motion_sent(self, scope, started_at, when):
        row = self._rows.get(scope)
        if row is not None and started_at is not None and row.trigger_at == started_at:
            row.observe("motion_sent", when)

    def _reset(self, scope, previous, keep):
        row = _Run(stages={k: previous.stages[k] for k in keep if k in previous.stages})
        self._rows[scope] = row
        return row

    def start(self, job, deadline, *, timing=None):
        row = self._row(job.scope)
        if row.trigger_at != job.event.event_at or row.identity is not None:
            row = self._reset(job.scope, row, ("format",))
            row.trigger_at = job.event.event_at
            row.trace_id = secrets.token_hex(6)
        row.identity, row.opened, row.deadline = job.identity, job.opened_at, deadline
        row.observe("request_received", job.opened_at)
        # Optional adapter observations use Linux CLOCK_MONOTONIC in whole
        # milliseconds. Ignore stale or future values. They grant no authority.
        if timing is not None:
            request, motion = timing["requested_at_ms"], timing["motion_at_ms"]
            floor = math.floor(row.trigger_at * 1000)
            # A previous HDS open may still be synchronizing policy when
            # a new push arrives. Do not attribute its timings to this push.
            # Permit one tick for the rounded push and truncated adapter time.
            floor += max(0, (row.timings["push_received"] or 0) - 1)
            if floor <= request <= math.floor(job.opened_at * 1000):
                row.observe("request", max(row.trigger_at, request / 1000))
                if motion is not None and floor <= motion <= request:
                    row.observe("motion_applied", max(row.trigger_at, motion / 1000))
        row.note("request", "accepted")
        row.note("source", "opening")

    def rejected(self, scope):
        row = self._row(scope)
        if row.identity is None:
            row.note("request", "rejected")

    def failure(self, job, code):
        row = self._rows.get(job.scope)
        if row is not None and row.identity == job.identity:
            row.fail(code)

    def mark(self, job, stage, outcome):
        row = self._rows.get(job.scope)
        if row is None or row.identity != job.identity:
            return
        row.note(stage, outcome)
        delays = getattr(job.stream, "source_delays_ms", None)
        if delays is not None:
            row.video_delay_ms, row.audio_delay_ms = delays
        now = self._clock()
        if stage == "source" and outcome == "ready":
            row.observe("source_ready", now)
            row.history_ready = getattr(job.stream, "history_ready", None)
            row.prebuffer_ms = getattr(job.stream, "prebuffer_ms", None)
        offsets = getattr(job.stream, "sample_offsets_ms", None)
        if offsets is not None:
            row.timings["first_idr"], row.timings["first_audio"] = offsets
        if stage == "fragment" and outcome == "sent":
            row.observe("first_fragment", now)
        if stage == "final" and outcome == "sent":
            row.observe("final_fragment", now)
        if stage == "stop":
            if outcome == "released":
                row.closed = now
                row.observe("released", now)
            else:
                row.fail("cleanup_pending")
            row.end_reason = job.end_reason if outcome == "released" else "cleanup_failed"

    def transport(self, scope, identity, outcome):
        row = self._rows.get(scope)
        if row is not None and row.identity == identity and "hds" not in row.stages:
            row.note("hds", outcome)
            if outcome == "acknowledged":
                row.observe("acknowledged", self._clock())
            else:
                row.fail("transport")

"""One bounded, content-free recording observation per current media scope."""

from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass, field


@dataclass
class _Run:
    identity: str | None = None
    opened: float | None = None
    closed: float | None = None
    deadline: float | None = None
    end_reason: str | None = None
    stages: dict = field(default_factory=dict)
    video_delay_ms: int | None = None
    audio_delay_ms: int | None = None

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

    def trigger(self, scope, outcome):
        row = self._row(scope)
        if not row.active:
            row = self._reset(scope, row, ("format",))
        row.note("trigger", outcome)

    def _reset(self, scope, previous, keep):
        row = _Run(stages={k: previous.stages[k] for k in keep if k in previous.stages})
        self._rows[scope] = row
        return row

    def start(self, job, deadline):
        row = self._reset(job.scope, self._row(job.scope), ("format", "trigger"))
        row.identity, row.opened, row.deadline = job.identity, job.opened_at, deadline
        row.note("request", "accepted")
        row.note("source", "opening")

    def rejected(self, scope):
        row = self._row(scope)
        if not row.active:
            self._reset(scope, row, ("format", "trigger")).note("request", "rejected")

    def mark(self, job, stage, outcome):
        row = self._rows.get(job.scope)
        if row is None or row.identity != job.identity:
            return
        row.note(stage, outcome)
        delays = getattr(job.stream, "source_delays_ms", None)
        if delays is not None:
            row.video_delay_ms, row.audio_delay_ms = delays
        if stage == "stop":
            if outcome == "released":
                row.closed = self._clock()
            row.end_reason = job.end_reason if outcome == "released" else "cleanup_failed"

    def transport(self, scope, identity, outcome):
        row = self._rows.get(scope)
        if row is not None and row.identity == identity and "hds" not in row.stages:
            row.note("hds", outcome)

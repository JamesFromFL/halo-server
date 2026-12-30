"""Bounded, view-owned source/presentation/RTP correlation; no media or I/O."""

from __future__ import annotations

import math
import os
import secrets
import time
from dataclasses import dataclass, field

from halo_server.media.live_playout import SMOOTHING_ENV, LivePlayout

_NS = 1_000_000_000
_NTP = 1 << 32
_LIMIT = (1 << 53) - 1
_SR_AGE_NS = 30 * _NS
_PAIR_ERROR_NS = 2 * _NS
_INITIAL_ERROR_NS = 5 * _NS
_COUNTERS = (
    "accepted",
    "duplicate",
    "reordered",
    "invalid",
    "wrong_epoch",
    "identity_changed",
    "incoherent",
    "late_ignored",
)


class TimelineError(ValueError):
    """A fixed error code, never media, source identities or raw clock values."""


def _integer(value, low=-_LIMIT, high=_LIMIT):
    return type(value) is int and low <= value <= high


def _ns(value):
    if type(value) not in {int, float} or not math.isfinite(value) or not 0 <= value <= _LIMIT:
        raise TimelineError("invalid_time")
    return round(value * _NS)


def _rescale(value, numerator, denominator):
    # Nearest integer; exact ties choose the lower integer, including negatives.
    result, remainder = divmod(value * numerator, denominator)
    return result + (2 * remainder > denominator)


@dataclass(frozen=True)
class ReportInstant:
    monotonic_ns: int
    wall_ns: int
    _owner: object = field(repr=False)


@dataclass(frozen=True)
class ReportClock:
    rtp_timestamp: int
    wall_time: float


@dataclass(frozen=True)
class _Clock:
    pts: int
    ntp: int
    received: int
    source: int


@dataclass
class _Track:
    source_rate: int
    output_rate: int
    origin: int
    first_pts: int | None = None
    first_receipt: int | None = None
    frozen: _Clock | None = None
    latest: _Clock | None = None
    observed: _Clock | None = None
    projected_until: int = 0
    correction_start: int = 0
    correction_target: int = 0
    correction: int = 0
    time_origin: int | None = None
    last_sent_time: int | None = None
    sent_epoch: int | None = None
    counters: dict = field(default_factory=lambda: dict.fromkeys(_COUNTERS, 0))
    residual_max: int = 0
    rejected_clock: bool = False

    def count(self, name):
        self.counters[name] = min(_LIMIT, self.counters[name] + 1)


class LiveTimeline:
    """One asyncio-owner clock, with fixed-size metadata for at most two tracks.

    Input observation precedes conversion. Playback can start on receipts.
    A late sender-report pair corrects video gradually against the audio clock.
    Receipts passed here remain untouched; this owner does not grant freshness.
    """

    def __init__(
        self,
        *,
        audio_rate: int | None,
        video_origin: int,
        audio_origin: int | None = None,
        clock=time.monotonic,
        wall_clock=time.time,
    ):
        if not _integer(video_origin, 0, 0xFFFFFFFF):
            raise TimelineError("invalid_origin")
        if audio_rate is not None and (
            type(audio_rate) is not int
            or audio_rate not in {8000, 16000, 24000}
            or not _integer(audio_origin, 0, 0xFFFFFFFF)
        ):
            raise TimelineError("invalid_audio_clock")
        if audio_rate is None and audio_origin is not None:
            raise TimelineError("invalid_audio_clock")
        self._clock = clock
        before, wall, after = _ns(clock()), _ns(wall_clock()), _ns(clock())
        if after < before:
            raise TimelineError("monotonic_regressed")
        self._mono, self._wall = (before + after) // 2, wall
        self._sample_span = after - before
        self._token = object()
        # Shared by this view's audio/video SRs, stable through reconfigure and
        # source recovery. Never derived from a device/account or put in logs.
        self.cname = secrets.token_hex(16).encode("ascii")
        self._tracks = {"video": _Track(90000, 90000, video_origin)}
        if audio_rate is not None:
            self._tracks["audio"] = _Track(48000, audio_rate, audio_origin)
        self._epoch = None
        self._mode = "pending"
        self._reference = None
        self._epoch_changes = 0
        self._epoch_shift = 0
        self.playout = LivePlayout() if os.environ.get(SMOOTHING_ENV) == "1" else None

    @property
    def mode(self):
        return self._mode

    @property
    def capture_epoch(self):
        return self._epoch

    def _track(self, kind, epoch):
        if kind not in self._tracks:
            raise TimelineError("disabled_track")
        if not _integer(epoch, 0) or epoch != self._epoch:
            raise TimelineError("stale_epoch")
        return self._tracks[kind]

    def observe_input(self, kind, *, capture_epoch, source_pts, received_at, source_clocks=()):
        if kind not in self._tracks or not _integer(capture_epoch, 0) or not _integer(source_pts):
            raise TimelineError("invalid_input")
        received, now = _ns(received_at), _ns(self._clock())
        if received > now or not isinstance(source_clocks, tuple) or len(source_clocks) > 2:
            raise TimelineError("invalid_input")
        if self._epoch is not None and capture_epoch < self._epoch:
            raise TimelineError("stale_epoch")
        if capture_epoch != self._epoch:
            # A forward video slew can leave both tracks shifted after a reset.
            # On a second reset audio may have advanced beyond the last frame.
            # Carry only a lead explained by that track's own correction.
            shift = 0
            for name, track in self._tracks.items():
                if track.last_sent_time is None:
                    continue
                ahead = track.last_sent_time - received
                available = self._epoch_shift + max(0, track.correction)
                # Low-delay Opus can start 120 samples before its first input.
                lookahead = 2_500_000 if name == "audio" else 0
                if available and -lookahead <= ahead <= available:
                    shift = max(shift, ahead + lookahead + 1_000_000)
            self._epoch_shift = shift
            self._epoch_changes = min(_LIMIT, self._epoch_changes + (self._epoch is not None))
            self._epoch, self._mode, self._reference = capture_epoch, "pending", None
            for track in self._tracks.values():
                track.first_pts = track.first_receipt = None
                track.frozen = track.latest = track.observed = None
                track.projected_until = track.correction_start = 0
                track.correction = track.correction_target = 0
                track.rejected_clock = False
        track = self._tracks[kind]
        if track.first_pts is None:
            track.first_pts, track.first_receipt = source_pts, received
        # Late promotion requires both valid clocks in the current snapshot.
        # A previously published source can have been explicitly withdrawn.
        valid = {self._observe_clock(observation, now) for observation in source_clocks}
        if self._mode == "receiver_estimated" and valid == {"video", "audio"}:
            self._anchor(now)

    @staticmethod
    def _coherent(track, old, candidate):
        media_delta = _rescale(candidate.pts - old.pts, _NS, track.source_rate)
        clock_delta = _rescale(candidate.ntp - old.ntp, _NS, _NTP)
        residual = abs(media_delta - clock_delta)
        track.residual_max = min(_LIMIT, max(track.residual_max, residual))
        # A sender reporting the last complete 60 ms Opus packet can differ
        # by almost one packet. Keep the tighter guard for other cadences.
        tolerance = 50_000_000 + clock_delta // 500
        if track.source_rate == 48000 and media_delta % 60_000_000 == 0:
            tolerance = max(tolerance, 60_000_000)
        return residual <= min(250_000_000, tolerance)

    def _observe_clock(self, observation, now):
        kind = getattr(observation, "kind", None)
        if kind not in self._tracks:
            return
        track = self._tracks[kind]
        epoch = getattr(observation, "capture_epoch", None)
        if not _integer(epoch, 0):
            track.count("invalid")
            track.rejected_clock = True
            return
        if epoch != self._epoch:
            track.count("wrong_epoch")
            return
        pts, ntp = (
            getattr(observation, "rtp_timestamp", None),
            getattr(observation, "sender_ntp", None),
        )
        source = getattr(observation, "ssrc", None)
        try:
            received = _ns(getattr(observation, "received_at", None))
        except TimelineError:
            track.count("invalid")
            track.rejected_clock = True
            return
        if not (
            _integer(pts)
            and _integer(ntp, 1, (1 << 64) - 1)
            and _integer(source, 1, 0xFFFFFFFF)
            and 0 <= now - received <= _SR_AGE_NS
        ):
            track.count("invalid")
            track.rejected_clock = True
            return
        candidate = _Clock(pts, ntp, received, source)
        old, previous = track.latest, track.observed
        if candidate == previous:
            # Both tracks poll the same snapshot for each input packet. A
            # rejected SR must not be counted again or corroborate itself.
            return kind if candidate == old and not track.rejected_clock else None
        track.observed = candidate
        if old is not None:
            if source != old.source:
                track.count("identity_changed")
                track.rejected_clock = True
                return
            if (pts, ntp) == (old.pts, old.ntp):
                track.count("duplicate")
                return
            if pts <= old.pts or ntp <= old.ntp or received < old.received:
                track.count("reordered")
                track.rejected_clock = True
                return
            # A bad first audio clock would reject every later report.
            # Require two distinct, advancing observations on that same
            # source before replacing an uncommitted estimate.
            if not self._coherent(track, old, candidate) and not (
                kind == "audio"
                and track.frozen is None
                and previous is not None
                and previous.source == source
                and old.pts < previous.pts < pts
                and old.ntp < previous.ntp < ntp
                and old.received < previous.received < received
                and now - previous.received <= _SR_AGE_NS
                and self._coherent(track, previous, candidate)
            ):
                track.count("incoherent")
                track.rejected_clock = True
                return
            if track.frozen is not None and not self._coherent(track, track.frozen, candidate):
                track.count("incoherent")
                track.rejected_clock = True
                return
        track.latest = candidate
        track.rejected_clock = False
        track.count("accepted")
        if self._mode == "source_sender_report":
            track.count("late_ignored")
        return kind

    def _anchor(self, now):
        candidates = [track.latest for track in self._tracks.values()]
        if any(
            track.first_pts is None
            or track.rejected_clock
            or track.latest is None
            or not 0 <= now - track.latest.received <= _SR_AGE_NS
            for track in self._tracks.values()
        ):
            return
        first = min(candidates, key=lambda item: item.received)
        offsets = {}
        for kind, track in self._tracks.items():
            anchor = track.latest
            relative = _rescale(anchor.ntp - first.ntp, _NS, _NTP)
            if abs(relative - (anchor.received - first.received)) > _PAIR_ERROR_NS:
                return
            distance = _rescale(track.first_pts - anchor.pts, _NS, track.source_rate)
            if abs(distance) > 60 * _NS + (now - track.first_receipt):
                return
            offsets[kind] = first.received + relative + distance - track.first_receipt
            if abs(offsets[kind]) > _INITIAL_ERROR_NS:
                return
        if self._mode == "pending":
            self._reference = first
        else:
            # Keep the established audio sample clock and RTCP axes exact.
            # Only relative phase matters. Start beyond all projected video
            # timestamps, including an access unit whose send is in flight.
            video = self._tracks["video"]
            delta = offsets["video"] - offsets["audio"]
            if abs(delta) > _PAIR_ERROR_NS:
                return
            video.correction_target = delta
            video.correction_start = max(
                video.first_receipt, video.projected_until, *(item.received for item in candidates)
            )
        self._mode = "source_sender_report"
        for track in self._tracks.values():
            track.frozen = track.latest

    def _presentation_ns(self, track, pts):
        if not _integer(pts) or track.first_pts is None:
            raise TimelineError("unobserved_track")
        if self._mode == "pending":
            self._anchor(_ns(self._clock()))
            if self._mode == "pending":
                self._mode = "receiver_estimated"
        if self._reference is not None:
            anchor, reference = track.frozen, self._reference
            return (
                reference.received
                + self._epoch_shift
                + _rescale(anchor.ntp - reference.ntp, _NS, _NTP)
                + _rescale(pts - anchor.pts, _NS, track.source_rate)
            )
        estimated = track.first_receipt + _rescale(pts - track.first_pts, _NS, track.source_rate)
        track.projected_until = max(track.projected_until, estimated)
        if not track.correction_target:
            return estimated + self._epoch_shift
        # Slew over at least three seconds with at most a 20% change of
        # video pace. The ramp is a function of source time, so repeated
        # queries, historical packets and all fragments of an AU agree.
        duration = max(3 * _NS, abs(track.correction_target) * 5)
        elapsed = min(duration, max(0, estimated - track.correction_start))
        correction = _rescale(track.correction_target, elapsed, duration)
        if estimated == track.projected_until:
            track.correction = correction
        return estimated + correction + self._epoch_shift

    def presentation(self, kind, *, capture_epoch, source_pts):
        return self._presentation_ns(self._track(kind, capture_epoch), source_pts) / _NS

    def _wire(self, track, pts):
        presentation = self._presentation_ns(track, pts)
        if track.time_origin is None:
            track.time_origin = self._presentation_ns(track, track.first_pts)
        if track.last_sent_time is not None and presentation < track.last_sent_time:
            raise TimelineError("output_regressed")
        return (
            track.origin + _rescale(presentation - track.time_origin, track.output_rate, _NS)
        ) & 0xFFFFFFFF

    def rtp_timestamp(self, kind, *, capture_epoch, source_pts):
        return self._wire(self._track(kind, capture_epoch), source_pts)

    def sent(self, kind, *, capture_epoch, source_pts):
        track = self._track(kind, capture_epoch)
        self._wire(track, source_pts)
        track.last_sent_time = self._presentation_ns(track, source_pts)
        track.sent_epoch = capture_epoch

    def instant(self):
        now = _ns(self._clock())
        if now < self._mono:
            raise TimelineError("monotonic_regressed")
        return ReportInstant(now, self._wall + now - self._mono, self._token)

    def report(self, kind, *, capture_epoch, instant):
        track = self._track(kind, capture_epoch)
        if not isinstance(instant, ReportInstant) or instant._owner is not self._token:
            raise TimelineError("invalid_instant")
        if track.time_origin is None or track.sent_epoch != capture_epoch:
            return None
        rtp = track.origin + _rescale(
            instant.monotonic_ns - track.time_origin, track.output_rate, _NS
        )
        return ReportClock(rtp & 0xFFFFFFFF, instant.wall_ns / _NS)

    def snapshot(self):
        now = _ns(self._clock())
        tracks = {}
        for kind, track in self._tracks.items():
            age = None if track.latest is None else max(0, now - track.latest.received)
            confidence = "unobserved" if track.first_pts is None else "estimated"
            if self._mode == "source_sender_report":
                confidence = (
                    "source_recent" if age is not None and age <= _SR_AGE_NS else "source_stale"
                )
                if confidence == "source_recent" and track.rejected_clock:
                    confidence = "source_held_over"
            tracks[kind] = {
                "initialized": track.first_pts is not None,
                "confidence": confidence,
                "sr_age_ms": None if age is None else min(3_600_000, age // 1_000_000),
                "sr_residual_us_max": track.residual_max // 1000,
                "correction_us": _rescale(track.correction, 1, 1000),
                "target_correction_us": _rescale(track.correction_target, 1, 1000),
                "counters": dict(track.counters),
            }
        return {
            "mode": self._mode,
            "epoch_changes": self._epoch_changes,
            "clock_sample_span_us": self._sample_span // 1000,
            "tracks": tracks,
        }

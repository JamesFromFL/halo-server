"""Numeric live-view evidence. All times share the active view's monotonic origin."""

from __future__ import annotations

import threading
from collections import deque

VIDEO_GAP_US = 200_000
AUDIO_GAP_US = 100_000
_LIMIT = 2**53 - 1


def _us(seconds):
    return min(_LIMIT, max(0, round(seconds * 1_000_000)))


class _Table:
    """Keep the newest events, with one schema per table in the status response."""

    def __init__(self, limit, columns):
        self.columns = columns.split()
        self.rows = deque(maxlen=limit)
        self.dropped = 0

    def append(self, *row):
        if len(self.rows) == self.rows.maxlen:
            self.dropped = min(_LIMIT, self.dropped + 1)
        self.rows.append(row)

    def snapshot(self):
        return {
            "columns": self.columns.copy(),
            "rows": [list(row) for row in self.rows],
            "dropped": self.dropped,
        }


class LivePauses:
    """Shared between Ring admission and the HomeKit sender, never their policy.

    Picture numbers count admitted VCL access units from one, across attempts.
    Audio RTP holes have independent start/end times. Inferring a pairing by
    closest return would hide a video-only pause or an unfinished audio gap.
    """

    def __init__(self, started):
        self._lock = threading.Lock()
        self._started = started
        self._video = _Table(
            128, "picture end_us gap_us previous_idr idr next_idr bytes packet_span_us"
        )
        self._audio = _Table(160, "end_us gap_us")
        self._sizes = _Table(12, "at_us width height")
        self._requests = _Table(
            32,
            "revision at_us old_width old_height old_kbps width height kbps "
            "since_source_gap_us since_sent_gap_us since_sent_idr_us",
        )
        self._pictures = self._resets = 0
        self._previous = self._previous_idr = None
        self._source_gap = self._sent_gap = self._sent_idr = None
        self._transcoding = self._codec_mismatch = None
        self._audio_seen = False
        self._observed_at_reset = None

    def reset(self):
        with self._lock:
            self._resets = min(_LIMIT, self._resets + 1)
            # Never fabricate a gap or an IDR neighbour across a source outage.
            self._previous = self._previous_idr = None

    def stream_info(self, info):
        # Only the last validated observation for this view. An unavailable
        # sample is not a negative answer, and raw signal fields never escape.
        if info is None or info["state"] != "observed":
            return
        with self._lock:
            self._observed_at_reset = self._resets
            self._transcoding = info["transcoding"]
            self._codec_mismatch = (
                None if info["reason"] == "unknown" else info["reason"] == "codec_mismatch"
            )

    def size(self, now, width, height):
        with self._lock:
            if not self._sizes.rows or self._sizes.rows[-1][1:] != (width, height):
                self._sizes.append(_us(now - self._started), width, height)

    def audio_gap(self, previous, now):
        if now < self._started:
            return
        with self._lock:
            self._audio_seen = True
            if previous is not None and previous >= self._started:
                self._audio.append(_us(now - self._started), _us(now - previous))

    def picture(self, now, idr, nbytes, packet_span):
        if now < self._started:
            return
        with self._lock:
            previous = self._previous
            rows = self._video.rows
            if previous is not None and rows and rows[-1][0] == self._pictures:
                rows[-1] = (*rows[-1][:5], idr, *rows[-1][6:])
            self._pictures = min(_LIMIT, self._pictures + 1)
            if previous is not None and _us(now - previous) >= VIDEO_GAP_US:
                self._source_gap = now
                self._video.append(
                    self._pictures,
                    _us(now - self._started),
                    _us(now - previous),
                    self._previous_idr,
                    idr,
                    None,
                    nbytes,
                    _us(packet_span) if packet_span is not None else None,
                )
            self._previous = now
            self._previous_idr = idr

    def sent(self, now, previous, idr):
        # Sender and requests run on one event loop. Use first datagrams of
        # completed pictures, just like sent_frame_gap.
        if previous is not None and _us(now - previous) >= VIDEO_GAP_US:
            self._sent_gap = now
        if idr:
            self._sent_idr = now

    def request(self, now, revision, old, new):
        def age(when):
            return _us(now - when) if when is not None and now >= when else None

        before = (old.width, old.height, old.max_bit_rate)
        after = (new.width, new.height, new.max_bit_rate)
        if before != after:
            with self._lock:
                self._requests.append(
                    revision,
                    _us(now - self._started),
                    *before,
                    *after,
                    age(self._source_gap),
                    age(self._sent_gap),
                    age(self._sent_idr),
                )

    def totals(self):
        with self._lock:
            return tuple(
                len(table.rows) + table.dropped
                for table in (self._video, self._audio, self._requests)
            )

    def snapshot(self):
        with self._lock:
            return dict(
                pictures=self._pictures,
                source_resets=self._resets,
                audio_seen=self._audio_seen,
                video_gap_us=VIDEO_GAP_US,
                audio_gap_us=AUDIO_GAP_US,
                stream_info_at_reset=self._observed_at_reset,
                transcoding=self._transcoding,
                codec_mismatch=self._codec_mismatch,
                video=self._video.snapshot(),
                audio=self._audio.snapshot(),
                sizes=self._sizes.snapshot(),
                requests=self._requests.snapshot(),
            )

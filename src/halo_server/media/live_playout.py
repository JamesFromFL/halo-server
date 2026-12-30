"""A view's optional send deadlines. Never change media timestamps or receipts."""

from __future__ import annotations

import asyncio
from collections import OrderedDict

SMOOTHING_ENV = "HALO_LIVE_SMOOTHING"
MAX_DELAY = 0.500


class LivePlayout:
    """Estimate transit variation on video and share one playout clock.

    The two RTP clocks have unrelated origins. Use LiveTimeline's mapping
    to schedule audio relative to the same video deadlines, including late
    sender-report corrections. Neither track changes its source timestamps.
    """

    def __init__(self):
        self.delay = self.target = 0.0
        self._epoch = self._phase = self._video_floor = None
        self._previous = self._receipt = self._due = None
        self._last_peak = 0.0
        self._catch_up_until = 0.0
        self._advanced = asyncio.Event()
        self._shown = None
        self._holds = OrderedDict()

    def video(self, epoch, timestamp, received, *, playing):
        source = timestamp / 90000
        transit = received - source
        if epoch != self._epoch or source < self._previous or not playing:
            self._epoch = epoch
            self._previous = source
            self._receipt = self._due = received
            self._video_floor = transit
            self._phase = None
            self.delay = self.target = 0.0
            self._catch_up_until = 0.0
            self._holds.clear()
            return received
        if source == self._previous:
            # Separate parameter sets can accompany the same picture.
            return max(received, self._due)

        step = source - self._previous
        # Follow slow clock drift. A burst of late packets must not move the
        # reference forward and hide the preceding gap.
        self._video_floor = min(transit, self._video_floor + step * 0.001)
        excess = transit - self._video_floor
        if received - self._receipt >= 0.100 and excess > 0.040:
            # Leave headroom for the next burst, not just the last sample.
            wanted = min(MAX_DELAY, excess + max(0.080, excess * 0.25))
            if not self.delay:
                # The first stall already cost us this transit time. Retain
                # most of it so the next stall doesn't empty both queues.
                # Allow a short catch-up for audio already sent ahead.
                self.delay = min(MAX_DELAY, max(0.0, excess - 0.150))
                self._catch_up_until = source + 0.200
            if wanted >= self.target:
                self.target, self._last_peak = wanted, source
        if source - self._last_peak > 12:
            self.target = max(0.0, self.target - 0.020 * step)
        # Stretch a 24 fps frame by at most 4.2 ms. After an overrun, recover
        # the queue at a bounded pace instead of dumping backlogged pictures.
        pace = min(step, 0.100)
        self.delay += min(0.10 * pace, max(-0.025 * pace, self.target - self.delay))
        due = received
        if self.delay:
            spacing = step / 3 if source < self._catch_up_until else 0.80 * step
            due = max(due, source + self._video_floor + self.delay, self._due + spacing)
            due = min(received + MAX_DELAY, due)
        self._previous, self._receipt, self._due = source, received, due
        return due

    def released(self, timestamp, receipt, due):
        # Only the scheduled wait counts. The original freshness budget still
        # applies to late conversion, wire pacing and blocked sockets. Retain a
        # bounded lookup because a decoder can return an earlier picture.
        self._holds[timestamp, receipt] = min(MAX_DELAY, max(0, due - receipt))
        if len(self._holds) > 64:
            self._holds.popitem(last=False)

    def hold(self, timestamp, receipt):
        return self._holds.get((timestamp, receipt), 0.0)

    def synchronize(self, presentation):
        # Track the actual picture deadline, including the recovery ramp
        # after a burst arrives later than the buffer could accommodate.
        self._phase = self._due - presentation
        self._shown = presentation
        self._advanced.set()

    def audio(self, epoch, presentation, receipt):
        if epoch != self._epoch or self._phase is None or not self.delay:
            return None
        return min(receipt + MAX_DELAY, presentation + self._phase)

    async def align(self, epoch, presentation, receipt, now):
        due = self.audio(epoch, presentation, receipt)
        if (
            due is not None
            and self.delay < self.target
            and presentation > self._shown + 0.030
            and now < min(receipt + MAX_DELAY, due + 0.200)
        ):
            # Several backlogged pictures can precede this Opus packet.
            # Follow their changing phase under one shared wait budget.
            try:
                async with asyncio.timeout(min(receipt + MAX_DELAY, due + 0.200) - now):
                    while (
                        epoch == self._epoch
                        and self._phase is not None
                        and self.delay < self.target
                        and presentation > self._shown + 0.030
                    ):
                        self._advanced.clear()
                        await self._advanced.wait()
            except TimeoutError:
                pass
            return self.audio(epoch, presentation, receipt)
        return due

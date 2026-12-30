"""Bounded authenticated speech into the existing generation-gated Ring owner."""

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from uuid import uuid4

from halo_server.homekit.models import HomeKitOperationError
from halo_server.media.manager import settle_owned

READY_SECONDS = 3.0
IDLE_SECONDS = 1.0
MAX_FAILED_STARTS = 3
MAX_LIFETIME = 300.0
MAX_QUEUE_PACKETS = 64
MAX_QUEUE_SECONDS = 1.0
MAX_PACKET_AGE = 0.25
JITTER_SECONDS = 0.04
MAX_REORDER = 64
RESYNC_PACKETS = 3


class _SpeechExpired(Exception):
    """The view's absolute talkback limit elapsed while waiting for I/O."""


@dataclass(frozen=True)
class TalkPacket:
    payload: bytes
    sequence: int
    timestamp: int
    received_at: float
    epoch: int


class SpeechJitter:
    """A small sequence-based reorder window; timestamps never allocate PCM."""

    def __init__(self):
        self._highest = None
        self._next = None
        self._sent = False
        self._packets = {}
        self._latest = None
        self._candidates = []

    def _forward_jump(self, packet, extended, now):
        # One stray sequence number must not displace live speech. Hold a
        # short run of fresh packets, then play the entire run in order.
        if (
            packet.epoch != self._latest.epoch
            or not 0 <= now - packet.received_at <= MAX_PACKET_AGE
            or not 0 < (packet.timestamp - self._latest.timestamp) % 2**32 < 2**31
        ):
            return
        if self._candidates:
            previous = self._candidates[-1]
            if packet.sequence == previous.sequence:
                return
            if (
                (packet.sequence - previous.sequence) % 65536 != 1
                or not 0 < (packet.timestamp - previous.timestamp) % 2**32 <= 5760
                or packet.received_at < previous.received_at
                or now - self._candidates[0].received_at > MAX_PACKET_AGE
            ):
                self._candidates.clear()
        self._candidates.append(packet)
        if len(self._candidates) < RESYNC_PACKETS:
            return
        if len(self._packets) + RESYNC_PACKETS <= MAX_QUEUE_PACKETS:
            first = extended - RESYNC_PACKETS + 1
            self._packets.update(enumerate(self._candidates, first))
            self._highest, self._latest = extended, packet
        self._candidates.clear()

    def put(self, packet, *, now=None):
        if self._highest is None:
            extended = packet.sequence
        else:
            delta = ((packet.sequence - self._highest + 32768) & 65535) - 32768
            extended = self._highest + delta
        if self._next is not None and (
            extended < self._next if self._sent else extended < self._next - MAX_REORDER
        ):
            return
        if self._highest is not None and extended > self._highest + MAX_REORDER:
            self._forward_jump(packet, extended, packet.received_at if now is None else now)
            return
        if extended in self._packets or len(self._packets) >= MAX_QUEUE_PACKETS:
            return
        if self._highest is not None and extended < self._highest - MAX_REORDER:
            return
        if self._highest is None or extended > self._highest:
            self._highest, self._latest = extended, packet
            self._candidates.clear()
        if not self._sent:
            self._next = min(extended, self._next if self._next is not None else extended)
        self._packets[extended] = packet

    def pop(self, now):
        if not self._packets:
            return None
        first = min(self._packets)
        packet = self._packets.get(self._next)
        if packet is None:
            if now - self._packets[first].received_at < JITTER_SECONDS:
                return None
            self._next, packet = first, self._packets[first]
        if not self._sent and now - packet.received_at < JITTER_SECONDS:
            return None
        del self._packets[self._next]
        self._next += 1
        self._sent = True
        return packet


class Talkback:
    """One lazy speaker claim, retained through cancellation and late cleanup."""

    def __init__(
        self,
        controller,
        boot,
        scope,
        *,
        check,
        epoch,
        gain=100,
        decoder_factory=None,
        clock=time.monotonic,
    ):
        self.controller, self.boot, self.scope = controller, boot, scope
        self._check, self._epoch, self._clock = check, epoch, clock
        self._gain, self._decoder_factory = gain, decoder_factory
        self._queue = asyncio.Queue(MAX_QUEUE_PACKETS)
        self._task = None
        self._opening = None
        self._speaker = self._decoder = None
        self._retired = False
        self._capture_epoch = None
        self._last_packet = None
        self._burst = 0
        self._began = None
        self._next_pcm = 0.0
        self._last_timestamp = None
        self.cleanup_failed = False
        self.state = "idle"
        self.failure = None

    def set_gain(self, gain):
        self._gain = gain
        if self._decoder is not None:
            self._decoder.set_gain(gain)

    def submit(self, packet):
        if self._retired or self.state == "exhausted":
            return
        self._check("talkback")
        if self._clock() - packet.received_at > MAX_QUEUE_SECONDS:
            return
        if self._last_packet is None or packet.received_at - self._last_packet >= IDLE_SECONDS:
            self._burst += 1
        self._last_packet = packet.received_at
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="homekit-talkback")
            self._task.add_done_callback(_observed)
        if self._queue.full():
            # A slow speaker may still be starting. Only evict expired speech;
            # a flood of fresh packets still hits the normal capacity fence.
            _, oldest = self._queue.get_nowait()
            if self._clock() - oldest.received_at <= MAX_QUEUE_SECONDS:
                self.failure = "talkback_saturated"
                self.fence()
                return
        self._queue.put_nowait((self._burst, packet))

    def _check_lifetime(self):
        if self._began is not None and self._clock() - self._began >= MAX_LIFETIME:
            raise _SpeechExpired

    def _current(self, epoch):
        if self._retired or epoch != self._epoch():
            raise HomeKitOperationError("authority_changed")
        self._check("talkback")
        self._check_lifetime()

    async def _open(self, epoch) -> bool:
        self._current(epoch)
        self.state = "starting"
        self._speaker = await self.controller.open_speaker(
            self.boot, self.scope, session_id=str(uuid4())
        )
        self._current(epoch)
        # Ring's existing activation owner waits for one admitted microphone
        # frame before signalling speaker readiness. Prime only after actual
        # authenticated Opus decode; retain real speech until readiness arrives.
        await self._speaker.write(bytes(1920))
        self._current(epoch)
        try:
            ready = await self._speaker.wait_ready(READY_SECONDS)
        except TimeoutError:
            ready = False
        self._current(epoch)
        if not ready:
            return False
        self.state = "active"
        self.failure = None
        return True

    async def _release_speaker(self):
        if self._opening is not None:
            if not self._opening.done():
                self._opening.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await settle_owned(self._opening)
            self._opening = None
        failures = []
        if self._speaker is not None:
            try:
                await self._speaker.close()
            except BaseException as exc:
                failures.append(exc)
            else:
                self._speaker = None
        if self._decoder is not None:
            try:
                await self._decoder.close()
            except BaseException as exc:
                failures.append(exc)
            else:
                self._decoder = None
        if failures:
            self.cleanup_failed = True
            raise failures[0]
        self.cleanup_failed = False

    async def _run(self):
        from halo_server.media.homekit_audio_codec import AudioDecoder

        jitter = SpeechJitter()
        burst = None
        failed_burst = None
        failed_starts = 0
        ready_at = 0.0
        last_played = 0.0
        ready_floor = 0.0
        renewed = self._clock()
        try:
            while not self._retired:
                try:
                    incoming, packet = await asyncio.wait_for(self._queue.get(), 0.02)
                except TimeoutError:
                    packet = None
                self._check_lifetime()
                if (
                    packet is not None
                    and incoming != failed_burst
                    and packet.received_at >= ready_floor
                    and self._clock() - packet.received_at <= MAX_QUEUE_SECONDS
                ):
                    if packet.epoch != self._capture_epoch or incoming != burst:
                        if (
                            packet.epoch != self._capture_epoch
                            or self._clock() - ready_at >= IDLE_SECONDS
                        ):
                            await self._release_speaker()
                        burst = incoming
                        self._capture_epoch = packet.epoch
                        self._last_timestamp = None
                        self._next_pcm = 0.0
                        jitter = SpeechJitter()
                    jitter.put(packet, now=self._clock())
                now = self._clock()
                while (ordered := jitter.pop(now)) is not None:
                    self._current(ordered.epoch)
                    if self._clock() - ordered.received_at > MAX_QUEUE_SECONDS:
                        continue
                    if self._last_timestamp is not None:
                        delta = (
                            (ordered.timestamp - self._last_timestamp + 2**31) & 0xFFFFFFFF
                        ) - 2**31
                        if delta <= 0:
                            continue
                    self._last_timestamp = ordered.timestamp
                    if self._decoder is None:
                        self._decoder = (self._decoder_factory or AudioDecoder)(gain=self._gain)
                    frames = await self._decoder.feed(ordered.payload, capture_epoch=ordered.epoch)
                    self._current(ordered.epoch)
                    if not frames:
                        continue
                    if len(frames) > 6 or any(
                        not isinstance(frame, bytes) or len(frame) != 1920 for frame in frames
                    ):
                        raise HomeKitOperationError("invalid_pcm")
                    if self._speaker is None:
                        if self._clock() - ordered.received_at > MAX_QUEUE_SECONDS:
                            continue
                        if self._began is None:
                            self._began = now
                        self._opening = asyncio.create_task(self._open(ordered.epoch))
                        self._opening.add_done_callback(_observed)
                        if not await asyncio.shield(self._opening):
                            failed_starts += 1
                            if failed_starts >= MAX_FAILED_STARTS:
                                raise HomeKitOperationError("speaker_not_ready")
                            # Retire this speaker and all its speech. Only a new
                            # burst after a full idle interval may start another.
                            self.state = "failed"
                            self.failure = "speaker_not_ready"
                            failed_burst = burst
                            jitter = SpeechJitter()
                            await self._release_speaker()
                            break
                        self._current(ordered.epoch)
                        renewed = ready_at = self._clock()
                        if renewed - ordered.received_at > MAX_QUEUE_SECONDS:
                            # Readiness may take longer than our speech queue.
                            # Start playout near the current edge, even if the
                            # expired queue exceeded the reorder window.
                            ready_floor = renewed - MAX_PACKET_AGE
                            jitter = SpeechJitter()
                            self._last_timestamp = None
                            await self._decoder.close()
                            self._decoder = None
                            continue
                    for frame in frames:
                        self._current(ordered.epoch)
                        if len(frame) != 1920:
                            raise HomeKitOperationError("invalid_pcm")
                        if self._clock() - ordered.received_at > MAX_QUEUE_SECONDS:
                            break
                        target = max(self._clock(), self._next_pcm)
                        if target > self._clock():
                            await asyncio.sleep(target - self._clock())
                        self._current(ordered.epoch)
                        if self._clock() - ordered.received_at > MAX_QUEUE_SECONDS:
                            break
                        await self._speaker.write(frame)
                        last_played = self._clock()
                        self._next_pcm = target + 0.02
                    if self._clock() - renewed >= 5:
                        if not await self._speaker.renew():
                            raise HomeKitOperationError("authority_changed")
                        renewed = self._clock()
                # Starting a speaker can itself outlast the idle interval.
                # Give the ready owner a full interval for fresh speech before
                # releasing it, without extending the absolute lifetime.
                if (
                    self._speaker is not None
                    and self._clock() - max(ready_at, last_played) >= IDLE_SECONDS
                ):
                    await self._release_speaker()
                    # Preserve the sequence fence until a real arrival gap
                    # or epoch change. Rejected traffic cannot reopen it.
                    self.state = "idle"
        except _SpeechExpired:
            self.state = "exhausted"
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.failure = exc.code if isinstance(exc, HomeKitOperationError) else "talkback_failed"
            self.state = "failed"
            # Authority, decode and ownership failures remain terminal.
            self._retired = True
        finally:
            await self._release_speaker()

    def fence(self):
        if self._retired:
            return
        self._retired = True
        while not self._queue.empty():
            self._queue.get_nowait()
        if self._task is not None and not self._task.done():
            self._task.cancel()

    async def close(self):
        self.fence()
        if self._task is not None:
            # A previous teardown may have failed in this task's finally block.
            # Retry its retained resource objects instead of replaying that old
            # exception forever after the actual close condition recovers.
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await settle_owned(self._task)
        await self._release_speaker()


def _observed(task):
    if not task.cancelled():
        with contextlib.suppress(Exception):
            task.exception()

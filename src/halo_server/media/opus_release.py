"""Bounded release of complete Opus packets after the existing audio prefetch.

This owns no timer, decoder or socket. RTP ordering and
overflow remain in the pinned sixteen-slot aiortc buffer; the existing native
audio sender owns pacing after packets are admitted.
"""

from __future__ import annotations

import copy
import time

from aiortc.jitterbuffer import MAX_MISORDER, JitterBuffer, JitterFrame

from halo_server.media import aiortc_compat as rtc
from halo_server.media.opus import OpusError, parse_opus


class CompleteOpusBuffer(JitterBuffer):
    def __init__(self, receiver, *, clock=time.monotonic, recording=None, live=True):
        super().__init__(capacity=16, prefetch=4)
        self._receiver = receiver
        self._clock = clock
        self._started = False
        self._opus = False
        self._payload_type = None
        self._live = live
        self._recording = recording
        self._recording_order = None
        self._recording_token = None

    def _record_packet(self, packet):
        # A late packet can still be useful for recording after live playback
        # has moved on. Keep the original 16-slot wait only during recording.
        # Both cursors reference the same packets with the original receipts.
        token = self._recording()
        if token != self._recording_token:
            self._recording_order = None
            self._recording_token = token
        if not token:
            return
        if self._recording_order is None:
            self._recording_order = CompleteOpusBuffer(
                self._receiver, clock=self._clock, live=False
            )
            self._recording_mapper = copy.copy(getattr(self._receiver, rtc.MAPPER))
        order = self._recording_order
        _, frame = order.add(packet)
        for index in range(4):
            if frame is None:
                break
            frame.timestamp = self._recording_mapper.map(frame.timestamp)
            self._recording(token, frame)
            frame = order.take() if index < 3 else None

    def add(self, packet):
        if packet.payload_type != self._payload_type:
            # Never relabel buffered payload from another negotiated codec.
            # A codec transition starts a fresh, bounded prefetch boundary.
            self._packets = [None] * self.capacity
            self._origin = None
            self._started = False
            self._payload_type = packet.payload_type
            self._recording_order = None
        codec = getattr(self._receiver, rtc.CODECS).get(packet.payload_type)
        self._opus = codec is not None and codec.mimeType.lower() == "audio/opus"
        if self._opus:
            try:
                parse_opus(packet.payload)
            except OpusError:
                return False, None
            # A retransmitted duplicate must not refresh the original receipt.
            previous = self._packets[packet.sequence_number % self.capacity]
            if previous is not None and previous.sequence_number == packet.sequence_number:
                return False, None
            if self._live:
                packet._halo_received_at = self._clock()
                if self._recording is not None:
                    self._record_packet(packet)
            if self._origin is not None:
                delta = (packet.sequence_number - self._origin) % 65536
                misorder = (self._origin - packet.sequence_number) % 65536
                if MAX_MISORDER <= misorder < delta:
                    self._started = False
        return super().add(packet)

    def _remove_frame(self, sequence_number):
        if not self._opus:
            return super()._remove_frame(sequence_number)
        if self._started:
            return self.take()
        if self._live:
            self._skip_loss()
        first = self._packets[self._origin % self.capacity]
        frame = super()._remove_frame(sequence_number)
        if (
            frame is None
            and first is not None
            and self._live
            and sum(p is not None for p in self._packets) > self._prefetch
        ):
            # A hole inside the initial prefetch must not wait for overflow.
            # Only contiguous samples qualify for startup retention below.
            frame = JitterFrame(bytes(first.payload), first.timestamp)
            self.remove(1)
        if frame is not None and first is not None and frame.data == first.payload:
            self._started = True
            frame.received_at = first._halo_received_at
            frame.startup_at = self._clock()
            # This is a description of already-retained contiguous samples,
            # never permission to enlarge downstream queues or stale limits.
            frame.startup_samples = parse_opus(
                first.payload
            ).duration_samples + self._contiguous_samples(3)
        return frame

    def _contiguous_samples(self, count):
        samples = 0
        for offset in range(count):
            packet = self._packets[(self._origin + offset) % self.capacity]
            if packet is None:
                break
            samples += parse_opus(packet.payload).duration_samples
        return samples

    def _skip_loss(self):
        if self._packets[self._origin % self.capacity] is None:
            later = [
                offset
                for offset in range(1, self.capacity)
                if self._packets[(self._origin + offset) % self.capacity] is not None
            ]
            # Only distinct packets count. Preserve the RTP clock gap for
            # concealment at playback, never invent a source packet.
            if len(later) >= 3:
                self.remove(later[0])

    def take(self):
        if not self._started or not self._opus or self._origin is None:
            return None
        if self._live:
            self._skip_loss()
        packet = self._packets[self._origin % self.capacity]
        if packet is None:
            return None
        frame = JitterFrame(bytes(packet.payload), packet.timestamp)
        frame.received_at = packet._halo_received_at
        self.remove(1)
        return frame

    def drain(self, codec):
        """At most three extra packets: four source packets per receiver call."""
        if codec.mimeType.lower() != "audio/opus":
            return
        mapper = getattr(self._receiver, rtc.MAPPER)
        for _ in range(3):
            frame = self.take()
            if frame is None:
                return
            frame.timestamp = mapper.map(frame.timestamp)
            yield frame


def install_complete_opus_buffer(receiver, *, clock=time.monotonic, recording=None):
    original = getattr(receiver, rtc.JITTER, None)
    if (
        not rtc.supported()
        or type(original) is not JitterBuffer
        or original.capacity != 16
        or original._prefetch != 4
        or original._origin is not None
    ):
        raise RuntimeError("Complete Opus release requires the unused pinned audio receiver")
    buffer = CompleteOpusBuffer(receiver, clock=clock, recording=recording)
    setattr(receiver, rtc.JITTER, buffer)
    return buffer

"""Compare both live senders on one virtual clock, including protected wire times."""

import asyncio
import selectors
from collections import deque
from dataclasses import replace
from itertools import pairwise

import pytest
from aiortc.rtp import RtcpPacket, RtcpSrPacket, RtpPacket
from test_homekit_audio import AUDIO, CopyAudio, crypto, prepared_audio
from test_homekit_live import CONFIG, encoded_picture, native_crypto
from test_live_clock_integration import signed32

from halo_server.media.buffer import BufferRead, EncodedPacket, MediaStreamKind
from halo_server.media.opus import AudioOutput, OriginalOpusPacket


class VirtualSelector(selectors.SelectSelector):
    """Run both real asyncio schedulers without depending on host timer jitter."""

    now = 100.0

    def select(self, timeout=None):
        assert timeout is not None, "no pending wakeup in simulation"
        self.now += timeout
        return []


def virtual_loop():
    selector = VirtualSelector()
    loop = asyncio.SelectorEventLoop(selector)
    loop.time = lambda: selector.now
    return loop


class Wire:
    """Read the sender's actual SRTP timestamps and authenticated sender reports."""

    def __init__(self, sock, peer, origin, rate):
        self.sock, self.peer = sock, peer
        self.origin, self.rate = origin, rate
        self.frames = []
        self.reports = []

    def __getattr__(self, name):
        return getattr(self.sock, name)

    def send(self, packet):
        if 192 <= packet[1] <= 223:
            for report in RtcpPacket.parse(self.peer.unprotect_rtcp(packet)):
                if isinstance(report, RtcpSrPacket):
                    sr = report.sender_info
                    self.reports.append(
                        sr.ntp_timestamp / 2**32
                        - signed32(sr.rtp_timestamp - self.origin) / self.rate
                    )
        else:
            decoded = RtpPacket.parse(self.peer.unprotect(packet))
            if self.rate != 90000 or decoded.marker:
                self.frames.append(
                    (
                        signed32(decoded.timestamp - self.origin) / self.rate,
                        asyncio.get_running_loop().time() - 100,
                    )
                )
        return len(packet)


class ThreeOutputs(CopyAudio):
    """Model 60 ms input to three 20 ms packets and the 120-sample Opus lookahead."""

    async def feed(self, payload, timestamp, *, capture_epoch):
        return tuple(
            AudioOutput(b"\xd8\x01", timestamp - 120 + offset, 960, "adapt")
            for offset in range(0, 2880, 960)
        )


async def replay_pair(
    video,
    audio,
    *,
    live_smoothing,
    prefetch=False,
    picture=None,
    adapter_factory=None,
    config=CONFIG,
    change=None,
):
    """Inputs are pairs of monotonic arrival and source time, both in seconds."""
    manager, controller, identity, prepared, video_peer, audio_peer = await prepared_audio(
        audio_factory=ThreeOutputs, live_smoothing=live_smoothing
    )
    session = manager._sessions[identity]
    if adapter_factory is not None:
        manager._adapter_factory = adapter_factory
    track = session.audio
    clock = asyncio.get_running_loop().time
    manager._clock = track._clock = clock
    pictures = session.socket = Wire(
        session.socket, native_crypto(prepared.ssrc), session.output_base, 90000
    )
    sound = track.socket = Wire(track.socket, crypto(prepared.audio.ssrc), track.rtp_origin, 24000)
    try:

        def reader(rows, kind):
            pending = deque()
            for i, (arrival, pts) in enumerate(rows):
                receipt = 100 + arrival
                if kind == MediaStreamKind.VIDEO:
                    payload, nals = picture(i) if picture else (encoded_picture(), frozenset({5}))
                    packet = EncodedPacket(i, kind, payload, round(90000 * pts), receipt, nals, 1)
                    release = receipt
                else:
                    release = 100 + rows[max(i, 4)][0] if prefetch else receipt
                    packet = OriginalOpusPacket(
                        i,
                        kind,
                        b"\x58\x01",
                        round(48000 * pts),
                        receipt,
                        capture_epoch=1,
                        startup_at=release if prefetch and not i else None,
                        startup_samples=11520 if prefetch and not i else 0,
                    )
                pending.append((release, packet))

            async def read(*, timeout):
                if pending:
                    timeout = min(timeout, max(0, pending[0][0] - clock()))
                await asyncio.sleep(timeout)
                session.last_feedback = clock()
                batch = []
                while pending and pending[0][0] <= clock():
                    batch.append(pending.popleft()[1])
                return BufferRead(tuple(batch), False, 1)

            return read

        controller.handle.read = reader(video, MediaStreamKind.VIDEO)
        controller.handle.read_audio = reader(audio, MediaStreamKind.AUDIO)
        await manager.start(
            controller.boot,
            controller.scope,
            identity,
            replace(config, rtcp_interval=0.5),
            audio_config=replace(AUDIO, rtcp_interval=0.5),
        )
        if change is not None:
            at, target = change
            await asyncio.sleep(at)
            await manager.reconfigure(controller.boot, controller.scope, identity, target)
        await asyncio.sleep(100 + max(video[-1][0], audio[-1][0]) + 1.5 - clock())
        assert not session.retired, session.terminal
        assert session.timeline is track._timeline
        assert len(pictures.frames) == len(video)
        assert len(sound.frames) == len(audio) * 3
        return pictures, sound
    finally:
        video_peer.close()
        audio_peer.close()
        await manager.close()


def run_pair(monkeypatch, enabled, video, audio, **options):
    # A stale service environment must not reverse the supplied startup setting.
    monkeypatch.setenv("HALO_LIVE_SMOOTHING", "0" if enabled else "1")
    with asyncio.Runner(loop_factory=virtual_loop) as runner:
        return runner.run(replay_pair(video, audio, live_smoothing=enabled, **options))


def offsets(pictures, sound):
    # Match actual wire timestamps on the receiver's shared RTCP axis.
    audio_origin = sound.reports[-1] - pictures.reports[-1]
    for pts, at in pictures.frames[240:]:
        index = round((pts - audio_origin + 0.0025) / 0.02)
        if index >= len(sound.frames):
            break
        stamp, sent = sound.frames[index]
        stamp += audio_origin
        assert abs(pts - stamp) <= 0.01001
        yield (sent - stamp) - (at - pts)


def burst(t):
    return max(t, int(t // 2) * 2 + 0.36) if t >= 2 else t


@pytest.mark.parametrize("prefetch,initial_video_lag", [(False, 0), (True, 0), (True, 0.12)])
def test_smoothed_live_audio_and_video_share_wire_time_and_send_schedule(
    monkeypatch, prefetch, initial_video_lag
):
    # One leg can arrive in an initial burst. Independent minimum transit
    # estimates then disagree with the receiver's RTCP presentation axis.
    video = [(max(initial_video_lag, burst(i / 24)), i / 24) for i in range(432)]
    audio = [(burst(i * 0.06), i * 0.06) for i in range(300)]
    raw, paced = (
        run_pair(monkeypatch, enabled, video, audio, prefetch=prefetch) for enabled in (False, True)
    )
    assert paced[0].frames[0][1] == raw[0].frames[0][1]
    assert max(y - x for (_, x), (_, y) in pairwise(raw[0].frames)) > 0.3
    assert max(y - x for (_, x), (_, y) in pairwise(raw[1].frames)) > (0.1 if prefetch else 0.3)
    for baseline, steady in zip(raw, paced, strict=True):
        assert [pts for pts, _ in steady.frames] == [pts for pts, _ in baseline.frames]
        assert max(y - x for (_, x), (_, y) in pairwise(steady.frames) if x >= 10) < 0.1
    for pictures, sound in (raw, paced):
        # Reconstruct time zero at the receiver using sender reports.
        assert abs(sound.reports[-1] - pictures.reports[-1] + initial_video_lag) < 0.0001
    for prior, current in zip(offsets(*raw), offsets(*paced), strict=True):
        assert abs(current) < 0.045
        assert abs(current) <= abs(prior) + 0.045


@pytest.mark.parametrize("prefetch,first_video", [(False, 0.02), (False, 0), (True, 0)])
def test_audio_does_not_race_ahead_while_video_delay_builds(monkeypatch, prefetch, first_video):
    # Match content by the generator's capture times, independent of outgoing
    # RTP timestamps or receiver clock estimates. Both legs share a 200 ms
    # initial transit time. The later first video catches up on the next frame.
    video = [(0.2 + max(first_video, burst(i / 24)), first_video + i / 24) for i in range(144)]
    audio = [(0.2 + burst(i * 0.06), i * 0.06) for i in range(100)]

    def skew(enabled):
        pictures, sound = run_pair(monkeypatch, enabled, video, audio, prefetch=prefetch)
        for (_, pts), (_, sent) in zip(video, pictures.frames, strict=True):
            # The first output sample is 2.5 ms before its source timestamp.
            index = round((pts + 0.0025) / 0.02)
            audio_pts = 0.02 * index - 0.0025
            assert abs(pts - audio_pts) <= 0.01001
            yield abs((sound.frames[index][1] - audio_pts) - (sent - pts))

    assert max(on - off for off, on in zip(skew(False), skew(True), strict=True)) < 0.045

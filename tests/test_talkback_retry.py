"""Transient speaker readiness must not consume permission or replay old speech."""

import asyncio

import pytest
from test_homekit_audio import Speaker, speech_fixture, until

from halo_server.homekit.models import HomeKitOperationError
from halo_server.media.talkback import TalkPacket


def say(talk, now, payload=b"a", *, seq=1, epoch=1):
    talk.submit(TalkPacket(payload, seq, seq * 960, now[0], epoch))
    now[0] += 0.05


async def miss_start(controller, talk, now, *, raises=False):
    speaker = controller.speaker = Speaker()

    async def not_ready(timeout):
        assert timeout == 3 and speaker.primed
        now[0] += timeout
        if raises:
            raise TimeoutError
        return False

    speaker.wait_ready = not_ready
    say(talk, now)
    await until(lambda: speaker.closed, timeout=0.5)
    assert speaker.primed and not speaker.frames
    assert talk.failure == "speaker_not_ready"


@pytest.mark.parametrize("raises", [False, True])
async def test_timeout_then_fresh_speech_recovers_without_reopening_view(raises):
    controller, talk, now = speech_fixture()
    try:
        await miss_start(controller, talk, now, raises=raises)
        controller.speaker = recovered = Speaker()
        say(talk, now, b"b")
        await until(lambda: recovered.frames, timeout=0.5)
        assert recovered.frames == [b"b" * 1920]
        assert controller.speaker_opens == 2
        assert talk.state == "active" and talk.failure is None
    finally:
        await talk.close()
    assert recovered.closed


async def test_timeout_discards_failed_burst_and_requires_one_second_without_arrivals():
    controller, talk, now = speech_fixture()
    release = asyncio.Event()
    first = controller.speaker

    async def delayed(timeout):
        first.ready_entered.set()
        await release.wait()
        return False

    first.wait_ready = delayed
    try:
        say(talk, now)
        await until(first.ready_entered.is_set, timeout=0.5)
        for seq in range(2, 62):
            say(talk, now, b"x", seq=seq)
        release.set()
        await until(lambda: first.closed, timeout=0.5)
        controller.speaker = recovered = Speaker()
        for seq in range(62, 90):
            say(talk, now, b"x", seq=seq)
            await until(talk._queue.empty, timeout=0.5)
        now[0] += 0.94
        say(talk, now, b"x", seq=90)
        await until(talk._queue.empty, timeout=0.5)
        assert controller.speaker_opens == 1 and not recovered.frames
        now[0] += 0.96
        say(talk, now, b"z")
        await until(lambda: recovered.frames, timeout=0.5)
        assert recovered.frames == [b"z" * 1920]
        assert controller.speaker_opens == 2
    finally:
        release.set()
        await talk.close()


async def test_three_slow_starts_exhaust_retries_in_one_view():
    controller, talk, now = speech_fixture()
    try:
        for attempt in range(3):
            await miss_start(controller, talk, now)
            assert controller.speaker_opens == attempt + 1
        controller.speaker = Speaker()
        for _ in range(5):
            now[0] += 2
            say(talk, now, b"x")
        await asyncio.sleep(0.05)
        assert controller.speaker_opens == 3
        assert talk.state == "failed" and not controller.speaker.primed
    finally:
        await talk.close()


@pytest.mark.parametrize("change", ["permission", "close", "epoch"])
async def test_late_second_start_cannot_send_after_revocation_or_close(change):
    controller, talk, now = speech_fixture()
    epoch = [1]
    talk._epoch = lambda: epoch[0]
    release = asyncio.Event()
    try:
        await miss_start(controller, talk, now)
        controller.speaker = second = Speaker()

        async def ready_late(timeout):
            second.ready_entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
            second.ready = True
            return True

        second.wait_ready = ready_late
        say(talk, now, b"x")
        await until(second.ready_entered.is_set, timeout=0.5)
        if change == "permission":
            controller.permissions.remove("talkback")
        elif change == "epoch":
            epoch[0] += 1
        else:
            talk.fence()
        release.set()
        await until(lambda: second.closed, timeout=0.5)
        assert controller.speaker_opens == 2
        assert second.primed and not second.frames
    finally:
        release.set()
        await talk.close()


async def test_no_speaker_retry_without_current_permission_or_after_close():
    controller, talk, now = speech_fixture()
    try:
        await miss_start(controller, talk, now)
        controller.permissions.remove("talkback")
        with pytest.raises(HomeKitOperationError) as denied:
            say(talk, now)
        assert denied.value.code == "policy_denied"
        controller.permissions.add("talkback")
    finally:
        await talk.close()
    say(talk, now)
    await asyncio.sleep(0.05)
    assert controller.speaker_opens == 1


async def test_retry_waits_for_the_previous_speaker_to_close():
    controller, talk, now = speech_fixture()
    first = controller.speaker
    first.close_release = asyncio.Event()

    async def timeout(seconds):
        now[0] += seconds
        return False

    first.wait_ready = timeout
    try:
        say(talk, now)
        await until(first.close_entered.is_set, timeout=0.5)
        controller.speaker = second = Speaker()
        say(talk, now, b"z")
        await asyncio.sleep(0.05)
        assert controller.speaker_opens == 1 and not second.primed
        first.close_release.set()
        await until(lambda: second.frames, timeout=0.5)
        assert first.closed and not first.frames
        assert controller.speaker_opens == 2 and second.frames == [b"z" * 1920]
    finally:
        first.close_release.set()
        await talk.close()


@pytest.mark.parametrize("when", ["waiting", "starting"])
async def test_retry_does_not_extend_the_absolute_speech_lifetime(when):
    controller, talk, now = speech_fixture()
    try:
        await miss_start(controller, talk, now)
        controller.speaker = second = Speaker()
        if when == "waiting":
            now[0] += 300
            say(talk, now)
        else:
            now[0] += 296.75

            async def late_ready(timeout):
                now[0] += 0.4
                second.ready = True
                return True

            second.wait_ready = late_ready
            say(talk, now)
        await until(lambda: talk.state == "exhausted", timeout=0.5)
        assert controller.speaker_opens == (1 if when == "waiting" else 2)
        assert not second.frames
    finally:
        await talk.close()

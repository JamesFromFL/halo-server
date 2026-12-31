"""Smoothing must not delay snapshot or recording work alongside a live view."""

import socket
from dataclasses import replace
from uuid import uuid4

import pytest
from test_homekit_controller import JPEG, POLICY, configured
from test_homekit_live import CONFIG, KEY, SALT, DeferredAdapter
from test_homekit_recording_manager import Captures, start
from test_homekit_recording_manager import Worker as RecordingWorker
from test_homekit_snapshots import Worker as SnapshotWorker
from test_homekit_snapshots import fetch

from halo_server.homekit.bridge import HomeKitBridge


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [False, True])
async def test_bridge_applies_smoothing_to_live_views_only(enabled):
    controller, backend, boot, (scope,) = await configured()
    scope = await controller.update_policy(boot, scope, replace(POLICY, recording=True))
    bridge = HomeKitBridge(controller, backend, live_smoothing=enabled)
    live, images, recordings = bridge._live, bridge._snapshots, bridge._recording
    live._adapter_factory = DeferredAdapter
    images.ready = recordings.ready = True
    images._worker_factory = SnapshotWorker
    recordings.captures = Captures()
    recordings._worker_factory = RecordingWorker
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
            peer.bind(("127.0.0.1", 0))
            identity = str(uuid4())
            await live.prepare(
                boot,
                scope,
                identity,
                source_address="127.0.0.1",
                target_address="127.0.0.1",
                address_version="ipv4",
                target_port=peer.getsockname()[1],
                key=KEY,
                salt=SALT,
            )
            assert live.diagnostics()["active"][0]["playout"]["enabled"] is enabled
            await live.start(boot, scope, identity, CONFIG)
            assert (live._sessions[identity].timeline.playout is not None) is enabled
            assert live.diagnostics()["active"][0]["playout"]["enabled"] is enabled

            image = await fetch(images, boot, scope)
            assert image.data == JPEG + b"(640, 480)" and not image.fresh_requested
            assert await fetch(images, boot, scope) is image
            stream = await start(recordings, boot, scope)
            assert stream.history_ready and stream.timing_mode == "receipt_estimate"
            assert (await anext(stream)).kind == "init"
            stream.finish()
            assert [p.sequence async for p in stream] == [1, 2]

            await live.stop(boot, scope, identity)
            assert live.diagnostics()["recent"][-1]["playout"]["enabled"] is enabled
        assert (
            live.pending_resources == images.pending_resources == recordings.pending_resources == 0
        )
    finally:
        await live.close()
        await images.close()
        await recordings.close()
        await controller.detach()

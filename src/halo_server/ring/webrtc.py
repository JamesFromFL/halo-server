"""Ring SDK 0.9.14 signaling boundary for one existing WebRTC stream.

The SDK activates before publishing the ping task. Upgrade qualification
exercises that ordering against an in-memory socket in test_ring_stream_options.
"""

from __future__ import annotations

import asyncio
import functools

from ring_doorbell.webrtcstream import RingWebRtcStream

from halo_server.sdk_contracts import RING_VERSION, accepts

# Keep references to the installed SDK entry points. Replacing one in a running
# process invalidates the corresponding qualification, even at the same version.
_activate = getattr(RingWebRtcStream, "_activate", None)
_close = getattr(RingWebRtcStream, "_close", None)


def activation_supported(version):
    return (
        version == RING_VERSION
        and getattr(RingWebRtcStream, "_activate", None) is _activate
        and accepts(_activate, 1)
        and accepts(getattr(RingWebRtcStream, "handle_answer_message", None), 2)
        and accepts(getattr(RingWebRtcStream, "get_session_message", None), 3, asynchronous=False)
    )


def reader_type(version):
    if version == RING_VERSION and accepts(getattr(RingWebRtcStream, "handle_message", None), 2):
        return RingWebRtcStream
    return None


def stream_registry(device):
    return getattr(device, "_webrtc_streams", None)


def signaling_abort(device, session_id):
    """Retain this socket before SDK close pops its stream and clears websocket."""
    registry = stream_registry(device)
    stream = registry.get(session_id) if isinstance(registry, dict) else None
    if not isinstance(stream, RingWebRtcStream):
        return None
    websocket = stream.websocket
    transport = getattr(websocket, "transport", None)
    if not callable(getattr(transport, "abort", None)):
        return None
    workers = tuple(task for task in (stream.ping_task, stream.read_task) if task is not None)

    async def abort():
        transport.abort()
        if not transport.is_closing():
            return False
        for task in workers:
            if not task.done():
                task.cancel()
        # Consume the reader's connection-lost exception even when SDK close
        # was interrupted before it could join the reader.
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)
        if registry.get(session_id) is stream:
            del registry[session_id]
        return True

    return abort


def activation_events(stream):
    return getattr(stream, "_offered_event", None), getattr(stream, "_sdp_answer_event", None)


def close_patched():
    return (
        getattr(RingWebRtcStream, "_halo_reader_self_await_patch_applied", False)
        and getattr(RingWebRtcStream, "_close", None) is _close_without_self_await
    )


@functools.wraps(_close)
async def _close_without_self_await(self, *, closed_by_self: bool) -> None:
    if getattr(self, "read_task", None) is asyncio.current_task():
        self.read_task = None
    await _close(self, closed_by_self=closed_by_self)


def patch_close(version):
    """Prevent the Ring reader awaiting itself during natural stream retirement."""
    if version != RING_VERSION:
        return False
    if close_patched():
        return True
    if getattr(RingWebRtcStream, "_close", None) is not _close or not accepts(
        _close, 1, closed_by_self=False
    ):
        return False
    RingWebRtcStream._close = _close_without_self_await
    RingWebRtcStream._halo_reader_self_await_patch_applied = True
    return True

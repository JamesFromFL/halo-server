"""Ring SDK 0.9.14 signaling boundary for one WebRTC stream.

The SDK activates before publishing the ping task. Upgrade qualification
exercises that ordering against an in-memory socket in test_ring_stream_options.
"""

from __future__ import annotations

import asyncio
import functools
import uuid

from ring_doorbell import doorbot, webrtcstream
from ring_doorbell.webrtcstream import RingWebRtcStream

from halo_server.media.manager import owned_thread
from halo_server.sdk_contracts import RING_VERSION, accepts

# Keep references to the installed SDK entry points. Replacing one in a running
# process invalidates the corresponding qualification, even at the same version.
_activate = getattr(RingWebRtcStream, "_activate", None)
_close = getattr(RingWebRtcStream, "_close", None)
_generate = getattr(doorbot.RingDoorBell, "generate_async_webrtc_stream", None)


def offer_supported(version):
    return (
        version == RING_VERSION
        and getattr(doorbot.RingDoorBell, "generate_async_webrtc_stream", None) is _generate
        and accepts(_generate, 4, keep_alive_timeout=None)
        and accepts(
            RingWebRtcStream,
            2,
            asynchronous=False,
            keep_alive_timeout=None,
            on_message_callback=None,
            on_close_callback=None,
        )
        and accepts(getattr(RingWebRtcStream, "reader", None), 1)
    )


def split_offer(device):
    """Custom devices implementing only the public SDK method own their own setup."""
    method = getattr(device, "generate_async_webrtc_stream", None)
    return _generate is not None and getattr(method, "__func__", None) is _generate


def register_stream(device, session_id, on_message):
    """Keep the SDK's registration and close contract, including partial opens."""
    registry = stream_registry(device)
    if not isinstance(registry, dict) or session_id in registry:
        raise RuntimeError("Ring stream registration unavailable")

    async def close():
        await device.close_webrtc_stream(session_id)

    stream = RingWebRtcStream(
        device._ring,
        device.device_api_id,
        on_message_callback=on_message,
        keep_alive_timeout=None,  # Halo owns the finite lifetime.
        on_close_callback=close,
    )
    registry[session_id] = stream
    return stream


async def connect_stream(stream, current):
    """Only the ticket and TLS websocket are independent of the final SDP.

    SDK 0.9.14 combines these with live_view in _generate. Split that method
    here, retaining the SDK's reader, answer handling, activation and closure.
    """
    if not current():
        return
    try:
        request = await stream._ring.async_query(
            webrtcstream.RTC_STREAMING_TICKET_ENDPOINT,
            method="POST",
            base_uri=webrtcstream.APP_API_URI,
        )
        if not current():
            return
        uri = webrtcstream.RTC_STREAMING_WEB_SOCKET_ENDPOINT.format(
            uuid.uuid4(), request.json()["ticket"]
        )
        stream.ssl_context = await owned_thread(webrtcstream.ssl.create_default_context)
        if current():
            stream.websocket = await webrtcstream.connect(
                uri, user_agent_header="android:com.ringapp", ssl=stream.ssl_context
            )
    except Exception:
        # Transport errors can contain the ticket-bearing URL.
        raise RuntimeError("Ring signaling connection failed") from None


async def send_offer(stream, sdp):
    """Submit exactly one complete offer after the owner rechecks admission."""
    stream.sdp_offer = sdp
    stream.dialog_id = str(uuid.uuid4())
    offer = {
        "method": "live_view",
        "dialog_id": stream.dialog_id,
        "body": {
            "doorbot_id": stream.device_api_id,
            "stream_options": {"audio_enabled": True, "video_enabled": True},
            "sdp": sdp,
            "type": "offer",
        },
    }
    stream.read_task = asyncio.create_task(stream.reader())
    try:
        await stream.websocket.send(webrtcstream.json_dumps(offer))
    except Exception:
        raise RuntimeError("Ring signaling offer failed") from None
    stream._offered_event.set()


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

"""Ring SDK 0.11.2 signaling boundary for one WebRTC stream.

The SDK activates before publishing the ping task. Upgrade qualification
exercises that ordering against an in-memory socket in test_ring_stream_options.
"""

from __future__ import annotations

import asyncio
import uuid

from ring_doorbell import doorbot, webrtcstream
from ring_doorbell.webrtcstream import RingWebRtcStream

from halo_server.sdk_contracts import RING_VERSION, accepts

# Keep references to the installed SDK entry points. Replacing one in a running
# process invalidates the corresponding qualification, even at the same version.
_activate = getattr(RingWebRtcStream, "_activate", None)
_close = getattr(RingWebRtcStream, "_close", None)
_connect = getattr(RingWebRtcStream, "_connect", None)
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
        and getattr(RingWebRtcStream, "_connect", None) is _connect
        and accepts(_connect, 2)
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

    async def forget_stream():
        # Match RingVideoDevice._generate_stream on a remote close.
        if registry.get(session_id) is stream:
            del registry[session_id]

    stream = RingWebRtcStream(
        device._ring,
        device.device_api_id,
        on_message_callback=on_message,
        keep_alive_timeout=None,  # Halo owns the finite lifetime.
        on_close_callback=forget_stream,
    )
    registry[session_id] = stream
    return stream


async def connect_stream(stream, current):
    """Only the ticket and TLS websocket are independent of the final SDP.

    SDK 0.11.2 combines these with live_view in _generate. Split that method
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
        stream.websocket = await stream._connect(uri)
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
        await stream.websocket.send_json(offer)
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
    # aiohttp exposes no public hard abort. Retain the transport before
    # close() detaches it. Without proof of local teardown keep quarantine.
    transport = getattr(getattr(websocket, "_conn", None), "transport", None)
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


def close_supported(version):
    """The pinned SDK protects both its reader and pinger against self-await."""
    return (
        version == RING_VERSION
        and getattr(RingWebRtcStream, "_close", None) is _close
        and accepts(_close, 1, closed_by_self=False)
    )

"""Offline offer preparation with real aiortc and aioice loopback transports."""

import asyncio
import threading

import pytest
from aioice import ice
from aiortc.sdp import SessionDescription

from halo_server.media.ring_media import RingStreamReceiver


@pytest.mark.asyncio
async def test_ring_submits_both_tracks_without_waiting_for_silent_stun_interface(monkeypatch):
    loop = asyncio.get_running_loop()
    stop = threading.Event()
    responsive, silent = "127.0.0.1", "127.0.0.2"
    mapped = "192.0.2.10"
    transports = []
    cancelled_ports = set()

    async def synthetic_stun(protocol, stun_server):
        transports.append(protocol.transport)
        local = protocol.local_candidate
        if local.host == silent:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled_ports.add(local.port)
                raise
        return ice.Candidate(
            foundation=ice.candidate_foundation("srflx", "udp", local.host),
            component=local.component,
            transport=local.transport,
            priority=ice.candidate_priority(local.component, "srflx"),
            host=mapped,
            port=local.port,
            type="srflx",
            related_address=local.host,
            related_port=local.port,
        ), None

    monkeypatch.setattr(ice, "get_host_addresses", lambda **kwargs: [responsive, silent])
    monkeypatch.setattr(ice, "server_reflexive_candidate", synthetic_stun)

    class Device:
        name = "Loopback camera"

        def get_ice_servers(self):
            self.started = loop.time()
            return ["stun:127.0.0.1:3478"]

        async def generate_async_webrtc_stream(
            self, sdp, session_id, on_rtc_message, *, keep_alive_timeout
        ):
            self.offer_seconds = loop.time() - self.started
            self.offer = SessionDescription.parse(sdp)
            self.session_id = session_id
            stop.set()  # Stop at submission, before any answer or media.

        async def close_webrtc_stream(self, session_id):
            self.closed = session_id

    device = Device()
    await RingStreamReceiver(device, on_video=None).receive(stop)

    assert device.closed == device.session_id
    assert len(transports) == 4
    assert all(transport.is_closing() for transport in transports)
    assert len(cancelled_ports) == 2
    assert {media.kind for media in device.offer.media} == {"audio", "video"}
    for media in device.offer.media:
        assert media.ice_candidates_complete
        hosts = {c.ip: c.port for c in media.ice_candidates if c.type == "host"}
        assert hosts.keys() == {responsive, silent}
        assert hosts[silent] in cancelled_ports
        (reflexive,) = [c for c in media.ice_candidates if c.type == "srflx"]
        assert reflexive.ip == mapped
        assert (reflexive.relatedAddress, reflexive.relatedPort) == (responsive, hosts[responsive])
    assert device.offer_seconds < 2  # aioice's default wait for a silent interface is 5 s.

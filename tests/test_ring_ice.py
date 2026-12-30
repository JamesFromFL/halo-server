"""Ring offer gathering policy, using synthetic paths and loopback only."""

import asyncio
from types import SimpleNamespace

import aioice
import pytest
from aioice import ice
from aiortc import RTCConfiguration, RTCIceServer, RTCPeerConnection

from halo_server.media import aiortc_compat as rtc
from halo_server.media import ring_media

STUN = ("127.0.0.1", 3478)


def protocol(host):
    return SimpleNamespace(local_candidate=SimpleNamespace(host=host))


async def test_failed_binding_preserves_slow_first_success_and_other_timely_paths(monkeypatch):
    hosts = ["127.0.0.1", "127.0.0.2", "127.0.0.3"]
    attempted = []
    first = asyncio.Event()

    async def binding(path, server):
        host = path.local_candidate.host
        attempted.append((host, server))
        if host == hosts[0]:
            raise OSError("unreachable")
        if host == hosts[1]:
            await asyncio.sleep(0.2)  # Later than the usual grace period.
            first.set()
        else:
            await first.wait()
            await asyncio.sleep(0.01)
        return host, None

    monkeypatch.setattr(ice, "server_reflexive_candidate", binding)
    paths = [protocol(host) for host in [*hosts, "::1"]]
    assert set(await rtc._mapped_candidates(paths, STUN, 2)) == set(hosts[1:])
    assert sorted(attempted) == [(host, STUN) for host in hosts]


async def test_without_a_mapping_the_full_budget_applies_and_timeouts_join_probes(monkeypatch):
    settled = asyncio.Event()

    async def binding(path, server):
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            settled.set()

    monkeypatch.setattr(ice, "server_reflexive_candidate", binding)
    loop = asyncio.get_running_loop()
    started = loop.time()
    async with asyncio.timeout(2):
        assert await rtc._mapped_candidates([protocol("127.0.0.1")], STUN, 0.2) == []
    assert loop.time() - started >= 0.18
    assert settled.is_set()


async def test_offer_cancellation_drains_stun_and_restores_only_its_own_connection(monkeypatch):
    config = RTCConfiguration(iceServers=[RTCIceServer(urls="stun:127.0.0.1:3478")])
    peer, other = RTCPeerConnection(config), RTCPeerConnection(config)
    connection = peer.addTransceiver("video").receiver.transport.transport._connection
    untouched = other.addTransceiver("audio").receiver.transport.transport._connection
    original = ice.Connection.get_component_candidates
    started = asyncio.Event()
    monkeypatch.setattr(ice, "get_host_addresses", lambda **kwargs: ["127.0.0.1"])
    # Run the real STUN transaction, suppressing only the outbound datagram.
    monkeypatch.setattr(ice.StunProtocol, "send_stun", lambda *args: started.set())
    task = asyncio.create_task(rtc.set_local_description(peer, await peer.createOffer()))
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        assert untouched.get_component_candidates.__func__ is original
        assert untouched.stun_server == STUN
        (path,) = connection._protocols
        assert path.transactions
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not path.transactions
        assert connection.stun_server == STUN
        assert "get_component_candidates" not in vars(connection)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.gather(peer.close(), other.close())


async def test_cancel_during_second_bind_leaves_first_socket_owned_for_close(monkeypatch):
    loop = asyncio.get_running_loop()
    bind = loop.create_datagram_endpoint
    sockets = []
    second = asyncio.Event()

    async def block_second(*args, **kwargs):
        if sockets:
            second.set()
            await asyncio.Event().wait()
        transport, path = await bind(*args, **kwargs)
        sockets.append(transport)
        return transport, path

    monkeypatch.setattr(loop, "create_datagram_endpoint", block_second)
    connection = ice.Connection(ice_controlling=True, stun_server=STUN)
    task = asyncio.create_task(rtc._gather_component(connection, 1, ["127.0.0.1"] * 2))
    try:
        await asyncio.wait_for(second.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert connection.stun_server == STUN
        await connection.close()
        assert sockets[0].is_closing()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        for transport in sockets:
            transport.close()


@pytest.mark.parametrize("urls", [[], ["stun:127.0.0.1", "turn:127.0.0.1"]])
async def test_host_only_and_turn_use_native_gathering(monkeypatch, urls):
    peer = RTCPeerConnection(RTCConfiguration(iceServers=[RTCIceServer(urls=urls)]))
    connection = peer.addTransceiver("video").receiver.transport.transport._connection
    original = connection.get_component_candidates
    called = []

    async def inspect_gathering(offer):
        called.append(connection.get_component_candidates)

    monkeypatch.setattr(peer, "setLocalDescription", inspect_gathering)
    try:
        await rtc.set_local_description(peer, await peer.createOffer())
        assert called == [original]
    finally:
        await peer.close()


@pytest.mark.parametrize("change", ["version", "gather", "binding"])
def test_startup_rejects_unvalidated_ice_contract(monkeypatch, change):
    if change == "version":
        monkeypatch.setattr(aioice, "__version__", "unqualified")
    elif change == "gather":

        async def missing_timeout(self, component, addresses):
            return []

        monkeypatch.setattr(ice.Connection, "get_component_candidates", missing_timeout)
    else:
        monkeypatch.setattr(ice, "server_reflexive_candidate", None)
    with pytest.raises(ring_media.MediaCompatibilityError, match="aioice candidate gathering"):
        ring_media.validate_media_compatibility()

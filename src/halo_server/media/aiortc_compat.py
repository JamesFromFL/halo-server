"""Validated aiortc receiver, feedback and connection-task integration points.

Keep private field names and supported call shapes here. Version upgrades also
require packet-level tests of keyframes, sender reports, feedback and shutdown.
"""

from __future__ import annotations

import asyncio
from contextlib import ExitStack
from functools import partial
from ipaddress import ip_address

import aioice
import aiortc
from aioice import ice
from aiortc.rtcpeerconnection import RTCPeerConnection
from aiortc.rtcrtpreceiver import RTCRtpReceiver, TimestampMapper

from halo_server.sdk_contracts import AIOICE_VERSION, AIORTC_VERSION, accepts

DECODER_QUEUE = "_RTCRtpReceiver__decoder_queue"
DECODER_THREAD = "_RTCRtpReceiver__decoder_thread"
CODECS = "_RTCRtpReceiver__codecs"
JITTER = "_RTCRtpReceiver__jitter_buffer"
MAPPER = "_RTCRtpReceiver__timestamp_mapper"
ACTIVE = "_RTCRtpReceiver__active_ssrc"
REMOTE = "_RTCRtpReceiver__remote_streams"
RTX = "_RTCRtpReceiver__rtx_ssrc"
LOCAL = "_RTCRtpReceiver__rtcp_ssrc"
_KIND = "_RTCRtpReceiver__kind"
_CONNECT = "_RTCPeerConnection__connect"
_STUN_GRACE_SECONDS = 0.100


def supported():
    return getattr(aiortc, "__version__", None) == AIORTC_VERSION


def _receiver(receiver, kind):
    return (
        supported() and type(receiver) is RTCRtpReceiver and getattr(receiver, _KIND, None) == kind
    )


def rtp_supported(receiver, kind):
    return (
        _receiver(receiver, kind)
        and accepts(getattr(receiver, "_handle_rtp_packet", None), 2)
        and callable(getattr(getattr(receiver, DECODER_QUEUE, None), "put", None))
        and hasattr(receiver, DECODER_THREAD)
        and isinstance(getattr(receiver, CODECS, None), dict)
        and callable(getattr(getattr(receiver, JITTER, None), "add", None))
    )


def _sources(receiver):
    return all(type(getattr(receiver, name, None)) is dict for name in (ACTIVE, REMOTE, RTX))


def clock_supported(receiver, kind):
    mapper = getattr(receiver, MAPPER, None)
    return (
        _receiver(receiver, kind)
        and "_handle_rtcp_packet" not in receiver.__dict__
        and accepts(getattr(receiver, "_handle_rtcp_packet", None), 1)
        and type(mapper) is TimestampMapper
        and hasattr(mapper, "_origin")
        and hasattr(mapper, "_last")
        and _sources(receiver)
    )


def feedback_supported(receiver):
    return (
        _receiver(receiver, "video")
        and "_send_rtcp_pli" not in receiver.__dict__
        and accepts(getattr(receiver, "_send_rtcp_pli", None), 1)
        and accepts(getattr(receiver, "_send_rtcp", None), 1)
        and hasattr(receiver, LOCAL)
        and _sources(receiver)
    )


def lower_observation_supported():
    from aioice.ice import Connection, StunProtocol
    from aiortc.rtcdtlstransport import RTCDtlsTransport

    return (
        supported()
        and getattr(aioice, "__version__", None) == AIOICE_VERSION
        and accepts(getattr(StunProtocol, "datagram_received", None), 3, asynchronous=False)
        and accepts(getattr(Connection, "data_received", None), 3, asynchronous=False)
        and accepts(getattr(RTCDtlsTransport, "_recv_next", None), 1)
        and accepts(getattr(RTCDtlsTransport, "_handle_rtp_data", None), 3)
        and accepts(getattr(RTCDtlsTransport, "_handle_rtcp_data", None), 2)
    )


def ice_gathering_supported():
    return (
        supported()
        and getattr(aioice, "__version__", None) == AIOICE_VERSION
        and accepts(getattr(ice.Connection, "get_component_candidates", None), 4)
        and accepts(getattr(ice, "server_reflexive_candidate", None), 2)
    )


async def _mapping(protocol, server):
    try:
        candidate, _ = await ice.server_reflexive_candidate(protocol, server)
    except Exception:
        # As in aioice, one failed binding doesn't invalidate the other paths.
        return None
    return candidate


async def _mapped_candidates(protocols, server, timeout):
    """Keep aioice's full budget until this transport has a STUN mapping."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    mapped = []
    async with asyncio.TaskGroup() as group:
        pending = {
            group.create_task(_mapping(protocol, server))
            for protocol in protocols
            if ip_address(protocol.local_candidate.host).version == 4
        }
        while pending:
            done, pending = await asyncio.wait(
                pending, timeout=max(0, deadline - loop.time()), return_when=asyncio.FIRST_COMPLETED
            )
            if not done:
                for task in pending:
                    task.cancel()
                break
            for task in done:
                if task.cancelled() or (candidate := task.result()) is None:
                    continue
                if not mapped:
                    # A silent interface mustn't hold the whole offer for five
                    # seconds. Give other paths one shared window to answer.
                    deadline = min(deadline, loop.time() + _STUN_GRACE_SECONDS)
                mapped.append(candidate)
    return mapped


async def _gather_component(connection, component, addresses, timeout=5):
    # aioice takes ownership at the end of each call. Bind one address at a
    # time so cancelling a later bind can't strand sockets from earlier ones.
    candidates = []
    start = len(connection._protocols)
    server = connection.stun_server
    connection.stun_server = None
    try:
        for address in addresses:
            hosts = await ice.Connection.get_component_candidates(
                connection, component, [address], timeout
            )
            candidates.extend(hosts)
    finally:
        connection.stun_server = server
    candidates.extend(await _mapped_candidates(connection._protocols[start:], server, timeout))
    return candidates


async def set_local_description(peer, offer):
    """Scope accelerated gathering to this Ring offer, before SDP is finalized."""
    if not isinstance(peer, RTCPeerConnection):
        return await peer.setLocalDescription(offer)
    if not ice_gathering_supported():
        raise RuntimeError("aioice candidate gathering contract changed")

    gatherers = {tr.receiver.transport.transport.iceGatherer for tr in peer.getTransceivers()}
    with ExitStack() as restore:
        for gatherer in gatherers:
            connection = gatherer._connection
            if (
                gatherer.state != "new"
                or type(connection) is not ice.Connection
                or not connection.stun_server
                or connection.turn_server
                or connection._components != {1}
                or "get_component_candidates" in vars(connection)
            ):
                continue
            connection.get_component_candidates = partial(_gather_component, connection)
            restore.callback(delattr, connection, "get_component_candidates")
        await peer.setLocalDescription(offer)


def connect_supported():
    return supported() and accepts(getattr(RTCPeerConnection, _CONNECT, None), 1)


def install_connect_owner(peer, retain):
    """Own both setDescription connection tasks from the moment they are created.

    aiortc 1.15 calls ensure_future(self.__connect()). Returning the retained
    Task there preserves scheduling and avoids enumerating unrelated loop tasks.
    """
    if not isinstance(peer, RTCPeerConnection):
        # Injected peers using only public description methods have no SDK task.
        return
    if not connect_supported() or _CONNECT in peer.__dict__:
        raise RuntimeError("aiortc connection task contract changed")
    connect = getattr(peer, _CONNECT)

    def owned():
        task = asyncio.create_task(connect())
        retain(task, "aiortc connection")
        return task

    setattr(peer, _CONNECT, owned)

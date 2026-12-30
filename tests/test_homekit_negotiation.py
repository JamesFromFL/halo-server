"""Optional live negotiation timings are numeric diagnostics only."""

import json
import logging
from dataclasses import asdict
from importlib.resources import files
from unittest.mock import Mock

import pytest
from test_homekit_video_broker import VideoOwner

from halo_server.homekit import broker
from halo_server.homekit.ipc import HomeKitProtocolError, decode_body, encode_frame, validate_reply
from halo_server.log_redaction import RedactingFormatter


@pytest.fixture
def start():
    path = files("halo_server.homekit").joinpath("protocol/v1/fixtures.json")
    return next(
        message
        for message in json.loads(path.read_text())["valid"]
        if message["kind"] == "video_start" and "negotiation" in message["payload"]
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("sent_ms", -1),
        ("sent_ms", 2**53),
        ("prepare_ms", -2),
        ("ready_ms", 60001),
        ("read_ms", 0.5),
        ("selected_ms", None),
        ("status_ms", "250"),
        ("subscribed", True),
        ("same_peer", 2),
        ("same_connection", -2),
        ("address", "private"),
    ],
)
def test_negotiation_rejects_unknown_or_out_of_range_values(start, field, value):
    start["payload"]["negotiation"][field] = value
    with pytest.raises(HomeKitProtocolError):
        decode_body(json.dumps(start).encode())


@pytest.mark.parametrize("field", ["same_previous_connection", "connection_seen"])
@pytest.mark.parametrize("value", [-2, 2, 0.5, False, "1", None])
def test_connection_flags_reject_invalid_values(start, field, value):
    start["payload"]["negotiation"][field] = value
    with pytest.raises(HomeKitProtocolError):
        decode_body(json.dumps(start).encode())


def test_negotiation_requires_core_fields_and_both_connection_flags_or_neither(start):
    timing = start["payload"]["negotiation"]
    del timing["pre_setup"]
    for name in timing:
        start["payload"]["negotiation"] = {k: v for k, v in timing.items() if k != name}
        with pytest.raises(HomeKitProtocolError):
            encode_frame(start)


@pytest.mark.parametrize("value", [-2, 86_400_001, True, 0.1, None, "0"])
def test_pre_setup_requires_bounded_ages_only(start, value):
    timing = start["payload"]["negotiation"]
    ages = timing["pre_setup"]
    for name in ages:
        timing["pre_setup"] = ages | {name: value}
        with pytest.raises(HomeKitProtocolError):
            decode_body(json.dumps(start).encode())


def test_pre_setup_is_optional_but_complete_and_has_no_identifiers(start):
    timing = start["payload"]["negotiation"]
    ages = timing["pre_setup"]
    for name in ages:
        timing["pre_setup"] = {k: v for k, v in ages.items() if k != name}
        with pytest.raises(HomeKitProtocolError):
            encode_frame(start)
    timing["pre_setup"] = ages | {"address": "private"}
    with pytest.raises(HomeKitProtocolError):
        encode_frame(start)
    timing["pre_setup"] = ages
    del timing["same_previous_connection"], timing["connection_seen"]
    with pytest.raises(HomeKitProtocolError):
        encode_frame(start)


def test_negotiation_only_on_start(start):
    del start["payload"]["audio_config"]
    start["kind"] = "video_reconfigure"
    with pytest.raises(HomeKitProtocolError):
        encode_frame(start)
    del start["payload"]["negotiation"]
    encode_frame(start)


@pytest.fixture
def owner(start, caplog):
    caplog.set_level(logging.INFO, logger=broker.__name__)
    instance = broker.HomeKitBroker(None, None, live_manager=VideoOwner())
    instance.boot_id = start["boot_id"]
    return instance


@pytest.mark.asyncio
@pytest.mark.parametrize("flags", [None, (-1, -1), (-1, 0), (0, 0), (0, 1), (1, 1)])
async def test_timing_only_logs_selected_values_and_relative_offsets(
    start, owner, monkeypatch, caplog, flags
):
    data = start["payload"]
    data["scope"]["camera_id"] = "private-camera"
    previous, seen = flags or (-1, -1)
    early = data["negotiation"].pop("pre_setup")
    if flags == (0, 1):
        data["negotiation"]["pre_setup"] = early
    else:
        early = dict.fromkeys(early, -1)
    if flags is None:
        del data["negotiation"]["same_previous_connection"], data["negotiation"]["connection_seen"]
    else:
        data["negotiation"].update(same_previous_connection=previous, connection_seen=seen)
    envelope = decode_body(encode_frame(start)[4:])
    monkeypatch.setattr(broker, "monotonic_ns", lambda: 12_345_685_999_999)
    response = await owner.request(envelope)
    assert response["status"] == "accepted"
    validate_reply(envelope, envelope | {"kind": "video_start_result", "payload": response})
    assert len(caplog.records) == 1
    assert RedactingFormatter().format(caplog.records[0]) == (
        "HomeKit live negotiation width=320 height=240 bitrate_kbps=300 "
        "prepare_ms=0 policy_ms=1 reply_ms=2 ready_ms=3 read_ms=13 read_done_ms=14 "
        "selected_ms=292 start_ms=293 dispatch_ms=294 status_ms=-1 "
        f"subscribed=1 same_peer=0 same_connection=-1 same_previous_connection={previous} "
        f"connection_seen={seen} "
        + " ".join(f"{k}={v}" for k, v in early.items())
        + " handoff_ms=7"
    )
    # Diagnostics must never affect the stream request or its reply.
    first = owner.live_manager.calls[0]
    assert asdict(first[-1]) == data["config"]
    del data["negotiation"]
    assert await owner.request(start) == response
    assert owner.live_manager.calls == [first, first]
    assert len(caplog.records) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "delta,expected", [(-1, -1), (0, 0), (60000, 60000), (60001, -1), (None, -1)]
)
async def test_clock_bounds_and_unavailable_clock(
    start, owner, caplog, monkeypatch, delta, expected
):
    anchor = start["payload"]["negotiation"]["sent_ms"]
    clock = (
        Mock(side_effect=OSError("private"))
        if delta is None
        else Mock(return_value=(anchor + delta) * 1_000_000)
    )
    monkeypatch.setattr(broker, "monotonic_ns", clock)
    assert (await owner.request(start))["status"] == "accepted"
    assert caplog.messages[0].endswith(f" handoff_ms={expected}")
    assert "private" not in caplog.text


@pytest.mark.asyncio
async def test_logger_failure_never_interrupts_video_start(start, owner, monkeypatch):
    monkeypatch.setattr(broker._log, "info", Mock(side_effect=RuntimeError("log unavailable")))
    assert (await owner.request(start))["status"] == "accepted"
    assert owner.live_manager.calls[0][0] == "start"

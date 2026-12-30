"""Runtime failures disclose fixed codes and classes, never peer content."""

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from halo_server.homekit.ipc import HomeKitProtocolError
from halo_server.homekit.runtime import HomeKitRuntime, _failure_reason


def runtime():
    owner = HomeKitRuntime(
        Path("/unused/node"),
        Path("/unused/main.js"),
        build_id="diagnostics-fixture",
        on_retired=AsyncMock(),
    )
    owner._terminate = AsyncMock()
    return owner


@pytest.mark.asyncio
async def test_stderr_only_logs_exact_fixed_fatal_codes_once_and_bounds_long_lines(caplog):
    reader = asyncio.StreamReader()
    owner = runtime()
    task = asyncio.create_task(owner._read_stderr(reader))
    for data in (
        b"private pairing 123-45-678\nHalo HAP adapter: token=private\n",
        b"x" * 65536,
        b"Halo HAP adapter: session-failed\n",  # Tail of oversized line is not a new line.
        b"Halo HAP adapter: sess",
        b"ion-failed\nHalo HAP adapter: session-failed\n",
        b"Halo HAP adapter: control-failed secret\n",
        b"Halo HAP adapter: bulk-failed\n",
    ):
        reader.feed_data(data)
        await asyncio.sleep(0)
    reader.feed_eof()
    await task
    assert [record.getMessage() for record in caplog.records] == [
        "HomeKit adapter fatal code=session-failed",
        "HomeKit adapter fatal code=bulk-failed",
    ]


@pytest.mark.asyncio
async def test_child_failure_logs_kind_class_and_fixed_reason_without_error_text(caplog):
    owner = runtime()

    async def fail():
        raise TimeoutError("private-camera-url=secret")

    task = asyncio.create_task(fail())
    await asyncio.gather(task, return_exceptions=True)
    owner._child_done(task, "private-wire-identity", "recording_settings_update")
    await asyncio.gather(*owner._failure_tasks)
    assert "kind=recording_settings_update error_class=TimeoutError reason=timeout" in caplog.text
    assert "private" not in caplog.text and "secret" not in caplog.text
    assert owner._terminate.await_count == 1


def test_unknown_protocol_text_is_never_logged_as_a_reason():
    assert _failure_reason(HomeKitProtocolError("camera-key=private")) == "protocol_rejected"
    assert _failure_reason(HomeKitProtocolError("too many HomeKit adapter requests")) == (
        "child_capacity"
    )


@pytest.mark.asyncio
async def test_camera_listener_fallback_logs_only_an_exact_warning_once(caplog):
    reader = asyncio.StreamReader()
    reader.feed_data(b"Halo HAP: port-fallback secret\n")
    reader.feed_data(b"Halo HAP: port-fallback\n" * 2)
    reader.feed_eof()
    await runtime()._read_stderr(reader)
    assert [(record.levelname, record.getMessage()) for record in caplog.records] == [
        ("WARNING", "HomeKit camera preferred port unavailable, using fallback")
    ]

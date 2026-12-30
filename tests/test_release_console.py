"""A companion startup failure cannot veto a verified camera daemon."""

import errno
import socket
from datetime import datetime, timedelta

import pytest
from test_activation_intent import operator
from test_web_lifecycle import A, B, FakeUnits

from halo_server.configuration import ConfigurationStore, ServerConfiguration, ServerMode
from halo_server.release_activation import ActivationError, PolicyStore, SelectionStore
from halo_server.release_service import UNIT_NAME, WEB_UNIT_NAME
from halo_server.web import settings


@pytest.fixture
def installation(tmp_path):
    units = FakeUnits(tmp_path)
    ConfigurationStore(units.paths.configuration_file).save(
        ServerConfiguration(mode=ServerMode.RING_ONLY)
    )
    SelectionStore(units.prefix).activate(A, expected_revision=0)
    PolicyStore(units.paths.state_directory).advance(14)
    return units


@pytest.mark.asyncio
@pytest.mark.parametrize("rollback", [False, True])
@pytest.mark.parametrize(
    "problem",
    ["certificate_expired", "address_unavailable", "web_start_failed", "web_health_failed"],
)
async def test_console_failure_only_warns_on_activation_and_daemon_rollback(
    installation, monkeypatch, problem, rollback
):
    units = installation
    op = operator(units)
    service = op.service
    if problem == "certificate_expired":
        settings.configure(units.paths)

        class AfterExpiry(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(days=366)

        monkeypatch.setattr(settings, "datetime", AfterExpiry)
        with pytest.raises(settings.WebSettingsError):
            settings.tls_context(units.paths, settings.SettingsStore(units.paths).load())
    if problem == "address_unavailable":
        settings.configure(units.paths, host="192.0.2.17", allow_lan=True)
        bind = socket.socket.bind

        def missing_address(sock, address):
            if isinstance(address, tuple) and address[0] == "192.0.2.17":
                raise OSError(errno.EADDRNOTAVAIL, "synthetic interface removal")
            return bind(sock, address)

        monkeypatch.setattr(socket.socket, "bind", missing_address)

    async def command(unit, *args):
        result = await units.command(unit, *args)
        if unit == WEB_UNIT_NAME and args[0] == "start":
            # An active service can still fail the local readiness poll.
            units.rows[unit]["active"] = problem == "web_health_failed"
            if problem == "web_start_failed":
                raise ActivationError("synthetic start failure", code="service_failed")
        return result

    poll = service._poll

    async def health(client, reference, predicate):
        if client is service.web_client or (rollback and reference == B):
            return False
        return await poll(client, reference, predicate)

    service.command = command
    service._poll = health
    result = await op.activate(B, expected_revision=1)
    assert result.status == ("rolled_back" if rollback else "active")
    assert result.selection.active == (A if rollback else B)
    assert result.code == ("local_health_failed" if rollback else "ok")
    assert service.web_warning == problem
    assert result.web_warning == result.as_dict()["web_warning"] == problem
    assert units.rows[UNIT_NAME]["active"]
    assert units.rows[WEB_UNIT_NAME]["active"] == (problem == "web_health_failed")
    assert units.calls.count((UNIT_NAME, "stop")) == (2 if rollback else 1)
    assert all(row["enabled"] for row in units.rows.values())
    assert service.intent.load().phase == "idle"


@pytest.mark.asyncio
async def test_console_failure_does_not_hide_failed_rollback_daemon(installation):
    units = installation
    op = operator(units)

    async def unhealthy(*_args):
        return False

    op.service._poll = unhealthy
    result = await op.activate(B, expected_revision=1)
    assert (result.status, result.code) == ("stopped", "rollback_health_failed")
    assert result.selection.active == A
    assert not any(row["active"] for row in units.rows.values())
    assert units.calls.count((UNIT_NAME, "start")) == 2
    assert (WEB_UNIT_NAME, "start") not in units.calls
    assert op.service.intent.load().phase == "stopped"


@pytest.mark.asyncio
async def test_console_startup_retries_failed_unit_and_recovers_without_stale_warning(
    installation,
):
    units = installation
    op = operator(units)
    units.rows[WEB_UNIT_NAME]["active"] = False

    async def failed_web(unit, *args):
        result = await units.command(unit, *args)
        if unit == WEB_UNIT_NAME:
            if args[0] == "show" and (unit, "stop") not in units.calls:
                return result.replace(b"ActiveState=inactive", b"ActiveState=failed")
            if args[0] == "start":
                raise ActivationError("lost response", code="service_failed")
        return result

    op.service.command = failed_web
    first = await op.activate(B, expected_revision=1)
    assert units.rows[UNIT_NAME]["active"] and first.status == "active"
    assert (WEB_UNIT_NAME, "reset-failed") in units.calls
    assert first.web_warning == "web_start_failed"
    op.service.command = units.command
    retry = await op.activate(B, expected_revision=first.selection.revision)
    assert retry.status == "active" and retry.web_warning is None
    assert all(row["active"] for row in units.rows.values())


@pytest.mark.asyncio
async def test_stale_daemon_health_reply_cannot_commit_after_unit_exit(installation):
    units = installation
    op = operator(units)
    service = op.service
    poll = service._poll

    async def exit_during_health(client, reference, predicate):
        ready = await poll(client, reference, predicate)
        if (
            client is service.client
            and reference == B
            and service.intent.load().phase == "checking"
        ):
            units.rows[UNIT_NAME]["active"] = False
        return ready

    service._poll = exit_during_health
    result = await op.activate(B, expected_revision=1)
    assert result.status == "rolled_back" and result.selection.active == A
    assert all(row["active"] for row in units.rows.values())

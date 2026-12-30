"""Isolated service intent, repair and recovery with synthetic units."""

import pytest
from test_web_lifecycle import A, FakeUnits, release

from halo_server.release_activation import ActivationError
from halo_server.release_service import UNIT_NAME, WEB_UNIT_NAME


@pytest.mark.asyncio
@pytest.mark.parametrize("interruption", ["stopping", "stopped", "disabled"])
async def test_uninstall_restores_pre_stop_masks_on_failure(tmp_path, interruption):
    units = FakeUnits(tmp_path)
    units.rows[UNIT_NAME]["enabled"] = False
    controller = units.controller()

    async def command(unit, *args):
        result = await units.command(unit, *args)
        if interruption == "stopping" and (unit, args) == (UNIT_NAME, ("stop",)):
            raise ActivationError("lost reply")
        return result

    controller.command = command
    if interruption == "stopping":
        with pytest.raises(ActivationError, match="lost reply"):
            await controller.stop()
    else:
        await controller.stop()
        if interruption == "disabled":
            await controller.disable()
    assert not any(row["active"] for row in units.rows.values())
    saved = controller.intent.load()
    assert saved.phase == ("stopping" if interruption == "stopping" else "stopped")
    assert saved.daemon_active and not saved.daemon_enabled and saved.web_active
    await controller.configure(release())
    await controller.before_select(release())
    await controller.start(A)
    assert await controller.healthy(A)
    assert all(row["active"] for row in units.rows.values())
    assert not units.rows[UNIT_NAME]["enabled"] and units.rows[WEB_UNIT_NAME]["enabled"]
    assert controller.intent.load().phase == "idle"


@pytest.mark.asyncio
async def test_capture_managed_pids_and_retry_busy_drain_before_any_stop(tmp_path):
    units = FakeUnits(tmp_path)
    controller = units.controller()
    await controller.capture_intent()
    assert controller.managed_pids == {row["pid"] for row in units.rows.values()}
    assert not controller.stop_attempted and not units.calls

    async def pending(method):
        return {"drained": False, "pending_operations": 1}

    drain = controller.web_client.request
    controller.web_client.request = pending
    with pytest.raises(ActivationError) as error:
        await controller.stop()
    assert error.value.code == "busy"
    assert not controller.stop_attempted and not units.calls
    controller.web_client.request = drain
    await controller.stop()
    assert controller.stop_attempted and controller.intent.load().phase == "stopped"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failed", "enabled", "wanted"),
    [(True, False, True), (True, True, True), (False, True, True), (False, False, False)],
)
async def test_repair_recovers_failed_or_enabled_daemon_but_preserves_disabled_stop(
    tmp_path, failed, enabled, wanted
):
    units = FakeUnits(tmp_path)
    units.rows[UNIT_NAME].update(active=False, enabled=enabled)
    controller = units.controller()
    rate_limited = failed

    async def command(unit, *args):
        nonlocal rate_limited
        if unit == UNIT_NAME:
            if args[0] == "show" and failed and (unit, "stop") not in units.calls:
                report = await units.command(unit, *args)
                return report.replace(b"ActiveState=inactive", b"ActiveState=failed")
            if args[0] == "reset-failed":
                rate_limited = False
            if args[0] == "start" and rate_limited:
                raise ActivationError("systemd start limit reached", code="service_failed")
        return await units.command(unit, *args)

    controller.command = command
    await controller.configure(release())
    await controller.stop()
    await controller.before_select(release())
    await controller.start(A)
    assert await controller.healthy(A)
    assert units.rows[UNIT_NAME]["active"] is wanted
    assert units.rows[UNIT_NAME]["enabled"] is enabled
    assert controller.daemon_wanted is wanted
    assert units.calls.count((UNIT_NAME, "start")) == int(wanted)
    if failed:
        assert units.calls.index((UNIT_NAME, "reset-failed")) < units.calls.index(
            (UNIT_NAME, "start")
        )

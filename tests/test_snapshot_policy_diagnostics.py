"""Snapshot privacy denials are expected, scoped and safe to report."""

import pytest
from test_homekit_controller import configured
from test_homekit_interop_diagnostics import bridge, notice
from test_native_service import Camera, select, service_fixture

from halo_server.homekit.models import CameraPolicy, HomeKitOperationError


def denied(controller, boot, scope):
    with pytest.raises(HomeKitOperationError) as failure:
        controller.authorize(boot, scope, "snapshots")
    assert failure.value.code == "policy_denied"


@pytest.mark.asyncio
async def test_snapshot_denial_logged_once_per_camera_and_reason_until_restored(caplog):
    controller, backend, boot, (first, second) = await configured(2)
    backend.permission_allowed = lambda scope, permission: False
    backend.snapshot_denial_reason = lambda scope: "ring_motion_disabled"
    for _ in range(12):
        denied(controller, boot, first)
        denied(controller, boot, second)
    assert len(caplog.records) == 2
    backend.snapshot_denial_reason = lambda scope: "source_stale"
    denied(controller, boot, first)
    denied(controller, boot, second)
    backend.permission_allowed = lambda scope, permission: True
    controller.authorize(boot, first, "snapshots")
    backend.permission_allowed = lambda scope, permission: False
    denied(controller, boot, first)
    denied(controller, boot, second)
    assert len(caplog.records) == 5
    assert caplog.text.count("source_stale") == 3
    backend.snapshot_denial_reason = lambda scope: "private details"
    denied(controller, boot, second)
    assert "private details" not in caplog.text
    assert first.profile_id not in caplog.text
    await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("setting", "value", "reason"),
    [
        ("motion_detection_enabled", False, "ring_motion_disabled"),
        ("live_view_disabled", True, "ring_live_disabled"),
        ("motion_detection_enabled", None, "source_unknown"),
    ],
)
async def test_snapshot_denial_names_ring_or_homekit_policy(
    tmp_path, caplog, setting, value, reason
):
    camera = Camera()
    camera._attrs["settings"][setting] = value
    service, client, _ = service_fixture(tmp_path, cameras=[camera])
    boot, scope = await select(service, snapshots=True)
    denied(service.homekit, boot, scope)
    assert reason in caplog.text
    scope = await service.homekit.update_policy(boot, scope, CameraPolicy(synchronized=True))
    denied(service.homekit, boot, scope)
    assert "homekit_snapshots_disabled" in caplog.text
    scope = await service.homekit.update_policy(boot, scope, CameraPolicy())
    denied(service.homekit, boot, scope)
    assert "homekit_unsynchronized" in caplog.text
    assert not client.submissions
    assert scope.profile_id not in caplog.text
    await service.homekit.close()


@pytest.mark.asyncio
async def test_adapter_policy_echo_does_not_log_again_or_hide_unrelated_errors(caplog):
    value = bridge()
    for _ in range(12):
        value._diagnostic_last.clear()  # simulate requests farther apart than the rate limit
        await value._notice(notice("snapshot", "snapshot-policy-denied"))
    await value._notice(notice("snapshot", "snapshot-timeout"))
    assert [record.getMessage() for record in caplog.records] == [
        "HomeKit operation snapshot failed: snapshot-timeout"
    ]

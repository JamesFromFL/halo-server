"""Private, restart-only live smoothing preferences and daemon boundaries."""

import json
import socket
import stat
from uuid import uuid4

import pytest
from test_homekit_live import CONFIG, KEY, SALT, DeferredAdapter
from test_native_service import select, service_fixture

from halo_server.api.admin import AdminProtocolError, AdminServer
from halo_server.configuration import MAX_REVISION, ConfigurationStore, ServerConfiguration
from halo_server.owner_client import AdminClient, AdminClientError


def setting(revision, saved, applied):
    return dict(
        available=True,
        revision=revision,
        saved=saved,
        applied=applied,
        restart_required=saved != applied,
    )


async def save(service, revision, enabled):
    return await service.handle_admin(
        "live_smoothing_set", {"expected_revision": revision, "enabled": enabled}
    )


@pytest.mark.asyncio
async def test_live_smoothing_default_and_restart_roundtrip(tmp_path):
    path = tmp_path / "state" / "live-smoothing.json"
    for revision, applied in enumerate([True, False, True]):
        service, _, _ = service_fixture(tmp_path)
        server = AdminServer(tmp_path / "a.sock", service.handle_admin)
        await server.start()
        try:
            client = AdminClient(server.socket_path)
            assert await client.live_smoothing_get() == setting(revision, applied, applied)
            assert service._homekit_bridge._live._live_smoothing is applied
            if revision == 0:
                assert not path.parent.exists()
            if revision == 2:
                break
            mode = await client.configuration_get()
            expected = setting(revision + 1, not applied, applied)
            assert await client.live_smoothing_set(revision, not applied) == expected
            assert await client.live_smoothing_get() == expected
            assert await client.configuration_get() == mode
            assert (await client.doctor())["runtime"]["restart_required"]
            assert stat.S_IMODE(path.stat().st_mode) == 0o600
            assert json.loads(path.read_bytes()) == {
                "revision": revision + 1,
                "enabled": not applied,
            }
        finally:
            await server.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("initial", [False, True])
async def test_save_during_live_view_applies_only_after_restart(tmp_path, initial):
    if not initial:
        await save(service_fixture(tmp_path)[0], 0, False)
    service, _, _ = service_fixture(tmp_path)
    live = service._homekit_bridge._live
    live._adapter_factory = DeferredAdapter
    boot, scope = await select(service, streaming=True)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
            peer.bind(("127.0.0.1", 0))
            for view in range(2):
                identity = str(uuid4())
                await live.prepare(
                    boot,
                    scope,
                    identity,
                    source_address="127.0.0.1",
                    target_address="127.0.0.1",
                    address_version="ipv4",
                    target_port=peer.getsockname()[1],
                    key=KEY,
                    salt=SALT,
                )
                await live.start(boot, scope, identity, CONFIG)
                assert live.diagnostics()["active"][0]["playout"]["enabled"] is initial
                if view == 0:
                    result = await save(service, int(not initial), not initial)
                    assert result["restart_required"] and result["applied"] is initial
                    assert live.diagnostics()["active"][0]["playout"]["enabled"] is initial
                await live.stop(boot, scope, identity)
                assert live.diagnostics()["recent"][-1]["playout"]["enabled"] is initial
    finally:
        await live.close()
        await service.homekit.detach()
    restarted, _, _ = service_fixture(tmp_path)
    assert restarted._homekit_bridge._live._live_smoothing is not initial


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("payload", "mode"),
    [
        (b"broken", 0o600),
        (b'{"revision":1,"enabled":false}', 0o644),
        (b'{"revision":1,"enabled":0}', 0o600),
        (b'{"revision":true,"enabled":false}', 0o600),
        (b'{"enabled":false}', 0o600),
        (b'{"revision":1,"enabled":false,"extra":true}', 0o600),
        (b'{"revision":1,"enabled":false,"enabled":true}', 0o600),
        (b"[]", 0o600),
        pytest.param(b"x" * 4097, 0o600, id="oversize"),
    ],
)
async def test_unreadable_setting_preserved_and_warned_once(tmp_path, caplog, payload, mode):
    path = tmp_path / "state" / "live-smoothing.json"
    path.parent.mkdir(mode=0o700)
    path.write_bytes(payload)
    path.chmod(mode)
    service, _, _ = service_fixture(tmp_path)
    assert service._homekit_bridge._live._live_smoothing
    for _ in range(2):
        assert await service.handle_admin("live_smoothing_get", {}) == {
            "available": False,
            "applied": True,
            "code": "unreadable",
        }
    with pytest.raises(AdminProtocolError) as error:
        await save(service, 0, False)
    assert error.value.code == "configuration_unavailable"
    assert path.read_bytes() == payload and stat.S_IMODE(path.stat().st_mode) == mode
    assert len([r for r in caplog.records if "live-smoothing.json" in r.message]) == 1


@pytest.mark.asyncio
async def test_revision_conflict_revert_and_failed_save(tmp_path, monkeypatch):
    service, _, _ = service_fixture(tmp_path)
    assert await save(service, 0, False) == setting(1, False, True)
    with pytest.raises(AdminProtocolError) as conflict:
        await save(service, 0, True)
    assert conflict.value.code == "configuration_conflict"

    def fail(*args, **kwargs):
        raise OSError("No space")

    with monkeypatch.context() as patch:
        patch.setattr("halo_server.private_json.os.replace", fail)
        with pytest.raises(AdminProtocolError) as failed:
            await save(service, 1, True)
    assert failed.value.code == "configuration_unavailable"
    assert await service.handle_admin("live_smoothing_get", {}) == setting(1, False, True)
    assert await save(service, 1, True) == setting(2, True, True)
    assert not (await service.handle_admin("doctor", {}))["runtime"]["restart_required"]


@pytest.mark.asyncio
async def test_operating_configuration_stays_rollback_compatible(tmp_path):
    store = ConfigurationStore(tmp_path / "state" / "configuration.json")
    mode = store.save(ServerConfiguration())
    original = store.path.read_bytes()
    service, _, _ = service_fixture(tmp_path)
    await save(service, 0, False)
    # Batch 5b rejects even one extra key, including in an otherwise valid file.
    assert store.path.read_bytes() == original
    assert set(json.loads(original)) == {
        "version",
        "revision",
        "mode",
        "plugin_host",
        "plugin_port",
        "rtsp_host",
        "rtsp_port",
    }
    assert mode.version == 1 and store.load() == mode


@pytest.mark.asyncio
async def test_strict_smoothing_admin_contract(tmp_path):
    service, _, _ = service_fixture(tmp_path)
    valid = {"expected_revision": 0, "enabled": False}
    for params in (
        {},
        {"enabled": False},
        valid | {"extra": 0},
        *(valid | {"enabled": v} for v in (0, 1, "off", None)),
        *(valid | {"expected_revision": v} for v in (-1, True, MAX_REVISION + 1, None)),
    ):
        with pytest.raises(AdminProtocolError) as error:
            await service.handle_admin("live_smoothing_set", params)
        assert error.value.code == "bad_params"
    with pytest.raises(AdminProtocolError):
        await service.handle_admin("live_smoothing_get", valid)
    assert await service.handle_admin("live_smoothing_get", {}) == setting(0, True, True)


@pytest.mark.asyncio
async def test_client_rejects_invalid_smoothing_responses(tmp_path, monkeypatch):
    client = AdminClient(tmp_path / "unused")
    good = setting(1, False, True)
    for update in (
        {"revision": True},
        {"saved": 0},
        {"applied": None},
        {"restart_required": False},
        {"available": False},
        {"extra": True},
    ):

        async def malformed(method, value=good | update, **params):
            return value

        monkeypatch.setattr(client, "request", malformed)
        with pytest.raises(AdminClientError) as error:
            await client.live_smoothing_get()
        assert error.value.code == "bad_response"

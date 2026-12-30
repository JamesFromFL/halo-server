"""Model systemd's restart delay after a managed service exits unsuccessfully."""

import pytest
from test_activation_intent import operator
from test_web_lifecycle import A, B, FakeUnits, release

from halo_server.configuration import ConfigurationStore, ServerConfiguration, ServerMode
from halo_server.release_activation import ActivationError, PolicyStore, SelectionStore
from halo_server.release_service import UNIT_NAME, WEB_UNIT_NAME


class RestartingUnits(FakeUnits):
    retry = None
    limited = None
    substate = "auto-restart"
    pid = 0

    def crash(self, unit):
        self.rows[unit]["active"] = False
        self.retry = self.limited = unit

    async def command(self, unit, *args):
        if unit == self.limited:
            if args[0] == "start":
                raise ActivationError("start limit", code="service_failed")
            if args[0] == "reset-failed":
                self.limited = None
        result = await super().command(unit, *args)
        if unit == self.retry:
            if args[0] == "show":
                result = result.replace(b"ActiveState=inactive", b"ActiveState=activating")
                result = result.replace(b"MainPID=0", f"MainPID={self.pid}".encode())
                if "SubState" in args[1]:
                    result += f"SubState={self.substate}\n".encode()
            elif args[0] == "stop":
                self.retry = None
        return result


@pytest.fixture
def units(tmp_path):
    installation = RestartingUnits(tmp_path)
    ConfigurationStore(installation.paths.configuration_file).save(
        ServerConfiguration(mode=ServerMode.RING_ONLY)
    )
    SelectionStore(installation.prefix).activate(A, expected_revision=0)
    PolicyStore(installation.paths.state_directory).advance(14)
    return installation


@pytest.mark.asyncio
@pytest.mark.parametrize("unit", [UNIT_NAME, WEB_UNIT_NAME])
async def test_crash_in_systemd_restart_delay_allows_automatic_rollback(units, unit):
    op = operator(units)
    poll = op.service._poll

    async def check(client, reference, predicate):
        if (
            reference == B
            and client is op.service.client
            and (unit == UNIT_NAME or op.service.intent.load().phase == "checking")
        ):
            units.crash(unit)
            return False
        return await poll(client, reference, predicate)

    op.service._poll = check
    result = await op.activate(B, expected_revision=1)
    assert result.status == "rolled_back" and result.selection.active == A
    assert all(row["active"] for row in units.rows.values())
    assert (unit, "reset-failed") in units.calls
    assert op.service.intent.load().phase == "idle"


@pytest.mark.asyncio
@pytest.mark.parametrize("unit", [UNIT_NAME, WEB_UNIT_NAME])
async def test_retry_after_interrupted_start_can_stop_pending_auto_restart(units, unit):
    first = units.controller()
    await first.configure(release())
    await first.stop()
    await first.start(A)
    units.crash(unit)
    result = await operator(units).activate(B, expected_revision=1)
    assert result.status == "active" and result.selection.active == B
    assert all(row["active"] for row in units.rows.values())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pending,substate,pid",
    [(False, "auto-restart", 0), (True, "start-pre", 0), (True, "auto-restart", 9)],
)
async def test_other_unit_transitions_still_block_before_stop(units, pending, substate, pid):
    if pending:
        await units.controller().stop()
    units.crash(UNIT_NAME)
    units.substate, units.pid = substate, pid
    calls = units.calls.copy()
    with pytest.raises(ActivationError) as error:
        await operator(units).activate(B, expected_revision=1)
    assert error.value.code == "busy"
    assert units.calls == calls

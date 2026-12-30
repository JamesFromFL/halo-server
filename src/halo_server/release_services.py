"""Two fixed managed units, preserving independent owner startup intent.

The release operator owns the canonical maintenance lock around these calls.
Neither this controller nor the web companion releases a live process lease.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import os
import re
import socket
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from uuid import UUID

from halo_server.api.admin import AdminProtocolError
from halo_server.media.manager import owned_thread
from halo_server.private_json import PrivateJsonError, PrivateJsonStore
from halo_server.release_activation import (
    ActivationConflict,
    ActivationError,
    ReleaseReference,
    ReleaseSelection,
    decode_selection,
    storage_full,
)
from halo_server.release_legacy import capture_owner, verify_stopped
from halo_server.release_service import (
    HEALTH_SECONDS,
    UNIT_NAME,
    WEB_UNIT_NAME,
    _prepare_unit,
    _systemctl,
    _unit_directory,
    _unit_metadata,
    local_release_healthy,
    render_user_unit,
    render_web_unit,
)
from halo_server.tui.client import AdminClientError

UNIT_PROPERTIES = (
    "LoadState",
    "ActiveState",
    "UnitFileState",
    "FragmentPath",
    "DropInPaths",
    "NeedDaemonReload",
    "InvocationID",
    "MainPID",
)


async def unit_command(unit, *arguments):
    return await _systemctl(*arguments, unit=unit)


@dataclass(frozen=True)
class UnitState:
    exists: bool
    active: bool
    enabled: bool
    invocation: str = ""
    pid: int = 0
    failed: bool = False


def validate_unit_file(config_directory, prefix, state_directory, unit):
    """Check exact owner-installed bytes without changing files or permissions."""
    if unit not in {UNIT_NAME, WEB_UNIT_NAME}:
        raise ActivationError("Unknown managed user unit", code="bad_parameters")
    render = render_user_unit if unit == UNIT_NAME else render_web_unit
    expected = render(prefix, state_directory=state_directory).encode()
    directory = _unit_directory(Path(config_directory) / "systemd" / "user", create=False)
    descriptor = -1
    try:
        descriptor = os.open(
            unit, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=directory
        )
        metadata = _unit_metadata(descriptor)
        if metadata.st_size != len(expected) or os.read(descriptor, len(expected) + 1) != expected:
            raise ActivationError("A different user unit is installed", code="unit_conflict")
    except OSError as error:
        raise ActivationError("Managed unit cannot be verified", code="unit_conflict") from error
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        os.close(directory)


async def inspect_unit(
    unit, prefix, paths, config_directory, *, command=unit_command, recovering=False
):
    if unit not in {UNIT_NAME, WEB_UNIT_NAME}:
        raise ActivationError("Unknown managed user unit", code="bad_parameters")
    properties = (*UNIT_PROPERTIES, "SubState") if recovering else UNIT_PROPERTIES
    raw = await command(unit, "show", "--property=" + ",".join(properties))
    try:
        if not isinstance(raw, bytes) or len(raw) > 4096:
            raise ValueError
        rows = {}
        for line in raw.decode("utf-8").splitlines():
            name, value = line.split("=", 1)
            if name in rows or name not in properties:
                raise ValueError
            rows[name] = value
        substate = rows.pop("SubState", None)
        if set(rows) != set(UNIT_PROPERTIES):
            raise ValueError
        if rows["LoadState"] == "not-found":
            if rows["ActiveState"] != "inactive" or rows["FragmentPath"] or rows["DropInPaths"]:
                raise ValueError
            return UnitState(False, False, False)
        expected_path = Path(config_directory) / "systemd" / "user" / unit
        if (
            rows["LoadState"] != "loaded"
            or rows["FragmentPath"] != str(expected_path)
            or rows["DropInPaths"]
            or rows["NeedDaemonReload"] != "no"
            or rows["UnitFileState"] not in {"enabled", "disabled"}
        ):
            raise ActivationError("Managed unit is customized or unavailable", code="unit_conflict")
        # Restart=on-failure can leave a crashed unit waiting for RestartSec.
        # Only pending maintenance may cancel this timer. Keep ordinary start
        # transitions, unknown substates and live processes out of recovery.
        retrying = (
            recovering
            and rows["ActiveState"] == "activating"
            and substate == "auto-restart"
            and rows["MainPID"] == "0"
        )
        if not retrying and rows["ActiveState"] not in {"active", "inactive", "failed"}:
            raise ActivationError("Managed unit is changing state", code="busy")
        invocation = rows["InvocationID"]
        if invocation and re.fullmatch(r"[a-f0-9]{32}", invocation) is None:
            raise ValueError
        if not rows["MainPID"].isascii() or not rows["MainPID"].isdecimal():
            raise ValueError
        pid = int(rows["MainPID"])
        if rows["ActiveState"] == "active" and (pid <= 0 or not invocation):
            raise ValueError
    except (ValueError, UnicodeError, TypeError) as error:
        raise ActivationError("Managed unit state is unavailable", code="service_failed") from error
    await owned_thread(validate_unit_file, config_directory, prefix, paths.state_directory, unit)
    return UnitState(
        True,
        rows["ActiveState"] == "active",
        rows["UnitFileState"] == "enabled",
        invocation,
        pid,
        failed=retrying or rows["ActiveState"] == "failed",
    )


@dataclass(frozen=True)
class WebStartup:
    version: int = 1
    revision: int = 0
    suppressed: bool = False
    active: bool = False
    enabled: bool = False

    def __post_init__(self):
        if (
            type(self.version) is not int
            or self.version != 1
            or type(self.revision) is not int
            or not 0 <= self.revision < 2**53
            or any(
                type(value) is not bool for value in (self.suppressed, self.active, self.enabled)
            )
        ):
            raise PrivateJsonError("Web startup intent is invalid")

    def as_dict(self):
        return asdict(self)


def _decode_startup(value):
    if set(value) != set(WebStartup().as_dict()):
        raise PrivateJsonError("Web startup intent is invalid")
    return WebStartup(**value)


def startup_store(state):
    return PrivateJsonStore(
        Path(state) / "web-startup.json",
        snapshot_type=WebStartup,
        decode=_decode_startup,
        default=WebStartup,
        max_bytes=4096,
        label="Web startup intent",
        noun="web startup intent",
        error_type=PrivateJsonError,
        conflict_type=PrivateJsonError,
    )


@dataclass(frozen=True)
class ServiceIntent:
    """Desired startup state survives a stopped unit and a new operator process."""

    version: int = 1
    revision: int = 0
    phase: str = "idle"
    prefix: str = ""
    daemon_active: bool = False
    daemon_enabled: bool = False
    web_active: bool = False
    web_enabled: bool = False
    rollback_from: ReleaseSelection | None = None

    def __post_init__(self):
        flags = self.daemon_active, self.daemon_enabled, self.web_active, self.web_enabled
        if (
            type(self.version) is not int
            or self.version != (2 if self.rollback_from is not None else 1)
            or self.rollback_from is not None
            and (
                self.phase == "idle"
                or not isinstance(self.rollback_from, ReleaseSelection)
                or self.rollback_from.previous is None
                or self.rollback_from.previous == self.rollback_from.active
                or self.rollback_from.revision < 1
            )
            or type(self.revision) is not int
            or not 0 <= self.revision < 2**53
            or any(type(value) is not bool for value in flags)
            or self.phase
            not in ("idle", "stopping", "stopped", "selecting", "starting", "checking")
            or not isinstance(self.prefix, str)
            or (self.phase == "idle" and (self.prefix or any(flags)))
            or (self.phase != "idle" and not Path(self.prefix).is_absolute())
        ):
            raise ActivationError("Service activation intent is invalid", code="invalid_intent")

    def as_dict(self):
        # Keep idle and ordinary activation records readable by older operators.
        payload = asdict(self)
        if self.rollback_from is None:
            del payload["rollback_from"]
        return payload


def _decode_intent(payload):
    if set(payload) == set(ServiceIntent.__dataclass_fields__):
        payload = payload | {"rollback_from": decode_selection(payload["rollback_from"])}
    elif set(payload) != set(ServiceIntent().as_dict()):
        raise ActivationError("Service activation intent is invalid", code="invalid_intent")
    return ServiceIntent(**payload)


def intent_store(state):
    return PrivateJsonStore(
        Path(state) / "release-service-intent.json",
        snapshot_type=ServiceIntent,
        decode=_decode_intent,
        default=ServiceIntent,
        max_bytes=16384,
        label="Service activation intent",
        noun="service activation intent",
        error_type=ActivationError,
        conflict_type=ActivationError,
    )


def supports_web(verified):
    """A capability from verified immutable file records, never target imports."""
    payload = getattr(verified, "payload", {})
    files = {row.get("path") for row in payload.get("files", ()) if isinstance(row, dict)}
    return {
        "python/site-packages/halo_server/web/__init__.py",
        "python/site-packages/halo_server/web/server.py",
    } <= files


def web_release_healthy(status, reference):
    if not isinstance(status, dict) or not isinstance(reference, ReleaseReference):
        return False
    identity, web = status.get("release"), status.get("web")
    try:
        boot = status["boot_id"]
        valid_boot = isinstance(boot, str) and str(UUID(boot)) == boot
    except (KeyError, ValueError, AttributeError):
        valid_boot = False
    return (
        valid_boot
        and status.get("service") == "running"
        and isinstance(identity, dict)
        and identity.get("release_id") == reference.release_id
        and identity.get("manifest_sha256") == reference.manifest_sha256
        and isinstance(web, dict)
        and web.get("ready") is True
        and status.get("accepting_operations") is True
    )


def _console_problem(paths):
    """Diagnose a startup failure without exposing settings or listening on any port."""
    from halo_server.web.settings import SettingsStore, certificate_check

    check = certificate_check(paths)
    if check is None:
        return None
    if check["code"] == "expired":
        return "certificate_expired"
    if check["status"] == "fail":
        return "certificate_unavailable"
    # A stale LAN address is independent of the release. Probe the configured
    # literal on a temporary port to avoid conflicting with a live companion.
    host = SettingsStore(paths).load().host
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    with socket.socket(family, socket.SOCK_STREAM) as probe:
        try:
            probe.bind((host, 0))
        except OSError as error:
            if error.errno == errno.EADDRNOTAVAIL:
                return "address_unavailable"
    return None


class ManagedServicesController:
    """Restore active separately from enabled, including an unsupported web rollback."""

    def __init__(
        self,
        client,
        web_client,
        prefix,
        paths,
        *,
        config_directory=None,
        command=unit_command,
        install_web=False,
    ):
        self.client, self.web_client = client, web_client
        self.prefix, self.paths, self.command = Path(prefix), paths, command
        self.config_directory = Path(
            config_directory or os.environ.get("XDG_CONFIG_HOME", str(Path.home() / ".config"))
        )
        if not self.prefix.is_absolute() or not self.config_directory.is_absolute():
            raise ActivationError("Managed paths must be absolute", code="bad_parameters")
        self.install_web = install_web
        self.startup = startup_store(paths.state_directory)
        self.intent = intent_store(paths.state_directory)
        self._intent = None
        self._intent_saved = False
        self.original = self.desired = None
        self.target_web = False
        self.stop_attempted = False
        self._failed_at_stop = set()
        self.web_warning: str | None = None

    async def _inspect(self, unit, *, recovering=False):
        return await inspect_unit(
            unit,
            self.prefix,
            self.paths,
            self.config_directory,
            command=self.command,
            recovering=recovering,
        )

    async def _units_before_stop(self, pending):
        return {
            unit: await self._inspect(unit, recovering=pending.phase != "idle")
            for unit in (UNIT_NAME, WEB_UNIT_NAME)
        }

    async def _load_intent(self):
        saved = await owned_thread(self.intent.load)
        if saved.phase != "idle" and saved.prefix != str(self.prefix):
            raise ActivationError("Another prefix has unfinished work", code="activation_pending")
        return saved

    async def resolve_rollback(
        self, selected: ReleaseSelection, *, resume: bool
    ) -> ReleaseSelection:
        pending = await self._load_intent()
        if pending.phase == "idle":
            if resume:
                raise ActivationError("No rollback is pending", code="no_rollback_pending")
            return selected
        original = pending.rollback_from
        if original is None:
            # A legacy intent has no trustworthy target. An explicit activation
            # can still recover its saved unit states without guessing a release.
            raise ActivationError(
                "Unfinished work requires a release ID and manifest digest",
                code="explicit_activation_required",
            )
        # Accept only the pre-switch state or its exact single committed swap.
        if selected != original and not (
            selected.revision == original.revision + 1
            and selected.active == original.previous
            and selected.previous == original.active
        ):
            raise ActivationConflict("Rollback selection changed", code="conflict")
        return original

    @property
    def activation_pending(self):
        return self._intent is not None

    async def _phase(self, phase):
        if self._intent is None:
            return
        try:
            self._intent = await owned_thread(self.intent.save, replace(self._intent, phase=phase))
            self._intent_saved = True
        except ActivationError as error:
            # The original unit masks must be durable before the first stop.
            # Subsequent progress notes must not prevent a verified restart.
            if self._intent_saved and storage_full(error):
                if error.possibly_saved:
                    saved = await owned_thread(self.intent.load)
                    if saved == replace(
                        self._intent, phase=phase, revision=self._intent.revision + 1
                    ):
                        self._intent = saved
                        return
                else:
                    return
            raise ActivationError(
                str(error), code="activation_pending", possibly_saved=error.possibly_saved
            ) from error

    async def _finish(self):
        if self._intent is not None and self._intent.phase != "idle":
            try:
                await owned_thread(self.intent.save, ServiceIntent(revision=self._intent.revision))
            except ActivationError as error:
                raise ActivationError(
                    "Service activation completion is unconfirmed",
                    code="intent_completion_failed",
                    possibly_saved=error.possibly_saved,
                ) from error
        self._intent = None
        self._intent_saved = False
        # Keep the last desired mask available for subsequent health probes.
        # A new configure() must take a fresh snapshot of both units.
        self.original = None

    async def configure(self, verified, *, first_install=False, rollback_from=None):
        self.target_web = supports_web(verified)
        if self.original is None and self.install_web and not self.target_web:
            raise ActivationError("Target release has no web companion", code="unsupported")
        version = 2 if rollback_from is not None else 1
        if self.original is not None:
            # Health recovery can reverse a just-completed selection. Pin
            # that swap at the next durable phase before changing code again.
            self._intent = replace(self._intent, version=version, rollback_from=rollback_from)
            return
        await self.capture_intent(first_install=first_install, rollback_from=rollback_from)

    @property
    def daemon_wanted(self):
        """A verified inactive selection is distinct from a running daemon."""
        return self.desired is None or self.desired[UNIT_NAME].active

    @property
    def managed_pids(self):
        """Only the observed active MainPIDs are expected to hold the lifetime lock."""
        return frozenset(state.pid for state in (self.original or {}).values() if state.active)

    async def capture_intent(self, *, first_install=False, rollback_from=None):
        """Snapshot both units before an activation or uninstall can stop either."""
        if self.original is not None:
            return
        pending = await self._load_intent()
        original = await self._units_before_stop(pending)
        desired = dict(original)
        saved = await owned_thread(self.startup.load)
        if saved.suppressed:
            desired[WEB_UNIT_NAME] = UnitState(True, saved.active, saved.enabled)
        if pending.phase != "idle":
            desired[UNIT_NAME] = UnitState(True, pending.daemon_active, pending.daemon_enabled)
            desired[WEB_UNIT_NAME] = UnitState(True, pending.web_active, pending.web_enabled)
        # A failed daemon can be disabled but manually started. Enabled daemons
        # also need repair after a failed boot, even if the failure was cleared.
        daemon = desired[UNIT_NAME]
        if first_install or daemon.failed or daemon.enabled:
            desired[UNIT_NAME] = replace(daemon, active=True)
        web = desired[WEB_UNIT_NAME]
        if web.failed:
            desired[WEB_UNIT_NAME] = replace(web, active=True)
        self.original, self.desired = original, desired
        self._intent = ServiceIntent(
            version=2 if rollback_from is not None else 1,
            rollback_from=rollback_from,
            revision=pending.revision,
            phase="stopping",
            prefix=str(self.prefix),
            daemon_active=desired[UNIT_NAME].active,
            daemon_enabled=desired[UNIT_NAME].enabled,
            web_active=desired[WEB_UNIT_NAME].active,
            web_enabled=desired[WEB_UNIT_NAME].enabled,
        )

    async def before_select(self, verified):
        """Suppress unsupported startup before the selector can name old code."""
        self.target_web = supports_web(verified)
        await self._phase("selecting")
        if not self.target_web:
            web = await self._inspect(WEB_UNIT_NAME)
            desired = self.desired[WEB_UNIT_NAME]
            if web.exists:
                await owned_thread(
                    self.startup.update,
                    lambda row: replace(
                        row,
                        suppressed=True,
                        active=desired.active,
                        enabled=desired.enabled,
                    ),
                )
                if web.enabled:
                    await self.command(WEB_UNIT_NAME, "disable")

    async def prepare(self, prefix):
        if Path(prefix) != self.prefix:
            raise ActivationError("Managed prefix changed", code="bad_parameters")
        await owned_thread(
            _prepare_unit, self.config_directory, self.prefix, self.paths.state_directory
        )
        if self.install_web:
            await owned_thread(
                _prepare_unit,
                self.config_directory,
                self.prefix,
                self.paths.state_directory,
                unit=WEB_UNIT_NAME,
            )
        await self.command(UNIT_NAME, "daemon-reload")

    async def stop(self):
        self.stop_attempted = False
        await self.capture_intent()
        current = await self._units_before_stop(await self._load_intent())
        self._failed_at_stop = {unit for unit, state in current.items() if state.failed}
        clients = {UNIT_NAME: self.client, WEB_UNIT_NAME: self.web_client}
        owners = {}
        try:
            # Capture both peers before the first externally visible mutation.
            for unit, client in clients.items():
                owners[unit] = await capture_owner(client)
            await self._phase("stopping")
            if current[WEB_UNIT_NAME].active:
                try:
                    async with asyncio.timeout(25):
                        drained = await self.web_client.request("drain")
                    if not isinstance(drained, dict) or drained.get("drained") is not True:
                        raise ActivationError("Web operations have not drained", code="busy")
                except AdminClientError as error:
                    if error.code != "daemon_unavailable":
                        raise ActivationError(
                            "Web drain is unverified", code="stop_unverified"
                        ) from error
            for unit in (WEB_UNIT_NAME, UNIT_NAME):
                if current[unit].exists:
                    self.stop_attempted = True
                    await self.command(unit, "stop")
                await verify_stopped(clients[unit], owners[unit])
            await self._phase("stopped")
        finally:
            for owner in owners.values():
                if owner is not None:
                    owner.close()

    async def disable(self):
        for unit in (WEB_UNIT_NAME, UNIT_NAME):
            current = await self._inspect(unit)
            if current.exists and current.enabled:
                await self.command(unit, "disable")
        await owned_thread(
            self.startup.update,
            lambda row: replace(row, suppressed=False, active=False, enabled=False),
        )

    async def finish_uninstall(self):
        # Keep the original startup masks until selection removal is confirmed.
        await self._finish()

    async def _poll(self, client, reference, predicate):
        deadline = asyncio.get_running_loop().time() + HEALTH_SECONDS
        while asyncio.get_running_loop().time() < deadline:
            try:
                async with asyncio.timeout(min(2, deadline - asyncio.get_running_loop().time())):
                    observed = await client.status()
                if predicate(observed, reference):
                    return True
            except (AdminClientError, AdminProtocolError, OSError, TimeoutError, ValueError):
                pass
            await asyncio.sleep(min(0.25, max(0, deadline - asyncio.get_running_loop().time())))
        return False

    async def _start_unit(self, unit):
        state = await self._inspect(unit)
        target = self.desired[unit]
        if not state.exists and (target.active or target.enabled):
            raise ActivationError("Managed unit must be restored explicitly", code="unit_missing")
        if state.exists and state.enabled != target.enabled:
            await self.command(unit, "enable" if target.enabled else "disable")
        if target.active:
            original = self.original[unit]
            if unit in self._failed_at_stop or original.exists and not original.active:
                # A crash loop may have exhausted systemd's start limit. Even a
                # previously failed unit can look inactive on a repair retry.
                await self.command(unit, "reset-failed")
            await self.command(unit, "start")

    async def _warn_console(self, fallback):
        # A failed diagnostic must never decide daemon recovery. Return only
        # bounded reason codes, never exception strings, addresses or paths.
        self.web_warning = fallback
        if self.target_web and self.desired[WEB_UNIT_NAME].active:
            with contextlib.suppress(Exception):
                self.web_warning = await owned_thread(_console_problem, self.paths) or fallback

    async def start(self, reference):
        if not isinstance(reference, ReleaseReference) or self.original is None:
            raise ActivationError("Managed start has no recorded intent", code="bad_parameters")
        self.web_warning = None
        await self._phase("starting")
        await self._start_unit(UNIT_NAME)
        if self.daemon_wanted and not await self._poll(
            self.client, reference, local_release_healthy
        ):
            raise ActivationError("Daemon local health failed", code="local_health_failed")
        if self.target_web:
            try:
                await self._start_unit(WEB_UNIT_NAME)
            except Exception:
                await self._warn_console("web_start_failed")

    async def _unit_healthy(self, unit, reference):
        current = await self._inspect(unit)
        target = self.desired[unit]
        supported = unit == UNIT_NAME or self.target_web
        if (current.active, current.enabled) != (
            supported and target.active,
            supported and target.enabled,
        ):
            return False
        client = self.client if unit == UNIT_NAME else self.web_client
        if current.active:
            predicate = local_release_healthy if unit == UNIT_NAME else web_release_healthy
            if not await self._poll(client, reference, predicate):
                return False
        else:
            try:
                await verify_stopped(client, None)
            except ActivationError:
                return False
        # A health reply from an invocation which exited during the poll is stale.
        return await self._inspect(unit) == current

    async def healthy(self, reference):
        if self.desired is None:
            return False
        await self._phase("checking")
        if self.web_warning is None:
            try:
                if not await self._unit_healthy(WEB_UNIT_NAME, reference):
                    await self._warn_console("web_health_failed")
                elif self.target_web:
                    saved = await owned_thread(self.startup.load)
                    if saved.suppressed:
                        await owned_thread(
                            self.startup.update, lambda row: replace(row, suppressed=False)
                        )
            except Exception:
                await self._warn_console("web_health_failed")
        # Recheck daemon ownership and readiness after even a long console poll.
        if not await self._unit_healthy(UNIT_NAME, reference):
            return False
        await self._finish()
        return True

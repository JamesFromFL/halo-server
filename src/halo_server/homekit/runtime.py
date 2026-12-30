"""Owned lifecycle and bounded control dispatch for one packaged HAP child."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import socket
import uuid
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from halo_server.adapter_recovery import restart_delay, retry_retirement
from halo_server.homekit.controller import CONTROL_SECONDS, MAX_CONTROLS
from halo_server.homekit.ipc import (
    KINDS,
    REPLY_KINDS,
    HomeKitProtocolError,
    read_frame,
    validate_direction,
    validate_reply,
    write_frame,
)
from halo_server.homekit.models import HomeKitOperationError
from halo_server.homekit.storage_owner import PairingDirectoryOwner
from halo_server.media.manager import settle_owned
from halo_server.release_guard import inherited_guard_environment, inherited_guard_fds

LOGGER = logging.getLogger(__name__)
# Never forward arbitrary HAP stderr (which may contain pairing or peer data).
# The packaged entrypoint emits these exact, fixed fatal diagnostics.
_ADAPTER_FATAL_CODES = frozenset(
    {
        "handshake-timeout",
        "parent-retired",
        "parent-idle",
        "bulk-failed",
        "session-failed",
        "accessory-reconciliation-failed",
        "control-failed",
        "bulk-io",
        "bulk-retired",
        "bootstrap-failed",
        "storage_recovery_required",
        "hello-required",
        "stale-boot",
        "duplicate-hello",
        "session-not-ready",
    }
)
_ADAPTER_FATAL_LINES = {
    f"Halo HAP adapter: {code}".encode("ascii"): code for code in _ADAPTER_FATAL_CODES
}
_MAX_STDERR_LINE_BYTES = 256
_PROTOCOL_REASONS = {
    "too many HomeKit adapter requests": "child_capacity",
    "duplicate HomeKit adapter request": "duplicate_request",
    "HomeKit adapter is stopping": "adapter_stopping",
    "retired adapter boot identity": "retired_boot",
    "HomeKit adapter handshake is incomplete": "handshake_incomplete",
    "unowned bulk transfer metadata": "unowned_transfer",
    "invalid control reply correlation": "reply_correlation",
    "invalid audio settings revision correlation": "audio_revision_correlation",
    "invalid recording sequence correlation": "recording_sequence_correlation",
    "invalid control reply ownership": "reply_ownership",
    "invalid inventory reply revision": "inventory_revision",
    "invalid control payload": "control_payload",
    "invalid control envelope": "control_envelope",
    "invalid control direction": "control_direction",
    "invalid control correlation identity": "control_identity",
    "invalid control frame length": "control_frame_length",
    "invalid control JSON": "control_json",
}
MAX_PENDING_REQUESTS = 32
MAX_CHILD_REQUESTS = 16
# The adapter can have eight stops in flight plus snapshot cancellation and
# late HDS receipts. These cannot wait behind the pulls they are retiring.
MAX_CHILD_CLEANUP = 16
MAX_RETIRING_REQUESTS = 16


def _siren_stop(message):
    data = message["payload"]
    return (
        message["kind"] == "control_request"
        and data["control"] == "siren"
        and data["enabled"] is False
    )


def _retirement(message):
    kind = message["kind"]
    return kind in {
        "video_stop",
        "lease_stop",
        "snapshot_cancel",
        "recording_stop",
        "recording_transport",
        "transfer_cancel",
    } or (kind == "talkback_request" and message["payload"]["action"] == "stop")


# These notices are replaceable observations, not requests that acquire media.
# One consumer owns at most one in-flight callback plus the latest of each kind.
_PASSIVE_NOTICE_KINDS = frozenset({"status", "error", "accessory_status"})
if TYPE_CHECKING:
    from halo_server.homekit.bulk import BulkChannel

MAX_REQUEST_HISTORY = 256
MAX_RECENT_REQUESTS = 256
HEARTBEAT_SECONDS = 5.0
REQUEST_SECONDS = 5.0
# Live acquisition is bounded at 20 s. Leave room for cancellation to
# fence and join a seven-second cleanup, then reply before Node's 30 s.
VIDEO_OPERATION_SECONDS = 21.0
VIDEO_REQUEST_SECONDS = 29.0
_VIDEO_REQUESTS = {"video_prepare", "video_start", "video_reconfigure", "video_stop"}
# The accepted reply can still be waiting on the writer. Cover the adapter's
# full 30-second request deadline and one state read, with a bounded history.
STOP_CONFIRMATION_SECONDS = 30.0 + REQUEST_SECONDS
SNAPSHOT_REQUEST_SECONDS = 16.0
RECORDING_OPEN_SECONDS = 28.0
RECORDING_PULL_SECONDS = 16.0
RECORDING_STOP_SECONDS = 20.0
STOP_SECONDS = 5.0


class HomeKitRuntimeError(RuntimeError):
    """The adapter is unavailable; Ring and local administration remain independent."""


class HomeKitTransportError(HomeKitRuntimeError):
    """The control channel for this adapter boot has closed."""


class _AdapterArtifactsUnavailable(HomeKitRuntimeError):
    """An absent packaged executable cannot be repaired by a crash retry."""


@dataclass(frozen=True)
class _PendingRequest:
    envelope: dict[str, Any]
    expected: str
    future: asyncio.Future


@dataclass
class _ChildRequest:
    lane: str
    kind: str
    job: str | None
    scope: dict | None


class HomeKitRuntime:
    """Supervise a bundled child without downloads or public listening sockets.

    Control readiness is independent of accessory publication and media support.
    Every request and binary stream belongs to exactly one process boot. Pending
    handlers remain owned until their cancellation and compensating work finish.
    """

    def __init__(
        self,
        node: Path,
        entry: Path,
        *,
        build_id: str,
        on_retired: Callable[[str], Awaitable[None]],
        on_ready: Callable[[str], Awaitable[None]] | None = None,
        on_request: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]] | None = None,
        on_notice: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
        on_replied: Callable[[dict[str, Any], dict[str, Any]], Awaitable[None]] | None = None,
        max_restarts: int = 3,
        pairing_directory: Path | None = None,
    ) -> None:
        if not node.is_absolute() or not entry.is_absolute():
            raise ValueError("adapter executable and entry paths must be absolute")
        if not build_id or len(build_id) > 128:
            raise ValueError("adapter build identity is invalid")
        if type(max_restarts) is not int or not 0 <= max_restarts <= 10:
            raise ValueError("adapter restart budget is invalid")
        if pairing_directory is not None and not pairing_directory.is_absolute():
            raise ValueError("pairing directory must be absolute")
        self._pairing_directory = pairing_directory
        self._pairing_owner: PairingDirectoryOwner | None = None
        self._command = (str(node), str(entry))
        self._build_id = build_id
        self._on_retired = on_retired
        self._on_ready = on_ready
        self._on_request = on_request
        self._on_notice = on_notice
        self._on_replied = on_replied
        self._max_restarts = max_restarts
        self._stopping = asyncio.Event()
        self._supervisor: asyncio.Task | None = None
        self._first_ready: asyncio.Future | None = None
        self._process: asyncio.subprocess.Process | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._bulk: BulkChannel | None = None
        self._reader_task: asyncio.Task | None = None
        self._stderr_task: asyncio.Task | None = None
        self._heartbeat_task: asyncio.Task | None = None
        self._child_tasks: dict[asyncio.Task, _ChildRequest] = {}
        self._notice_task: asyncio.Task | None = None
        self._notice_kind = "unknown"
        self._notice_queue: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._cancelling_tasks: set[asyncio.Task] = set()
        self._failure_tasks: set[asyncio.Task] = set()
        self._pending: dict[str, _PendingRequest] = {}
        self._retired_requests: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._child_history: OrderedDict[str, None] = OrderedDict()
        self._stop_confirmations: OrderedDict[str, tuple[dict, float]] = OrderedDict()
        self._active_child_ids: set[str] = set()
        self._write_lock = asyncio.Lock()
        self._stop_lock = asyncio.Lock()
        self._boot_id: str | None = None
        self._handshake_complete = False
        self.state = "stopped"
        self.reason: str | None = None
        self.restart_count = 0

    @property
    def pid(self) -> int | None:
        return self._process.pid if self._process is not None else None

    @property
    def boot_id(self) -> str | None:
        return self._boot_id

    @property
    def retirement_pending(self) -> bool:
        return self._boot_id is not None or self._pairing_owner is not None

    @property
    def bulk_channel(self) -> BulkChannel | None:
        """The private binary transport for the current boot, never a raw socket."""
        return self._bulk

    async def start(self) -> None:
        if self._supervisor is None:
            if self.retirement_pending:
                raise HomeKitRuntimeError("Previous HomeKit adapter retirement is incomplete")
            self._stopping.clear()
            self.restart_count = 0
            self._first_ready = self._ready_waiter()
            self._supervisor = asyncio.create_task(self._run(), name="homekit-adapter")
        assert self._first_ready is not None
        try:
            while True:
                await asyncio.shield(self._first_ready)
                if self.state == "ready":
                    return
                # A child can exit immediately after its first configuration
                # ACK, before the waiting coordinator gets its turn. Wait for
                # the same supervisor's next boot without renewing its budget.
                if (
                    self.state not in {"starting", "degraded"}
                    or self._stopping.is_set()
                    or self._supervisor is None
                    or self._supervisor.done()
                ):
                    raise HomeKitRuntimeError("HomeKit adapter is not ready")
                if self._first_ready.done():
                    self._first_ready = self._ready_waiter()
        except asyncio.CancelledError:
            await self.stop()
            raise

    @staticmethod
    def _ready_waiter() -> asyncio.Future:
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(_retrieve_future_error)
        return future

    async def stop(self) -> None:
        task = asyncio.create_task(self._stop_serially(), name="homekit-stop")
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await settle_owned(task)
            raise

    async def _stop_serially(self) -> None:
        async with self._stop_lock:
            await self._stop_owned()

    async def _stop_owned(self) -> None:
        self._stopping.set()
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._heartbeat_task
            self._heartbeat_task = None
        if self._writer is not None and self.state == "ready":
            try:
                await self.request("shutdown", {}, expected="shutdown_ack")
            except Exception:
                pass
            else:
                process = self._process
                if process is not None and process.returncode is None:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(process.wait(), 1.0)
        await self._terminate()
        if self._supervisor is not None:
            await settle_owned(self._supervisor)
            self._supervisor = None
        if self.retirement_pending:
            await self._cleanup()
        self.state = "stopped"

    async def send(
        self,
        kind: str,
        payload: dict[str, Any],
        request_id: str | None = None,
        *,
        admission: Callable[[], bool] | None = None,
    ) -> None:
        """Send metadata only; bulk transfers own their separate correlation."""
        boot_id = self._boot_id
        if boot_id is None:
            raise HomeKitTransportError("HomeKit adapter is unavailable")
        await self._send_envelope(
            {
                "v": 1,
                "kind": kind,
                "boot_id": boot_id,
                "request_id": str(uuid.uuid4()) if request_id is None else request_id,
                "payload": payload,
            },
            admission=admission,
        )

    async def _send_envelope(
        self,
        envelope: dict[str, Any],
        *,
        admission: Callable[[], bool] | None = None,
        retirement_reply: bool = False,
        retirement_bulk: bool = False,
    ) -> None:
        validate_direction(envelope, "python")
        async with self._write_lock:
            writer = self._writer
            if writer is None or envelope["boot_id"] != self._boot_id:
                raise HomeKitTransportError("HomeKit adapter is unavailable")
            # A stopped reader must never acquire new ownership through a late
            # handler's successful response. Shutdown itself remains writable.
            cleanup_reply = (
                retirement_reply
                and envelope["kind"]
                in {
                    "video_stop_result",
                    "lease_stop_result",
                    "recording_stop_result",
                    "talkback_result",
                }
                and envelope["request_id"] in self._active_child_ids
            )
            cleanup_bulk = retirement_bulk and envelope["kind"] in {
                "transfer_cancel",
                "transfer_fence",
                "transfer_fence_ack",
                "transfer_result",
            }
            if (
                self._stopping.is_set()
                and envelope["kind"] != "shutdown"
                and not cleanup_reply
                and not cleanup_bulk
            ):
                raise HomeKitRuntimeError("HomeKit adapter is stopping")
            if admission is not None and not admission():
                raise HomeKitRuntimeError("HomeKit notification authority was retired")
            async with asyncio.timeout(REQUEST_SECONDS):
                await write_frame(writer, envelope)

    async def _send_bulk_control(self, kind, payload, request_id=None):
        # Only the owned BulkChannel calls this transport callback, after its
        # exact scope/identity/frontier checks. Shutdown must still drain old
        # transfers; OPEN, credits and fresh media admission remain fenced.
        await self._send_envelope(
            {
                "v": 1,
                "kind": kind,
                "boot_id": self._boot_id,
                "request_id": str(uuid.uuid4()) if request_id is None else request_id,
                "payload": payload,
            },
            retirement_bulk=True,
        )

    async def request(self, kind: str, payload: dict, *, expected: str) -> dict[str, Any]:
        boot_id = self._boot_id
        if self._writer is None or boot_id is None:
            raise HomeKitTransportError("HomeKit adapter is unavailable")
        if len(self._pending) >= MAX_PENDING_REQUESTS:
            raise HomeKitRuntimeError("HomeKit adapter is unavailable or busy")
        if REPLY_KINDS.get(kind) != expected:
            raise HomeKitProtocolError("unexpected HomeKit adapter response contract")
        request_id = str(uuid.uuid4())
        envelope = {
            "v": 1,
            "kind": kind,
            "boot_id": boot_id,
            "request_id": request_id,
            "payload": payload,
        }
        validate_direction(envelope, "python")
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(_retrieve_future_error)
        record = _PendingRequest(envelope, expected, future)
        self._pending[request_id] = record
        try:
            async with asyncio.timeout(REQUEST_SECONDS):
                await self._send_envelope(envelope)
                reply = await future
            return reply["payload"]
        finally:
            self._pending.pop(request_id, None)
            if self._boot_id == boot_id:
                self._retired_requests[request_id] = envelope
                while len(self._retired_requests) > MAX_RECENT_REQUESTS:
                    self._retired_requests.popitem(last=False)
            if not future.done():
                future.cancel()

    async def _run(self) -> None:
        consecutive = 0
        clock = asyncio.get_running_loop().time
        try:
            while not self._stopping.is_set():
                self.state, self.reason = "starting", None
                retirement_failed = False
                try:
                    await self._launch()
                    if self._stopping.is_set():
                        break
                    self.state = "ready"
                    ready_since = clock()
                    if self._first_ready is not None and not self._first_ready.done():
                        self._first_ready.set_result(None)
                    assert self._process is not None
                    exit_code = await self._process.wait()
                    # Five healthy minutes replenish the crash budget. Startup
                    # and retirement time never count as service.
                    if clock() - ready_since >= 300:
                        consecutive = 0
                    if not self._stopping.is_set():
                        LOGGER.error("HomeKit adapter process exited exit_code=%s", exit_code)
                    self.reason = "adapter_exited"
                    self.state = "degraded"
                except _AdapterArtifactsUnavailable:
                    self.state, self.reason = "failed", "adapter_artifacts_unavailable"
                    break
                except Exception as error:
                    if (
                        isinstance(error, HomeKitOperationError)
                        and error.code == "configuration_rejected"
                    ):
                        self.state, self.reason = "failed", "adapter_configuration_rejected"
                        break
                    LOGGER.error(
                        "HomeKit adapter startup failed error_class=%s reason=%s",
                        _error_class(error),
                        _failure_reason(error),
                    )
                    self.reason = "adapter_start_or_transport_failed"
                finally:
                    try:
                        await self._cleanup()
                    except Exception as error:
                        LOGGER.error(
                            "HomeKit adapter retirement failed error_class=%s reason=%s",
                            _error_class(error),
                            _failure_reason(error),
                        )
                        self.state, self.reason = "failed", "adapter_retirement_failed"
                        retirement_failed = True
                if retirement_failed and (
                    not self._max_restarts
                    or not await retry_retirement(self._cleanup, self._stopping)
                ):
                    break
                if self._stopping.is_set():
                    break
                self.state = "degraded"
                if not self._max_restarts:
                    self.state = "failed"
                    break
                delay = restart_delay(consecutive, self._max_restarts)
                consecutive += 1
                self.restart_count += 1
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stopping.wait(), delay)
        finally:
            if self._first_ready is not None and not self._first_ready.done():
                self._first_ready.set_exception(
                    HomeKitRuntimeError("HomeKit adapter did not start")
                )

    async def _launch(self) -> None:
        from halo_server.homekit.bulk import BulkChannel

        guard_fds = inherited_guard_fds()
        guard_environment = inherited_guard_environment()
        if not Path(self._command[0]).is_file() or not Path(self._command[1]).is_file():
            raise _AdapterArtifactsUnavailable("Bundled HomeKit adapter artifacts are unavailable")
        if self._pairing_directory is not None:
            if self._pairing_owner is not None:
                raise HomeKitRuntimeError("Previous pairing store ownership is incomplete")
            self._pairing_owner = PairingDirectoryOwner.acquire(self._pairing_directory)
        parent, child = socket.socketpair()
        try:
            bulk_parent, bulk_child = socket.socketpair()
        except BaseException:
            parent.close()
            child.close()
            raise
        self._boot_id = str(uuid.uuid4())
        self._handshake_complete = False
        self._retired_requests.clear()
        self._child_history.clear()
        self._stop_confirmations.clear()
        # Do not forward Ring credentials, user import paths, Node options or
        # runtime injection from the daemon's environment into the child.
        env = {name: os.environ[name] for name in ("LANG", "LC_ALL", "TZ") if name in os.environ}
        env.update(guard_environment)
        env.update(
            {
                "HALO_CONTROL_FD": str(child.fileno()),
                "HALO_BULK_FD": str(bulk_child.fileno()),
                "HALO_PARENT_PID": str(os.getpid()),
            }
        )
        inherited = (child.fileno(), bulk_child.fileno(), *guard_fds)
        if self._pairing_owner is not None:
            env["HALO_PAIRING_FD"] = str(self._pairing_owner.directory_fd)
            env["HALO_PAIRING_LOCK_FD"] = str(self._pairing_owner.lock_fd)
            inherited += (self._pairing_owner.directory_fd, self._pairing_owner.lock_fd)
        spawn = asyncio.create_task(
            asyncio.create_subprocess_exec(
                *self._command,
                pass_fds=inherited,
                umask=0o077,
                env=env,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
                limit=4096,
            )
        )
        try:
            try:
                self._process = await asyncio.shield(spawn)
            except asyncio.CancelledError:
                self._process = await settle_owned(spawn)
                self._start_stderr_reader()
                raise
            self._start_stderr_reader()
            if self._stopping.is_set():
                raise HomeKitRuntimeError("HomeKit adapter startup was retired")
            reader, self._writer = await asyncio.open_connection(sock=parent, limit=65540)
            parent = None
            bulk_reader, bulk_writer = await asyncio.open_connection(
                sock=bulk_parent, limit=128 * 1024
            )
            bulk_parent = None
            self._bulk = BulkChannel(
                bulk_reader,
                bulk_writer,
                boot_id=self._boot_id,
                role="python",
                send_control=self._send_bulk_control,
                on_failure=self._bulk_failed,
            )
            self._bulk.start()
        finally:
            child.close()
            bulk_child.close()
            if parent is not None:
                parent.close()
            if bulk_parent is not None:
                bulk_parent.close()
        self._reader_task = asyncio.create_task(self._read(reader), name="homekit-control")
        reply = await self.request(
            "hello",
            {"role": "python", "build_id": self._build_id, "protocol": 1},
            expected="hello_ack",
        )
        if reply["build_id"] != self._build_id or reply["pid"] != self._process.pid:
            raise HomeKitProtocolError("HomeKit adapter build or process identity mismatch")
        self._handshake_complete = True
        if self._on_ready is not None:
            async with asyncio.timeout(REQUEST_SECONDS):
                await self._on_ready(self._boot_id)
        self._heartbeat_task = asyncio.create_task(self._heartbeat(), name="homekit-heartbeat")

    def _start_stderr_reader(self) -> None:
        assert self._process is not None and self._process.stderr is not None
        self._stderr_task = asyncio.create_task(
            self._read_stderr(self._process.stderr), name="homekit-stderr"
        )

    async def _read_stderr(self, reader: asyncio.StreamReader) -> None:
        line = bytearray()
        dropping = False
        reported: set[str] = set()
        try:
            while chunk := await reader.read(1024):
                for byte in chunk:
                    if byte == 10:
                        if not dropping:
                            code = _ADAPTER_FATAL_LINES.get(bytes(line))
                            if code is not None and code not in reported:
                                reported.add(code)
                                LOGGER.error("HomeKit adapter fatal code=%s", code)
                        line.clear()
                        dropping = False
                    elif not dropping:
                        if len(line) >= _MAX_STDERR_LINE_BYTES:
                            line.clear()
                            dropping = True
                        else:
                            line.append(byte)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            LOGGER.warning(
                "HomeKit adapter diagnostic channel closed error_class=%s", _error_class(error)
            )

    async def _read(self, reader: asyncio.StreamReader) -> None:
        kind = "frame"
        try:
            while True:
                kind = "frame"
                # Heartbeat bounds total idle time; a partial frame has its own
                # complete-read deadline inside read_frame.
                first = await reader.readexactly(1)
                message = await read_frame(reader, first_byte=first)
                validate_direction(message, "hap")
                kind = message["kind"]
                if message["boot_id"] != self._boot_id:
                    raise HomeKitProtocolError("retired adapter boot identity")
                request_id = message["request_id"]
                record = self._pending.get(request_id)
                if record is not None:
                    validate_reply(record.envelope, message)
                    if not record.future.done():
                        record.future.set_result(message)
                    continue
                retired = self._retired_requests.get(request_id)
                if retired is not None:
                    # A timed-out/cancelled request can receive one late reply;
                    # it may not resurrect ownership or alter another scope.
                    validate_reply(retired, message)
                    continue
                if not self._handshake_complete:
                    raise HomeKitProtocolError("HomeKit adapter handshake is incomplete")
                if message["kind"].startswith("transfer_"):
                    if message["kind"] == "transfer_open":
                        self._start_child_task(message, self._dispatch_transfer_open(message))
                        await asyncio.sleep(0)
                    elif self._bulk is None or not await self._bulk.handle_control(message):
                        raise HomeKitProtocolError("unowned bulk transfer metadata")
                    continue
                if message["kind"] in REPLY_KINDS.values():
                    # A result outside both bounded ownership maps cannot grant
                    # any authority. It may be a very late timed-out reply.
                    continue
                if message["kind"] in _PASSIVE_NOTICE_KINDS:
                    self._start_notice(message)
                else:
                    self._start_child_task(message, self._dispatch(message))
                # StreamReader can return every buffered frame synchronously.
                # Give admitted handlers and their retirement callbacks a turn
                # before interpreting a buffered burst as concurrent overload.
                await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if not self._stopping.is_set():
                LOGGER.error(
                    "HomeKit control reader stopped kind=%s error_class=%s reason=%s "
                    "child_requests=%s child_limit=%s",
                    kind,
                    _error_class(error),
                    _failure_reason(error),
                    len(self._child_tasks),
                    MAX_CHILD_REQUESTS,
                )
            self._fail_pending("HomeKit control channel closed")
            if not self._stopping.is_set():
                await self._terminate()

    def _remember_child_request(self, request_id: str) -> None:
        if request_id in self._child_history or request_id in self._active_child_ids:
            raise HomeKitProtocolError("duplicate HomeKit adapter request")
        self._child_history[request_id] = None
        while len(self._child_history) > MAX_REQUEST_HISTORY:
            self._child_history.popitem(last=False)
        self._active_child_ids.add(request_id)

    def _start_notice(self, message: dict[str, Any]) -> None:
        if self._stopping.is_set():
            raise HomeKitProtocolError("HomeKit adapter is stopping")
        self._remember_child_request(message["request_id"])
        kind = message["kind"]
        previous = self._notice_queue.pop(kind, None)
        if previous is not None:
            self._active_child_ids.discard(previous["request_id"])
        self._notice_queue[kind] = message
        if self._notice_task is None:
            self._run_notice_consumer()

    def _run_notice_consumer(self) -> None:
        self._notice_task = asyncio.create_task(self._drain_notices(), name="homekit-notices")
        self._notice_task.add_done_callback(self._notice_done)

    async def _drain_notices(self) -> None:
        while self._notice_queue:
            kind, message = self._notice_queue.popitem(last=False)
            self._notice_kind = kind
            try:
                await self._dispatch(message)
            finally:
                self._active_child_ids.discard(message["request_id"])

    def _notice_done(self, task: asyncio.Task) -> None:
        self._notice_task = None
        self._child_done(task, "", self._notice_kind)
        if (
            not task.cancelled()
            and task.exception() is None
            and self._handshake_complete
            and not self._stopping.is_set()
            and self._notice_queue
        ):
            self._run_notice_consumer()

    def _admit_child(self, message):
        data = message["payload"]
        lane, limit = "active", MAX_CHILD_REQUESTS
        if _retirement(message):
            lane, limit = "cleanup", MAX_CHILD_CLEANUP
        elif _siren_stop(message):
            lane, limit = "siren_stop", MAX_CONTROLS
        elif message["kind"] == "control_state_request":
            # Only the matching follow-up read can spend a Stop reservation.
            # The bridge still checks current authority and observed state.
            proof = self._stop_confirmations.get(data["operation_id"])
            if proof and proof[0] == data["scope"] and asyncio.get_running_loop().time() < proof[1]:
                lane, limit = "siren_confirmation", MAX_CONTROLS
        active = [item for task, item in self._child_tasks.items() if not task.done()]
        if message["kind"] in {"inventory_request", "event_sync"}:
            # Reserve one of each even when ordinary media and control reads
            # are full. Extra parallel polls still spend ordinary capacity
            # and cannot exceed the original per-kind request ceiling.
            kind = message["kind"]
            if sum(item.kind == kind for item in active) >= MAX_CHILD_REQUESTS:
                raise HomeKitProtocolError("too many HomeKit adapter requests")
            if not any(item.lane == kind for item in active):
                lane, limit = kind, 1
        if sum(item.lane == lane for item in active) >= limit:
            raise HomeKitProtocolError("too many HomeKit adapter requests")
        if lane == "siren_confirmation":
            del self._stop_confirmations[data["operation_id"]]
        child = _ChildRequest(lane, message["kind"], data.get("job_id"), data.get("scope"))
        targets = {
            "recording_stop": {"recording_open", "recording_next"},
            "snapshot_cancel": {"snapshot_request"},
        }.get(child.kind)
        if targets:
            # Match the full owner before releasing its ordinary request
            # capacity. Cancellation still belongs to the broker. The old
            # handler and its request ID remain owned until it actually exits.
            retiring = sum(item.lane == "retiring" for item in active)
            for item in active:
                if (
                    retiring < MAX_RETIRING_REQUESTS
                    and item.lane == "active"
                    and item.kind in targets
                    and (item.job, item.scope) == (child.job, child.scope)
                ):
                    item.lane = "retiring"
                    retiring += 1
        return child

    def _start_child_task(self, message: dict[str, Any], operation: Awaitable[None]) -> None:
        request_id = message["request_id"]
        try:
            if self._stopping.is_set() and not _retirement(message):
                raise HomeKitProtocolError("HomeKit adapter is stopping")
            if request_id in self._child_history or request_id in self._active_child_ids:
                raise HomeKitProtocolError("duplicate HomeKit adapter request")
            child = self._admit_child(message)
            # Recent wire IDs catch duplicate delivery without eventually
            # exhausting a daemon through ordinary polling, renewals or audio.
            # Resource/actuator operation IDs retain their separate broker-owned
            # lifetime barriers; this cache never grants operation authority.
            self._remember_child_request(request_id)
            task = asyncio.create_task(operation, name="homekit-request")
        except BaseException:
            # The caller constructed this coroutine before admission. Do not
            # leak an unawaited object if a duplicate or capacity check fails.
            if hasattr(operation, "close"):
                operation.close()
            raise
        self._child_tasks[task] = child
        task.add_done_callback(
            lambda completed: self._child_done(completed, request_id, message["kind"])
        )

    async def _dispatch_transfer_open(self, message: dict[str, Any]) -> None:
        async with asyncio.timeout(REQUEST_SECONDS):
            if self._on_notice is not None:
                await self._on_notice(message)
            if self._bulk is None or not await self._bulk.handle_control(message):
                raise HomeKitProtocolError("unowned bulk transfer metadata")

    async def _dispatch(self, message: dict[str, Any]) -> None:
        deadline = {
            "control_request": CONTROL_SECONDS + REQUEST_SECONDS,
            "snapshot_request": SNAPSHOT_REQUEST_SECONDS,
            "recording_open": RECORDING_OPEN_SECONDS,
            "recording_next": RECORDING_PULL_SECONDS,
            "recording_stop": RECORDING_STOP_SECONDS,
        }.get(
            message["kind"],
            VIDEO_REQUEST_SECONDS if message["kind"] in _VIDEO_REQUESTS else REQUEST_SECONDS,
        )
        async with asyncio.timeout(deadline):
            if self._stopping.is_set() and not _retirement(message):
                raise HomeKitProtocolError("HomeKit adapter is stopping")
            if message["kind"] not in REPLY_KINDS:
                if self._on_notice is None:
                    if message["kind"] in {"status", "error", "accessory_status"}:
                        return
                    raise HomeKitProtocolError("unsupported HomeKit adapter notice")
                await self._on_notice(message)
                return
            if self._on_request is None:
                raise HomeKitProtocolError("unsupported HomeKit adapter request")
            if message["kind"] == "control_request":
                # The command clock starts before admission. A slow setter can
                # have reached Ring, so never retry or treat its timeout as a
                # dead adapter. Keep reply validation and transport separately
                # bounded, including a failed write to the adapter.
                try:
                    async with asyncio.timeout(CONTROL_SECONDS):
                        result = await self._on_request(message)
                except TimeoutError:
                    data = message["payload"]
                    result = {
                        "scope": data["scope"],
                        "operation_id": data["operation_id"],
                        "status": "unknown",
                        "code": "timeout",
                    }
            elif message["kind"] in _VIDEO_REQUESTS:
                try:
                    async with asyncio.timeout(VIDEO_OPERATION_SECONDS):
                        result = await self._on_request(message)
                except HomeKitProtocolError:
                    raise
                except Exception as exc:
                    # Scope operation failures to this view. Invalid replies,
                    # correlation failures and broken IPC remain fatal.
                    LOGGER.warning(
                        "HomeKit video operation rejected kind=%s error_class=%s",
                        message["kind"],
                        _error_class(exc),
                    )
                    data = message["payload"]
                    result = {
                        "scope": data["scope"],
                        "session_id": data["session_id"],
                        "status": "rejected",
                        "code": "timeout" if isinstance(exc, TimeoutError) else "source-failed",
                    }
                    if message["kind"] == "video_prepare":
                        result["endpoint"] = None
            else:
                result = await self._on_request(message)
            if not isinstance(result, dict):
                raise HomeKitProtocolError("invalid HomeKit request handler result")
            if set(result) == {"v", "kind", "boot_id", "request_id", "payload"}:
                reply = result
            else:
                reply = {**message, "kind": REPLY_KINDS[message["kind"]], "payload": result}
            if reply["kind"] == "error":
                validate_direction(reply, "python")
                if (
                    reply["boot_id"] != message["boot_id"]
                    or reply["request_id"] != message["request_id"]
                ):
                    raise HomeKitProtocolError("invalid HomeKit error correlation")
            else:
                validate_reply(message, reply)
            if (
                _siren_stop(message)
                and reply["kind"] == "control_result"
                and reply["payload"]["status"] == "accepted"
                and reply["payload"]["code"] == "ok"
            ):
                # Register before sending. The peer can read the result and
                # request confirmation while our writer is still draining.
                data = message["payload"]
                self._stop_confirmations[data["operation_id"]] = (
                    data["scope"],
                    asyncio.get_running_loop().time() + STOP_CONFIRMATION_SECONDS,
                )
                while len(self._stop_confirmations) > MAX_CHILD_REQUESTS:
                    self._stop_confirmations.popitem(last=False)
            await self._send_envelope(
                reply,
                retirement_reply=_retirement(message),
            )
            if self._on_replied is not None:
                await self._on_replied(message, reply)

    def _child_done(self, task: asyncio.Task, request_id: str, kind: str) -> None:
        self._active_child_ids.discard(request_id)
        self._child_tasks.pop(task, None)
        self._cancelling_tasks.discard(task)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            LOGGER.error(
                "HomeKit child request failed kind=%s error_class=%s reason=%s child_requests=%s",
                kind if kind in KINDS else "unknown",
                _error_class(error),
                _failure_reason(error),
                len(self._child_tasks),
            )
            # Do not block control reads behind an operation, including its
            # failure path. The supervisor owns teardown and compensation.
            self._handshake_complete = False
            failure = asyncio.create_task(self._terminate(), name="homekit-request-failed")
            self._failure_tasks.add(failure)
            failure.add_done_callback(self._failure_done)

    def _failure_done(self, task: asyncio.Task) -> None:
        self._failure_tasks.discard(task)
        _retrieve_future_error(task)

    async def _bulk_failed(self, error: Exception) -> None:
        if self._stopping.is_set():
            return  # A retiring peer may close bulk before its control shutdown ACK.
        LOGGER.error(
            "HomeKit binary channel failed error_class=%s reason=%s",
            _error_class(error),
            _failure_reason(error),
        )
        self._fail_pending("HomeKit binary channel closed")
        await self._terminate()

    async def _heartbeat(self) -> None:
        try:
            while True:
                await asyncio.sleep(HEARTBEAT_SECONDS)
                await self.request("ping", {}, expected="pong")
        except asyncio.CancelledError:
            raise
        except Exception as error:
            LOGGER.error(
                "HomeKit heartbeat failed error_class=%s reason=%s",
                _error_class(error),
                _failure_reason(error),
            )
            await self._terminate()

    async def retire_transport(self, boot_id: str) -> None:
        """End only the affected child. The supervisor owns cleanup and retry."""
        if self._boot_id == boot_id and self.state == "ready" and not self._stopping.is_set():
            self.state, self.reason = "degraded", "adapter_start_or_transport_failed"
            await self._terminate()

    async def _terminate(self) -> None:
        process = self._process
        if process is None or process.returncode is not None:
            return
        with contextlib.suppress(ProcessLookupError):
            process.terminate()
        try:
            await asyncio.wait_for(process.wait(), STOP_SECONDS)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            await process.wait()

    def _fail_pending(self, reason: str) -> None:
        for record in tuple(self._pending.values()):
            if not record.future.done():
                record.future.set_exception(HomeKitTransportError(reason))

    async def _cleanup(self) -> None:
        await self._terminate()
        if self._stderr_task is not None:
            # Drain the terminal fixed code before releasing this process owner.
            # A descendant must not hold retirement open through an inherited pipe.
            try:
                await asyncio.wait_for(asyncio.shield(self._stderr_task), 1.0)
            except TimeoutError:
                self._stderr_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._stderr_task
            self._stderr_task = None
        for task in (self._reader_task, self._heartbeat_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._reader_task = self._heartbeat_task = None
        self._fail_pending("HomeKit adapter was retired")
        self._handshake_complete = False
        if self._writer is not None:
            self._writer.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._writer.wait_closed(), 1)
        self._writer = None
        # Reader admission is closed before cancelling operations. A cancelled
        # handler may still own a thread/late acquisition; keep this boot barrier
        # until that task's compensation has actually joined.
        children = tuple(self._child_tasks)
        if self._notice_task is not None:
            children += (self._notice_task,)
        for task in children:
            if task not in self._cancelling_tasks:
                self._cancelling_tasks.add(task)
                task.cancel()
        if children:
            _done, pending = await asyncio.wait(children, timeout=STOP_SECONDS)
            if pending:
                raise HomeKitRuntimeError("HomeKit request retirement is incomplete")
        failures = tuple(self._failure_tasks)
        if failures:
            await asyncio.gather(*failures, return_exceptions=True)
        if self._bulk is not None:
            await self._bulk.close()
            self._bulk = None
        if self._boot_id is not None:
            boot_id = self._boot_id
            await self._on_retired(boot_id)
        if self._pairing_owner is not None:
            self._pairing_owner.close()
            self._pairing_owner = None
        self._boot_id = None
        self._retired_requests.clear()
        self._child_history.clear()
        self._stop_confirmations.clear()
        self._notice_queue.clear()
        self._active_child_ids.clear()
        self._process = None


def _retrieve_future_error(future: asyncio.Future) -> None:
    if not future.cancelled():
        future.exception()


def _error_class(error: BaseException) -> str:
    name = type(error).__name__
    return name if name.isascii() and name.isidentifier() and len(name) <= 64 else "Exception"


def _failure_reason(error: BaseException) -> str:
    if isinstance(error, HomeKitProtocolError):
        # Only exact local constants are admitted; never stringify unknown errors.
        message = error.args[0] if len(error.args) == 1 else None
        if isinstance(message, str):
            return _PROTOCOL_REASONS.get(message, "protocol_rejected")
        return "protocol_rejected"
    if isinstance(error, TimeoutError):
        return "timeout"
    if isinstance(error, asyncio.IncompleteReadError):
        return "control_eof"
    if isinstance(error, ConnectionError):
        return "connection_closed"
    return "operation_failed"

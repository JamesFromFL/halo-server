"""Explicit offline release operator, separate from daemon administration."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import threading
from pathlib import Path

from halo_server.paths import ServerPaths
from halo_server.release_activation import (
    CLIENT_BUSY,
    ActivationError,
    ReleaseActivator,
    ReleaseReference,
)
from halo_server.release_service import render_user_unit, render_web_unit


def parser():
    result = argparse.ArgumentParser(
        prog="halo-release",
        description="Verify and activate immutable code without restoring mutable state",
    )
    result.add_argument("--prefix", type=Path)
    result.add_argument("--state-directory", type=Path)
    commands = result.add_subparsers(dest="command", required=True)
    activate = commands.add_parser("activate", help="Activate an already staged offline release")
    activate.add_argument(
        "--install-unit",
        action="store_true",
        help="Install the exact user unit and reload it; refuse an existing different unit",
    )
    activate.add_argument("--release-id", required=True)
    activate.add_argument(
        "--install-web-unit",
        action="store_true",
        help="Install the exact web companion unit too; do not enable or start inactive services",
    )
    activate.add_argument(
        "--initial-mode",
        choices=("homekit",),
        help="Initialize homekit mode only when configuration is absent; preserve saved settings",
    )
    activate.add_argument("--manifest-sha256", required=True)
    activate.add_argument("--expected-revision", required=True, type=_revision)
    preflight = commands.add_parser(
        "preflight",
        help="Check installed releases and recovery options on this host without changing state",
    )
    preflight.add_argument("--release-id", help="Optional staged recovery release to check")
    preflight.add_argument("--manifest-sha256", help="Required with --release-id")
    for command in (activate, preflight):
        command.add_argument(
            "--recovery-release-id", help="Distinct staged recovery for a reader upgrade"
        )
        command.add_argument("--recovery-manifest-sha256", help="Verified recovery manifest digest")
    rollback = commands.add_parser(
        "rollback",
        help="Activate compatible previous code or resume an interrupted rollback",
        description=(
            "A new rollback swaps the active and previous releases. After interruption, "
            "use --resume to avoid reversing a rollback that already completed."
        ),
    )
    rollback.add_argument("--expected-revision", required=True, type=_revision)
    rollback.add_argument(
        "--resume",
        action="store_true",
        help="Resume only the saved rollback target. Fail if no rollback is pending.",
    )
    uninstall = commands.add_parser(
        "uninstall", help="Disable user unit and remove selection; preserve state and release files"
    )
    uninstall.add_argument("--expected-revision", required=True, type=_revision)
    commands.add_parser("unit", help="Print the single user unit; do not install or start it")
    commands.add_parser(
        "web-unit", help="Print the independent web unit; do not install or start it"
    )
    return result


def _revision(value):
    if (
        not value.isascii()
        or not value.isdecimal()
        or len(value) > 16
        or not 0 <= int(value) < 2**53
    ):
        raise argparse.ArgumentTypeError("revision must be a nonnegative safe integer")
    return int(value)


def _prefix(value):
    if value is None:
        root = os.environ.get("HALO_RELEASE_ROOT")
        if root is None:
            raise ActivationError("An absolute install prefix is required", code="bad_parameters")
        release = Path(root)
        if release.parent.name != "releases":
            raise ActivationError("Managed release prefix is invalid", code="bad_parameters")
        value = release.parent.parent
    if not value.is_absolute():
        raise ActivationError("An absolute install prefix is required", code="bad_parameters")
    return value


def _drop_operator_guard(paths):
    from halo_server.release_guard import (
        GUARD_FD_ENV,
        GUARD_STATE_ENV,
        inherited_guard_fds,
    )

    if os.environ.get(GUARD_FD_ENV) is None and os.environ.get(GUARD_STATE_ENV) is None:
        return
    # A daemon must never drop its lifetime lease through an admin request.
    # Only the dedicated verified bootstrap may enter this path, before any
    # event loop, service, thread or child has started.
    if os.environ.get("HALO_RELEASE_OPERATOR") != "1" or threading.active_count() != 1:
        raise ActivationError(
            "Release operation requires the separate operator entry", code="unsafe_operator"
        )
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise ActivationError(
            "Release operation cannot run inside a daemon", code="unsafe_operator"
        )
    children = Path(f"/proc/self/task/{os.getpid()}/children")
    if not children.is_file() or children.read_text().strip():
        raise ActivationError("Release operator already owns children", code="unsafe_operator")
    descriptors = inherited_guard_fds(state_directory=paths.state_directory)
    for descriptor in descriptors:
        os.close(descriptor)
    os.environ.pop(GUARD_FD_ENV, None)
    os.environ.pop(GUARD_STATE_ENV, None)


def _recovery(arguments):
    identity = getattr(arguments, "recovery_release_id", None)
    digest = getattr(arguments, "recovery_manifest_sha256", None)
    if identity is None and digest is None:
        return None
    return ReleaseReference(identity, digest)


async def _run(arguments, paths, *, factory=ReleaseActivator, service=None):
    if service is None:
        from halo_server.release_services import ManagedServicesController
        from halo_server.tui.client import AdminClient

        service = ManagedServicesController(
            AdminClient(paths.admin_socket),
            AdminClient(paths.runtime_directory / "web-admin.sock"),
            _prefix(arguments.prefix),
            paths,
            install_web=getattr(arguments, "install_web_unit", False),
        )
    operation = factory(
        _prefix(arguments.prefix),
        paths.state_directory,
        service,
        prepare_unit=getattr(arguments, "install_unit", False)
        or getattr(arguments, "install_web_unit", False),
        initial_mode=getattr(arguments, "initial_mode", None),
    )
    if arguments.command == "activate":
        recovery = _recovery(arguments)
        result = await operation.activate(
            ReleaseReference(arguments.release_id, arguments.manifest_sha256),
            expected_revision=arguments.expected_revision,
            **({"recovery": recovery} if recovery is not None else {}),
        )
        return result.as_dict()
    if arguments.command == "rollback":
        result = await operation.rollback(
            expected_revision=arguments.expected_revision, resume=arguments.resume
        )
        return result.as_dict()
    if arguments.command == "uninstall":
        return await operation.uninstall(expected_revision=arguments.expected_revision)
    raise ActivationError(code="bad_parameters")


def _preflight(arguments, paths):
    """Check verified dependencies without starting the application or changing services."""
    from halo_server.release import (
        ReleaseError,
        host_qualification,
        installed_selection,
        verify_release,
    )
    from halo_server.release_activation import READER_VERSION

    candidate = None
    rescue = _recovery(arguments)
    if arguments.release_id is not None or arguments.manifest_sha256 is not None:
        candidate = ReleaseReference(arguments.release_id, arguments.manifest_sha256).as_dict()
    prefix = arguments.prefix
    try:
        selection, policy = installed_selection(prefix, paths.state_directory)
        floor = policy["minimum_reader"]
        if floor > READER_VERSION:
            raise ActivationError(code="operator_reader_too_old")
        roles = {
            "active": selection["active"],
            "previous": selection["previous"],
            "candidate": candidate,
            "reader_recovery": rescue.as_dict() if rescue else None,
        }
        results = {}
        hosts = {}
        for role, reference in roles.items():
            if reference is None:
                results[role] = None
                continue
            identity = reference["release_id"]
            try:
                checked = verify_release(
                    prefix / "releases" / identity,
                    reference["manifest_sha256"],
                    minimum_reader=floor,
                )
            except ReleaseError as exc:
                results[role] = {"release_id": identity, "compatible": False, "code": exc.code}
                continue
            hosts[role] = {str(checked.interpreter)} | {
                item["path"] for item in checked.payload["external_files"]
            }
            results[role] = {
                "release_id": identity,
                "compatible": True,
                "reader_version": checked.reader_version,
            }
        # The standalone operator can run outside the managed launcher's
        # shared guard. Never mix checks from different reader generations.
        if installed_selection(prefix, paths.state_directory) != (selection, policy):
            raise ActivationError(code="selection_changed")
    except ReleaseError as exc:
        raise ActivationError(code=exc.code) from exc

    recovery = [
        role
        for role in ("previous", "candidate")
        if role in hosts and roles[role]["release_id"] != selection["active"]["release_id"]
    ]
    active_ok = "active" in hosts
    ready = active_ok and bool(recovery) and (candidate is None or "candidate" in hosts)
    raising = "candidate" in hosts and results["candidate"]["reader_version"] > floor
    if raising:
        reader = results["candidate"]["reader_version"]
        ready = (
            ready
            and reader <= READER_VERSION
            and "reader_recovery" in hosts
            and rescue.release_id
            not in {selection["active"]["release_id"], candidate["release_id"]}
            and results["reader_recovery"]["reader_version"] == reader
        )
    elif rescue is not None:
        ready = False
    shared = set()
    for role in recovery:
        shared.update(hosts.get("active", set()) & hosts[role])
    return {
        "status": "ready" if ready else "blocked",
        "selection_revision": selection["revision"],
        "minimum_reader": floor,
        "current_host": host_qualification(),
        "shared_host_files": sorted(shared),
        "recovery": recovery,
        "reader_recovery_required": raising,
        "active_can_read_after_candidate": (
            results["active"]["reader_version"] >= results["candidate"]["reader_version"]
            if active_ok and "candidate" in hosts
            else None
        ),
        **results,
    }


def main(argv=None):
    arguments = parser().parse_args(argv)
    try:
        prefix = _prefix(arguments.prefix)
        arguments.prefix = prefix
        paths = ServerPaths.from_environment()
        if arguments.state_directory is not None:
            if not arguments.state_directory.is_absolute():
                raise ActivationError("State directory must be absolute", code="bad_parameters")
            paths = ServerPaths(arguments.state_directory, paths.runtime_directory)
        if arguments.command in {"unit", "web-unit"}:
            render = render_user_unit if arguments.command == "unit" else render_web_unit
            sys.stdout.write(render(prefix, state_directory=paths.state_directory))
            return 0
        if arguments.command == "preflight":
            result = _preflight(arguments, paths)
            print(json.dumps(result, separators=(",", ":"), sort_keys=True))
            return 0 if result["status"] == "ready" else 1
        _drop_operator_guard(paths)
        result = asyncio.run(_run(arguments, paths))
        print(json.dumps(result, separators=(",", ":"), sort_keys=True))
        return 0 if result.get("status") in {"active", "uninstalled"} else 1
    except ActivationError as error:
        print(
            json.dumps(
                {
                    "status": "failed",
                    "code": error.code,
                    "possibly_saved": error.possibly_saved,
                    **({"message": CLIENT_BUSY} if str(error) == CLIENT_BUSY else {}),
                },
                separators=(",", ":"),
            ),
            file=sys.stderr,
        )
        return 1
    except (OSError, RuntimeError, ValueError):
        print('{"status":"failed","code":"unavailable","possibly_saved":false}', file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

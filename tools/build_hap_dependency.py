#!/usr/bin/env python3
"""Reproduce the narrow HAP transport dependency from an immutable official commit.

Only this builder downloads source/development dependencies. Runtime npm ci uses
the vendored tarball and its lock integrity, never Git or an install-time patch.
"""

from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import io
import json
import os
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

UPSTREAM = "https://github.com/homebridge/HAP-NodeJS.git"
COMMIT = "bd7a01b889cf1c74cbfcc4a4e5efdfa53fc3532b"
VERSION = "2.3.0-halo.2"
ROOT = Path(__file__).resolve().parents[1]
VENDOR = ROOT / "homekit-adapter" / "vendor"
PATCH = VENDOR / f"hap-nodejs-{VERSION}.patch"
ARCHIVE = VENDOR / f"hap-nodejs-{VERSION}.tgz"
INSTALL = ["npm", "ci", "--ignore-scripts", "--no-audit", "--no-fund"]


def run(arguments, *, cwd=None):
    subprocess.run(arguments, cwd=cwd, check=True)


def output(arguments, *, cwd=None):
    return subprocess.check_output(arguments, cwd=cwd)


def package(source: Path, destination: Path):
    files = [source / "package.json", source / "LICENSE", source / "README.md"]
    files.extend(p for p in (source / "dist").rglob("*") if p.is_file())
    result = io.BytesIO()
    with (
        gzip.GzipFile(fileobj=result, mode="wb", filename="", mtime=0, compresslevel=9) as zipped,
        tarfile.open(fileobj=zipped, mode="w", format=tarfile.USTAR_FORMAT) as archive,
    ):
        for path in sorted(files, key=lambda item: item.relative_to(source).as_posix()):
            if path.is_symlink():
                raise SystemExit("Refusing symlink in dependency output")
            content = path.read_bytes()
            info = tarfile.TarInfo("package/" + path.relative_to(source).as_posix())
            info.size, info.mode, info.mtime = len(content), 0o644, 0
            info.uid = info.gid = 0
            info.uname = info.gname = ""
            archive.addfile(info, io.BytesIO(content))
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(result.getvalue())


def verify_pin(expected):
    """Check the reviewed input, package identity and adapter lock before installing."""
    adapter = VENDOR.parent
    package_data = json.loads((adapter / "package.json").read_text())
    lock = json.loads((adapter / "package-lock.json").read_text())["packages"]
    name = "@homebridge/hap-nodejs"
    dependency = lock[f"node_modules/{name}"]
    source = f"file:vendor/{ARCHIVE.name}"
    payload = ARCHIVE.read_bytes()
    integrity = "sha512-" + base64.b64encode(hashlib.sha512(payload).digest()).decode()
    if not (
        expected
        and expected["name"] == name
        and expected["version"] == dependency["version"] == VERSION
        and expected["upstream"]["commit"] == COMMIT
        and expected["archive"]["file"] == ARCHIVE.name
        and expected["patch"]["file"] == PATCH.name
        and expected["archive"]["sha256"] == hashlib.sha256(payload).hexdigest()
        and expected["archive"]["integrity"] == dependency["integrity"] == integrity
        and package_data["dependencies"][name] == lock[""]["dependencies"][name] == source
        and dependency["resolved"] == source
    ):
        raise SystemExit("Vendor provenance, archive and locked adapter dependency must agree")
    license_bytes = (VENDOR / "HAP-NodeJS-LICENSE").read_bytes()
    if expected["license"]["sha256"] != hashlib.sha256(license_bytes).hexdigest():
        raise SystemExit("Vendor license differs from its reviewed digest")


def upstream_suite(build):
    """Keep every upstream test file, including IPv6 and the patched durability tests."""
    report = build / "upstream-tests.json"
    run(
        [
            "npm",
            "test",
            "--",
            "--maxWorkers=2",
            "--reporter=default",
            "--reporter=json",
            f"--outputFile.json={report}",
        ],
        cwd=build,
    )
    files = json.loads(report.read_text())["testResults"]
    expected = {
        path.resolve()
        for mask in ("*.spec.ts", "*.test.ts")
        for path in (build / "src").rglob(mask)
    }
    if (
        not expected
        or len(files) != len(expected)
        or {Path(item["name"]).resolve() for item in files} != expected
    ):
        raise SystemExit("Upstream test report did not include every source test file exactly once")
    cases = [case for item in files for case in item["assertionResults"]]
    if any(not item["assertionResults"] for item in files) or any(
        case["status"] != "passed" for case in cases
    ):
        raise SystemExit("Incomplete upstream test run")
    return {"upstream_files": len(files), "upstream_cases": len(cases)}


def clean_build(pristine, build, *, test=False, verify=False):
    build.mkdir()
    with tarfile.open(fileobj=io.BytesIO(pristine)) as archive:
        archive.extractall(build, filter="data")
    run(["git", "apply", "--check", str(PATCH)], cwd=build)
    run(["git", "apply", str(PATCH)], cwd=build)
    if verify and (build / "LICENSE").read_bytes() != (VENDOR / "HAP-NodeJS-LICENSE").read_bytes():
        raise SystemExit("The upstream license has changed")
    run(INSTALL, cwd=build)
    run(["npm", "run", "build"], cwd=build)
    result = upstream_suite(build) if test else {}
    candidate = build / "candidate.tgz"
    package(build, candidate)
    return candidate, result


def verify_install(candidate, installed):
    with tarfile.open(candidate, mode="r:gz") as archive:
        files = {
            path.relative_to(installed).as_posix(): path
            for path in installed.rglob("*")
            if path.is_file()
        }
        for item in archive:
            name = item.name.removeprefix("package/")
            path = files.pop(name, None)
            if (
                not item.isfile()
                or path is None
                or path.is_symlink()
                or path.read_bytes() != archive.extractfile(item).read()
            ):
                raise SystemExit(f"Installed HAP file differs from the reviewed archive: {name}")
        if files:
            raise SystemExit("Unexpected files in installed HAP dependency")


def qualify_adapter(candidate, adapter):
    """Exercise the dependency in a fresh adapter tree, leaving the checkout untouched."""
    adapter.mkdir()
    for filename in ("package.json", "package-lock.json", "tsconfig.json"):
        shutil.copyfile(VENDOR.parent / filename, adapter / filename)
    for folder in ("src", "test"):
        shutil.copytree(VENDOR.parent / folder, adapter / folder)
    (adapter / "vendor").mkdir()
    shutil.copyfile(candidate, adapter / "vendor" / ARCHIVE.name)
    run(INSTALL, cwd=adapter)
    verify_install(candidate, adapter / "node_modules" / "@homebridge" / "hap-nodejs")
    run(["npm", "run", "build"], cwd=adapter)
    required = ("hap-upgrade", "pairing", "alarm-notifications", "recording", "recording-session")
    for suite in required:
        if not (adapter / "dist" / "test" / f"{suite}.test.js").is_file():
            raise SystemExit(f"Missing adapter upgrade fixture: {suite}")
    network = adapter / "network.json"
    subprocess.run(
        ["npm", "test"],
        cwd=adapter,
        check=True,
        env={
            **os.environ,
            "HALO_PROTOCOL_FIXTURES": str(
                ROOT / "src/halo_server/homekit/protocol/v1/fixtures.json"
            ),
            "HALO_TEST_NETWORK_RECORD": str(network),
        },
    )
    if json.loads(network.read_text())["attempts"] != []:
        raise SystemExit("Adapter tests attempted network access")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", type=Path, help="Existing official Git clone containing the pinned commit"
    )
    parser.add_argument(
        "--fetch", action="store_true", help="Allow fetching official source into temporary storage"
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help="Run the complete upstream Vitest suite before packaging",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify two clean builds, all upstream tests and installed adapter fixtures",
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.verify and args.output is not None:
        parser.error("--verify does not produce an output archive")
    provenance_path = VENDOR / f"hap-nodejs-{VERSION}.provenance.json"
    expected = json.loads(provenance_path.read_text()) if provenance_path.exists() else None
    if args.verify:
        verify_pin(expected)
    if expected and hashlib.sha256(PATCH.read_bytes()).hexdigest() != expected["patch"]["sha256"]:
        raise SystemExit(
            "Patch differs from the reviewed version; use a new version and provenance"
        )
    if (
        output(["node", "--version"]).strip() != b"v26.12.1"
        or output(["npm", "--version"]).strip() != b"12.2.1"
    ):
        raise SystemExit("Use the qualified Node 26.12.1 / npm 12.2.1 toolchain")
    with tempfile.TemporaryDirectory(prefix="halo-hap-build-") as temporary:
        work = Path(temporary)
        source = args.source
        if source is None:
            if not args.fetch:
                raise SystemExit("Supply --source or explicitly allow --fetch")
            source = work / "official"
            run(["git", "clone", "--filter=blob:none", "--no-checkout", UPSTREAM, str(source)])
        if (
            output(["git", "rev-parse", f"{COMMIT}^{{commit}}"], cwd=source).strip().decode()
            != COMMIT
        ):
            raise SystemExit("Pinned upstream commit unavailable")
        # Archive the immutable commit, ignoring every local/uncommitted source modification.
        pristine = output(["git", "archive", "--format=tar", COMMIT], cwd=source)
        candidate, results = clean_build(
            pristine, work / "build", test=args.test or args.verify, verify=args.verify
        )
        if (
            expected
            and hashlib.sha256(candidate.read_bytes()).hexdigest() != expected["archive"]["sha256"]
        ):
            raise SystemExit("Build differs from reviewed archive; existing output was preserved")
        destination = args.output or ARCHIVE
        if args.verify:
            repeated, _ = clean_build(pristine, work / "repeat", verify=True)
            if (
                candidate.read_bytes() != repeated.read_bytes()
                or candidate.read_bytes() != ARCHIVE.read_bytes()
            ):
                raise SystemExit(
                    "The two clean builds and reviewed archive must match byte for byte"
                )
            qualify_adapter(candidate, work / "adapter")
            results.update(clean_builds=2, installed_adapter="passed")
        else:
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(candidate.read_bytes())
        print(
            json.dumps(
                {
                    "version": VERSION,
                    "upstream_commit": COMMIT,
                    "patch_sha256": hashlib.sha256(PATCH.read_bytes()).hexdigest(),
                    "archive_sha256": hashlib.sha256(destination.read_bytes()).hexdigest(),
                    "archive": str(destination),
                    **results,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()

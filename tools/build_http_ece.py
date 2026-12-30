#!/usr/bin/env python3
"""Fetch the reviewed http-ece archive or reproduce its wheel entirely offline."""

import argparse
import hashlib
import importlib.metadata
import json
import os
import platform
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zipfile
from pathlib import Path

from prepare_release_wheels import (
    HTTP_ECE_RECEIPT,
    HTTP_ECE_WHEEL,
    SOURCE_BUILD_TOOLS,
    SOURCE_DATE_EPOCH,
    download,
    locked_http_ece,
    source_receipt,
)


def build_once(archive, directory):
    directory.mkdir()
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            "-m",
            "pip",
            "--isolated",
            "wheel",
            "--disable-pip-version-check",
            "--no-cache-dir",
            "--no-deps",
            "--no-build-isolation",
            "--no-index",
            "--wheel-dir",
            directory,
            archive,
        ],
        cwd=directory,
        # The backend records file permissions in the ZIP directory. Use
        # the same private mask even when invoked from a shared build shell.
        umask=0o077,
        env={
            "PATH": "/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "HOME": str(directory),
            "TMPDIR": str(directory),
            "PIP_CONFIG_FILE": os.devnull,
            "SOURCE_DATE_EPOCH": str(SOURCE_DATE_EPOCH),
        },
        timeout=120,
        check=True,
    )
    wheel = directory / HTTP_ECE_WHEEL
    if list(directory.glob("*.whl")) != [wheel] or wheel.is_symlink():
        raise ValueError("Unexpected http-ece wheel output")
    return wheel


def verify_contents(wheel, module):
    with zipfile.ZipFile(wheel) as built:
        payload = [
            name for name in built.namelist() if not name.startswith("http_ece-1.1.0.dist-info/")
        ]
        if (
            payload != ["http_ece/__init__.py"]
            or built.read(payload[0]) != module
            or built.testzip() is not None
        ):
            raise ValueError("http-ece wheel contents differ from the verified source")


def reproduce(source, inputs, destination):
    versions = {name: importlib.metadata.version(name) for name in SOURCE_BUILD_TOOLS}
    if versions != SOURCE_BUILD_TOOLS:
        raise ValueError("Unexpected build tools. Run tools/bootstrap_tools.py and use its Python")
    destination = destination.absolute()
    if destination.exists() or destination.is_symlink():
        raise ValueError("Choose a new directory for the reproduced wheel and receipt")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
        root = Path(scratch)
        # Verify while copying into a private directory. Both builds read the
        # same checked bytes, independent of later changes to the input cache.
        archive = root / source["filename"]
        download(source | {"_path": inputs / source["filename"]}, root)
        with tarfile.open(archive) as tree:
            module = tree.extractfile("http_ece-1.1.0/http_ece/__init__.py").read()
        first = build_once(archive, root / "first")
        second = build_once(archive, root / "second")
        verify_contents(first, module)
        verify_contents(second, module)
        data = first.read_bytes()
        if data != second.read_bytes():
            raise ValueError("The two http-ece builds differ")
        receipt = source_receipt(
            source, hashlib.sha256(data).hexdigest(), platform.python_version()
        )
        staged = root / "review"
        staged.mkdir()
        first.rename(staged / first.name)
        (staged / HTTP_ECE_RECEIPT).write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n")
        staged.rename(destination)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--inputs", type=Path, required=True)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--download", action="store_true", help="Only download the locked archive")
    action.add_argument("--destination", type=Path, help="New output directory for offline builds")
    args = parser.parse_args()
    source = locked_http_ece(tomllib.loads(args.lock.read_text()))
    if args.download:
        args.inputs.mkdir(parents=True, exist_ok=True)
        download(source, args.inputs)
        print(json.dumps(source, sort_keys=True))
    else:
        print(json.dumps(reproduce(source, args.inputs, args.destination), sort_keys=True))


if __name__ == "__main__":
    main()

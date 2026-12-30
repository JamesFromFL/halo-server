#!/usr/bin/env python3
"""Install the Linux x64 development toolchain into a private project directory."""

import argparse
import os
import subprocess
import tarfile
import tempfile
import urllib.request
import venv
from pathlib import Path

from build_release import (
    NODE_ARCHIVE,
    NODE_ARCHIVE_SHA256,
    NODE_KEYRING_SHA256,
    NPM_ARCHIVE_SHA256,
    digest,
    node_inputs,
    verify_npm,
)
from prepare_release_wheels import SOURCE_BUILD_TOOLS

ROOT = Path(__file__).resolve().parents[1]
KEYRING_REVISION = "481637f813e912c4aa3622d7964ab426c97b8e8d"


def fetch(url, target, *, sha256=None):
    """Keep failed transfers out of the cache, including short HTTP responses."""
    if target.is_symlink() or target.exists():
        if (
            target.is_symlink()
            or not target.is_file()
            or not target.stat().st_size
            or (sha256 is not None and digest(target) != sha256)
        ):
            raise ValueError(f"Invalid cached input {target}. Remove it and retry bootstrap")
        return
    path = None
    try:
        with (
            urllib.request.urlopen(url, timeout=60) as source,
            tempfile.NamedTemporaryFile(
                dir=target.parent, prefix=target.name + ".", delete=False
            ) as temporary,
        ):
            path = Path(temporary.name)
            length = getattr(source, "headers", {}).get("Content-Length")
            while chunk := source.read(1024 * 1024):
                temporary.write(chunk)
            if not temporary.tell() or (length is not None and temporary.tell() != int(length)):
                raise ValueError(f"Incomplete download for {target.name}")
        if sha256 is not None and digest(path) != sha256:
            raise ValueError(f"Download checksum mismatch for {target.name}")
        os.replace(path, target)
    finally:
        if path is not None:
            path.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=ROOT / ".halo-tools")
    args = parser.parse_args()
    root = args.directory.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    venv.create(root, with_pip=True, symlinks=True)
    binary = root / "bin"
    subprocess.run(
        [
            binary / "python",
            "-m",
            "pip",
            "install",
            "--disable-pip-version-check",
            "--only-binary=:all:",
            "uv==0.11.24",
            "hatchling==1.33.0",
            *(f"{name}=={version}" for name, version in SOURCE_BUILD_TOOLS.items()),
        ],
        check=True,
    )
    inputs = root / "inputs"
    inputs.mkdir(exist_ok=True)
    node_url = "https://nodejs.org/dist/v26.12.1/"
    fetch(node_url + NODE_ARCHIVE, inputs / NODE_ARCHIVE, sha256=NODE_ARCHIVE_SHA256)
    fetch(node_url + "SHASUMS256.txt.asc", inputs / "SHASUMS256.txt.asc")
    fetch(
        f"https://raw.githubusercontent.com/nodejs/release-keys/{KEYRING_REVISION}/gpg/pubring.kbx",
        inputs / "nodejs-keyring.kbx",
        sha256=NODE_KEYRING_SHA256,
    )
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        work = Path(tmp) / "release"
        node_inputs(inputs, work)
        (work / "node/bin/node").replace(binary / "node")
    archive = inputs / "npm-12.2.1.tgz"
    fetch("https://registry.npmjs.org/npm/-/npm-12.2.1.tgz", archive, sha256=NPM_ARCHIVE_SHA256)
    tool = inputs / "package"
    if not tool.exists():
        with tarfile.open(archive) as package:
            package.extractall(inputs, filter="data")
    verify_npm(tool)
    for name in ("npm", "npx"):
        path = binary / name
        if not path.is_symlink():
            path.symlink_to(tool / "bin" / f"{name}-cli.js")
    print(f"Toolchain ready in {binary}. Activate this environment before using npm.")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Install the Linux x64 development toolchain into a private project directory."""

import argparse
import subprocess
import tarfile
import tempfile
import urllib.request
import venv
from pathlib import Path

from build_release import NODE_ARCHIVE, NPM_ARCHIVE_SHA256, digest, node_inputs, verify_npm

ROOT = Path(__file__).resolve().parents[1]
KEYRING_REVISION = "481637f813e912c4aa3622d7964ab426c97b8e8d"


def fetch(url, target):
    if not target.exists():
        with urllib.request.urlopen(url, timeout=60) as source, target.open("xb") as output:
            while chunk := source.read(1024 * 1024):
                output.write(chunk)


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
        ],
        check=True,
    )
    inputs = root / "inputs"
    inputs.mkdir(exist_ok=True)
    for name in (NODE_ARCHIVE, "SHASUMS256.txt.asc"):
        fetch("https://nodejs.org/dist/v26.12.1/" + name, inputs / name)
    fetch(
        f"https://raw.githubusercontent.com/nodejs/release-keys/{KEYRING_REVISION}/gpg/pubring.kbx",
        inputs / "nodejs-keyring.kbx",
    )
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        work = Path(tmp) / "release"
        node_inputs(inputs, work)
        (work / "node/bin/node").replace(binary / "node")
    archive = inputs / "npm-12.2.1.tgz"
    fetch("https://registry.npmjs.org/npm/-/npm-12.2.1.tgz", archive)
    if digest(archive) != NPM_ARCHIVE_SHA256:
        raise ValueError("npm archive mismatch")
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

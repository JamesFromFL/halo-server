"""Measure one owner-selected, transcoded live view without starting a stream."""

import argparse
import asyncio
import json
import os
import socket
import struct
import sys
import time
from contextlib import contextmanager

from halo_server.media.transcode import comparison_endpoint
from halo_server.owner_client import AdminClient
from halo_server.paths import ServerPaths, open_private_directory

ROW = struct.Struct("!q13i")
FIELDS = (
    "pts_90k",
    "width",
    "height",
    "source_key",
    "output_key",
    "encoded_bytes",
    "measure_us",
    "psnr_cdb",
    "source_detail",
    "output_detail",
    "source_block",
    "output_block",
    "source_change",
    "output_change",
)


@contextmanager
def listen(directory, camera_id):
    os.close(open_private_directory(directory))
    path = comparison_endpoint(directory, camera_id)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
        listener.bind(str(path))
        identity = path.lstat()
        try:
            path.chmod(0o600)
            listener.listen(1)
            listener.settimeout(600)
            yield listener
        finally:
            try:
                current = path.lstat()
            except FileNotFoundError:
                pass
            else:
                if (current.st_dev, current.st_ino) == (identity.st_dev, identity.st_ino):
                    path.unlink()


def measurements(connection):
    _, uid, _ = struct.unpack(
        "3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
    )
    if uid != os.getuid():
        raise ValueError("Expected the local Halo owner")
    deadline = time.monotonic() + 60
    for _ in range(1800):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        connection.settimeout(remaining)
        try:
            packet = connection.recv(ROW.size + 1)
        except TimeoutError:
            break
        if not packet:
            break
        yield dict(zip(FIELDS, ROW.unpack(packet), strict=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", required=True, help="Exact model of a single camera in Halo")
    args = parser.parse_args()
    paths = ServerPaths.from_environment()
    status = asyncio.run(AdminClient(paths.admin_socket, timeout=8).status())
    matches = [str(c["id"]) for c in status["cameras"] if c["model"] == args.model]
    if len(matches) != 1:
        parser.error("The supplied model must match exactly one camera")
    with listen(paths.runtime_directory, matches[0]) as listener:
        print("Waiting for one live view for up to ten minutes", file=sys.stderr, flush=True)
        try:
            connection, _ = listener.accept()
        except TimeoutError:
            raise SystemExit("No matching video worker started") from None
    measured = False
    with connection:
        for row in measurements(connection):
            measured = True
            print(json.dumps(row), flush=True)
    if not measured:
        raise SystemExit("The video worker connected but returned no comparable pictures")


if __name__ == "__main__":
    main()

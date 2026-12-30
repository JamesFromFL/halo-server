"""Recovery and bounded diagnostics shared by the two independent HAP children."""

import asyncio
import contextlib
import logging
import random


def restart_delay(failures: int, fast_restarts: int) -> float:
    if failures < fast_restarts:
        base = min(2**failures, 30)
    else:
        # Leave room inside the five-minute recovery target for a handshake.
        base = (60, 120, 180, 240)[min(failures - fast_restarts, 3)]
    return random.uniform(base, base * 1.2)


async def retry_retirement(cleanup, stopping: asyncio.Event) -> bool:
    """Never launch a new child while the old one owns resources."""
    attempt = 0
    while not stopping.is_set():
        try:
            await asyncio.wait_for(stopping.wait(), restart_delay(attempt, 5))
            break
        except TimeoutError:
            pass
        try:
            await cleanup()
        except Exception:
            attempt += 1
        else:
            return True
    return False


async def read_adapter_stderr(
    reader: asyncio.StreamReader,
    logger: logging.Logger,
    role: str,
    fatal_lines: dict[bytes, str] | None = None,
) -> None:
    """Drain both HAP children without forwarding any peer or pairing data."""
    line = bytearray()
    dropping = False
    reported: set[bytes] = set()
    try:
        while chunk := await reader.read(1024):
            for byte in chunk:
                if byte == 10:
                    raw = bytes(line)
                    if not dropping and raw not in reported:
                        if raw == b"Halo HAP: port-fallback":
                            reported.add(raw)
                            logger.warning(
                                "HomeKit %s preferred port unavailable, using fallback", role
                            )
                        elif fatal_lines and raw in fatal_lines:
                            reported.add(raw)
                            logger.error("HomeKit adapter fatal code=%s", fatal_lines[raw])
                    line.clear()
                    dropping = False
                elif not dropping:
                    if len(line) >= 256:
                        line.clear()
                        dropping = True
                    else:
                        line.append(byte)
    except Exception as error:
        name = type(error).__name__
        logger.warning(
            "HomeKit adapter diagnostic channel closed error_class=%s",
            name if name.isascii() and name.isidentifier() and len(name) <= 64 else "Exception",
        )


async def finish_adapter_stderr(task: asyncio.Task) -> None:
    # Drain the final fixed code. No inherited pipe may hold retirement open.
    try:
        await asyncio.wait_for(asyncio.shield(task), 1.0)
    except TimeoutError:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

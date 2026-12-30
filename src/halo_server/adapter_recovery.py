"""Retry pacing shared by the two independent HAP children."""

import asyncio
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

"""Exact upstream versions qualified by the local behavioral fixtures."""

from __future__ import annotations

import inspect

RING_VERSION = "0.9.14"
AIORTC_VERSION = "1.15.0"
AIOICE_VERSION = "0.10.2"


def accepts(callback, positional: int, *, asynchronous=True, **keywords) -> bool:
    """Check the call we actually make, independent of parameter names or method bodies."""
    if not callable(callback) or inspect.iscoroutinefunction(callback) != asynchronous:
        return False
    try:
        inspect.signature(callback).bind(*([None] * positional), **keywords)
    except (TypeError, ValueError):
        return False
    return True

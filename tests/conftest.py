"""Shared pytest case naming for local runs and CI evidence."""

import hashlib


def pytest_make_parametrize_id(val, argname):
    """Keep large payloads out of node IDs without relying on collection order."""
    if not isinstance(val, (str, bytes, bytearray)) or len(val) <= 48:
        return None
    data = val.encode("utf-8", "surrogatepass") if isinstance(val, str) else val
    digest = hashlib.sha256(data).hexdigest()[:16]
    return f"{argname}-{type(val).__name__}-{len(val)}-{digest}"

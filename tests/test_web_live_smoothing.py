"""Live smoothing uses the owner session and independent configuration receipts."""

from uuid import uuid4

import pytest
from test_web_http import console as console  # noqa: F401

from halo_server.owner_client import AdminClientError

ROUTE = "/live-smoothing"


def change():
    return {"operation_id": str(uuid4()), "expected_revision": 0, "enabled": False}


@pytest.mark.asyncio
async def test_live_smoothing_requires_owner_and_csrf_and_saves_once(console):  # noqa: F811
    saved = {
        "available": True,
        "revision": 1,
        "saved": False,
        "applied": True,
        "restart_required": True,
    }
    writes = []

    async def read():
        return saved

    async def write(expected_revision, enabled):
        writes.append((expected_revision, enabled))
        return saved

    console.owner.live_smoothing_get = read
    console.owner.live_smoothing_set = write
    value = change()
    assert (await console.call("GET", ROUTE)).status == 401
    assert (await console.call("POST", ROUTE, json=value)).status == 401
    headers = await console.enroll()
    wrong_csrf = headers | {"X-Halo-CSRF": "wrong"}
    assert (await console.call("POST", ROUTE, headers=wrong_csrf, json=value)).status == 403
    assert not writes and not console.web.operations.rows
    for _ in range(2):
        response = await console.call("POST", ROUTE, headers=headers, json=value)
        assert response.status == 200
        receipt = (await response.json())["result"]
        assert receipt["status"] == "completed" and receipt["result"] == saved
    lookup = await console.call("GET", "/operations/" + value["operation_id"])
    assert (await lookup.json())["result"] == receipt
    reused = await console.call("POST", ROUTE, headers=headers, json=value | {"enabled": True})
    assert reused.status == 409 and (await reused.json())["error"]["code"] == "operation_conflict"
    assert writes == [(0, False)]
    response = await console.call("GET", ROUTE)
    assert response.status == 200 and response.headers["Cache-Control"] == "no-store"
    assert (await response.json())["result"] == saved


@pytest.mark.asyncio
async def test_live_smoothing_validates_exact_fields_before_dispatch(console):  # noqa: F811
    headers = await console.enroll()
    value = change()
    for extra in (
        {"enabled": 0},
        {"enabled": "false"},
        {"enabled": None},
        {"expected_revision": True},
        {"expected_revision": -1},
        {"expected_revision": 2**53},
        {"operation_id": "bad"},
        {"restart": True},
        {"target": "other"},
    ):
        response = await console.call("POST", ROUTE, json=value | extra, headers=headers)
        assert response.status == 400, extra
    for missing in value:
        partial = {key: item for key, item in value.items() if key != missing}
        assert (await console.call("POST", ROUTE, json=partial, headers=headers)).status == 400
    assert not console.web.operations.rows


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code,expected",
    [("configuration_conflict", "configuration_conflict"), ("unknown_method", "unsupported")],
)
async def test_live_smoothing_rejected_receipt_is_not_replayed(console, code, expected):  # noqa: F811
    calls = []

    async def write(expected_revision, enabled):
        calls.append((expected_revision, enabled))
        raise AdminClientError(code, "Owner rejected change")

    console.owner.live_smoothing_set = write
    headers = await console.enroll()
    value = change()
    for _ in range(2):
        response = await console.call("POST", ROUTE, json=value, headers=headers)
        assert response.status == 200
        receipt = (await response.json())["result"]
        assert receipt["status"] == "rejected" and receipt["code"] == expected
        assert receipt["possibly_sent"] is False
    assert calls == [(0, False)]


@pytest.mark.asyncio
async def test_live_smoothing_distinguishes_old_daemon_damage_and_outage(console):  # noqa: F811
    damaged = {"available": False, "applied": True, "code": "unreadable"}

    async def read():
        if code:
            raise AdminClientError(code, "Cannot get setting")
        return damaged

    console.owner.live_smoothing_get = read
    await console.enroll()
    for failure, expected in (
        ("unknown_method", {"available": False, "code": "unsupported"}),
        (None, damaged),
    ):
        code = failure
        response = await console.call("GET", ROUTE)
        assert response.status == 200
        assert (await response.json())["result"] == expected
    code = "daemon_unavailable"
    response = await console.call("GET", ROUTE)
    assert response.status == 503 and (await response.json())["error"]["code"] == code

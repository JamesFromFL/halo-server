"""No-account tests through real pinned SDK Auth and fresh-snapshot methods."""

import asyncio
import json
import ssl
import time
from collections import deque
from types import MethodType, SimpleNamespace

import aiohttp
import pytest
from ring_doorbell import Auth, Ring
from ring_doorbell.doorbot import RingDoorBell
from ring_doorbell.stickup_cam import RingStickUpCam

from halo_server.ring import snapshots
from halo_server.ring.snapshots import SnapshotError, SnapshotHttpSession, SnapshotReader


class Content:
    def __init__(self, body=b"", *, drip=False, wait=None):
        self.body = body
        self.position = 0
        self.reads = []
        self.drip = drip
        self.wait = wait
        self.entered = asyncio.Event()

    async def read(self, size):
        self.entered.set()
        if self.wait is not None:
            await self.wait.wait()
        if self.drip:
            await asyncio.sleep(0.005)
            size = min(size, 1)
        self.reads.append(size)
        result = self.body[self.position : self.position + size]
        self.position += len(result)
        return result


class Response:
    def __init__(self, body=b"", *, status=200, headers=None, content=None):
        self.status = status
        self.headers = headers or {}
        self.content = content or Content(body)
        self.closed = False
        self.eager_reads = 0
        self._body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        self.closed = True

    def close(self):
        self.closed = True

    async def read(self):
        self.eager_reads += 1
        raise AssertionError("unbounded response.read must never be used for snapshot endpoints")

    async def text(self):
        return self._body.decode()

    def raise_for_status(self):
        if self.status >= 400:
            raise aiohttp.ClientResponseError(
                SimpleNamespace(real_url="https://api.ring.com/fixture"), (), status=self.status
            )


class Session:
    def __init__(self, responses):
        self.responses = deque(responses)
        self.calls = []
        self.closed = False

    async def request(self, method, url, **kwargs):
        self.calls.append((method, str(url), kwargs))
        assert self.responses, "unexpected HTTP request"
        return self.responses.popleft()

    async def close(self):
        self.closed = True


def fixture(responses):
    session = Session(responses)
    transport = SnapshotHttpSession(session=session)
    auth = Auth(
        "synthetic",
        token={
            "access_token": "fixture-access",
            "refresh_token": "fixture-refresh",
            "token_type": "Bearer",
            "expires_at": time.time() + 3600,
        },
        http_client_session=transport,
    )
    ring = Ring(auth)
    ring.session = {"fixture": True}  # Avoid unrelated session-creation API.
    device = SimpleNamespace(id=42, _attrs={"id": 42}, _ring=ring)
    device.async_get_snapshot = MethodType(RingDoorBell.async_get_snapshot, device)
    return SnapshotReader(ring), transport, session, device


def mains_fixture(responses, *, kind="floodlight_pro"):
    reader, transport, session, _device = fixture(responses)
    reader._ring.devices_data = {"stickup_cams": {42: {"id": 42, "kind": kind}}}
    return reader, transport, session, RingStickUpCam(reader._ring, 42)


@pytest.mark.asyncio
async def test_real_sdk_cached_snapshot_streams_with_tls_and_no_eager_read():
    response = Response(b"\xff\xd8fixture\xff\xd9")
    reader, transport, session, device = fixture([response])
    assert await reader.fetch(device) == b"\xff\xd8fixture\xff\xd9"
    assert response.eager_reads == 0 and response.closed
    method, url, kwargs = session.calls[0]
    assert method == "GET" and url == "https://api.ring.com/clients_api/snapshots/image/42"
    assert kwargs["allow_redirects"] is False and kwargs["auto_decompress"] is False
    assert kwargs["headers"]["Accept-Encoding"] == "identity"
    assert kwargs["headers"]["Authorization"] == "Bearer fixture-access"
    assert isinstance(kwargs["ssl"], ssl.SSLContext)
    assert kwargs["ssl"].verify_mode == ssl.CERT_REQUIRED
    assert kwargs["ssl"].check_hostname
    assert kwargs["timeout"].total == 7
    await reader.close()
    await transport.close()
    assert session.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("headers", [{}, {"Content-Length": "1"}])
async def test_chunked_or_misleading_length_stops_at_limit_plus_one(monkeypatch, headers):
    monkeypatch.setattr(snapshots, "MAX_SNAPSHOT_BYTES", 32)
    response = Response(b"x" * 100, headers=headers)
    reader, transport, _session, device = fixture([response])
    assert await reader.fetch(device) is None
    assert response.content.position == 33
    assert response.closed and response.eager_reads == 0
    await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "headers",
    [
        {"Content-Length": "999999999"},
        {"Content-Length": "-1"},
        {"Content-Length": "invalid"},
        {"Content-Encoding": "gzip"},
        {"Content-Encoding": "br"},
    ],
)
async def test_oversized_length_and_compression_are_rejected_before_read(headers):
    response = Response(b"not-read", headers=headers)
    reader, transport, _session, device = fixture([response])
    assert await reader.fetch(device) is None
    assert response.content.position == 0 and response.closed
    await transport.close()


@pytest.mark.asyncio
async def test_redirect_is_not_followed_or_returned_as_an_image():
    response = Response(status=302, headers={"Location": "http://example.invalid/image"})
    reader, transport, session, device = fixture([response])
    assert await reader.fetch(device) is None
    assert len(session.calls) == 1 and session.calls[0][2]["allow_redirects"] is False
    await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url",
    [
        "http://api.ring.com/clients_api/snapshots/image/42",
        "https://evil.invalid/clients_api/snapshots/image/42",
        "https://@api.ring.com/clients_api/snapshots/image/42",
        "https://api.ring.com:444/clients_api/snapshots/image/42",
        "https://api.ring.com:bad/clients_api/snapshots/image/42",
        "https://api.ring.com/clients_api/snapshots/image/42?token=fixture",
        "https://api.ring.com/clients_api/snapshots/image/42#fragment",
        "https://api.ring.com/clients_api/snapshots/image/../42",
    ],
)
async def test_authenticated_snapshot_authority_is_narrow(url):
    session = Session([])
    transport = SnapshotHttpSession(session=session)
    with pytest.raises(SnapshotError):
        await transport.request("GET", url)
    assert not session.calls
    await transport.close()


@pytest.mark.asyncio
async def test_real_sdk_fresh_trigger_poll_and_image_all_use_bounded_transport(monkeypatch):
    original_sleep = asyncio.sleep

    async def fast_sleep(_delay):
        await original_sleep(0)

    monkeypatch.setattr("ring_doorbell.videodevice.asyncio.sleep", fast_sleep)
    timestamp = json.dumps({"timestamps": [{"timestamp": (time.time() + 60) * 1000}]}).encode()
    replies = [Response(b"{}"), Response(timestamp), Response(b"\xff\xd8fresh\xff\xd9")]
    reader, transport, session, device = fixture(replies)
    assert await reader.fetch(device, fresh=True) == b"\xff\xd8fresh\xff\xd9"
    assert [call[0] for call in session.calls] == ["POST", "POST", "GET"]
    assert all(reply.eager_reads == 0 and reply.closed for reply in replies)
    await transport.close()


@pytest.mark.asyncio
async def test_fresh_timestamp_body_is_bounded_too(monkeypatch):
    monkeypatch.setattr(snapshots, "MAX_TIMESTAMP_BYTES", 16)
    response = Response(b"x" * 100)
    reader, transport, _session, device = fixture([response])
    assert await reader.fetch(device, fresh=True) is None
    assert response.content.position == 17 and response.closed
    await transport.close()


@pytest.mark.asyncio
async def test_whole_operation_deadline_stops_slow_drip(monkeypatch):
    monkeypatch.setattr(snapshots, "SNAPSHOT_TOTAL_SECONDS", 0.02)
    response = Response(content=Content(b"x" * 100, drip=True))
    reader, transport, _session, device = fixture([response])
    assert await reader.fetch(device) is None
    assert response.content.position < 100 and response.closed
    assert not reader._tasks
    await transport.close()


@pytest.mark.asyncio
async def test_no_wait_admission_and_close_cancel_active_reads():
    replies = [Response(content=Content(wait=asyncio.Event())) for _ in range(2)]
    reader, transport, session, device = fixture(replies)
    tasks = [asyncio.create_task(reader.fetch(device)) for _ in range(2)]
    await asyncio.gather(*(reply.content.entered.wait() for reply in replies))
    assert await reader.fetch(device) is None
    assert len(session.calls) == 2
    await reader.close()
    assert all(task.cancelled() for task in tasks)
    assert not reader._tasks and all(reply.closed for reply in replies)
    assert await reader.fetch(device) is None
    await transport.close()


@pytest.mark.asyncio
async def test_caller_cancel_releases_slot_and_response():
    reply = Response(content=Content(wait=asyncio.Event()))
    reader, transport, session, device = fixture([reply, Response(b"\xff\xd8next\xff\xd9")])
    task = asyncio.create_task(reader.fetch(device))
    await reply.content.entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert reply.closed and not reader._tasks
    assert await reader.fetch(device) == b"\xff\xd8next\xff\xd9"
    assert len(session.calls) == 2
    await transport.close()


@pytest.mark.asyncio
async def test_missing_injected_transport_fails_closed():
    reader = SnapshotReader(SimpleNamespace(auth=SimpleNamespace(http_client_session=None)))
    assert await reader.fetch(SimpleNamespace(id=42)) is None
    await reader.close()


@pytest.mark.asyncio
async def test_expired_token_uses_real_sdk_refresh_and_latest_token_persistence():
    reader, transport, session, device = fixture([])
    auth = reader._ring.auth
    auth._oauth_client._expires_at = time.time() - 1
    latest = {
        "access_token": "new-fixture",
        "refresh_token": "new-refresh",
        "token_type": "Bearer",
        "expires_in": 3600,
    }
    session.responses.extend(
        [Response(json.dumps(latest).encode()), Response(b"\xff\xd8ok\xff\xd9")]
    )
    updates = []
    auth.token_updater = updates.append
    assert await reader.fetch(device) == b"\xff\xd8ok\xff\xd9"
    assert session.calls[0][0] == "POST" and "oauth" in session.calls[0][1]
    assert session.calls[1][2]["headers"]["Authorization"] == "Bearer new-fixture"
    assert updates[-1]["refresh_token"] == "new-refresh"
    await transport.close()


@pytest.mark.asyncio
async def test_401_sdk_refresh_keeps_bounded_response_closed_and_persists_token():
    latest = {
        "access_token": "new-fixture",
        "refresh_token": "new-refresh",
        "token_type": "Bearer",
        "expires_in": 3600,
    }
    unauthorized = Response(status=401)
    reader, transport, session, device = fixture(
        [unauthorized, Response(json.dumps(latest).encode()), Response(b"\xff\xd8ok\xff\xd9")]
    )
    updates = []
    reader._ring.auth.token_updater = updates.append
    assert await reader.fetch(device) == b"\xff\xd8ok\xff\xd9"
    assert unauthorized.closed and unauthorized.eager_reads == 0
    assert updates[-1]["refresh_token"] == "new-refresh"
    assert [method for method, *_ in session.calls] == ["GET", "POST", "GET"]
    assert session.calls[-1][2]["headers"]["Authorization"] == "Bearer new-fixture"
    await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode", ["valid", "chunked-overflow", "gzip", "redirect", "bad-tls", "slow-drip"]
)
async def test_native_https_snapshot_boundary(tmp_path, monkeypatch, mode):
    """Real TLS/socket fixture with resolver pinned to this loopback server."""
    import datetime
    import socket

    from aiohttp import web
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "api.ring.com")])
    now = datetime.datetime.now(datetime.UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName("api.ring.com")]), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    cert_path, key_path = tmp_path / "fixture-cert.pem", tmp_path / "fixture-key.pem"
    cert_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    key_path.chmod(0o600)
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(cert_path, key_path)
    client_tls = (
        ssl.create_default_context()
        if mode == "bad-tls"
        else ssl.create_default_context(cafile=str(cert_path))
    )
    monkeypatch.setattr(snapshots, "_TLS_CONTEXT", client_tls)
    monkeypatch.setattr(snapshots, "MAX_SNAPSHOT_BYTES", 32768)
    calls = []

    async def handler(request):
        calls.append((request.path, request.headers.get("Authorization")))
        assert request.headers.get("Accept-Encoding") == "identity"
        if mode == "redirect":
            return web.Response(
                status=302, headers={"Location": "http://example.invalid/forbidden"}
            )
        if mode == "gzip":
            return web.Response(body=b"compressed-fixture", headers={"Content-Encoding": "gzip"})
        if mode in {"chunked-overflow", "slow-drip"}:
            response = web.StreamResponse()
            await response.prepare(request)
            try:
                for _ in range(64 if mode == "chunked-overflow" else 20):
                    await response.write(b"x" * (1024 if mode == "chunked-overflow" else 1))
                    if mode == "slow-drip":
                        await asyncio.sleep(0.01)
                await response.write_eof()
            except (ConnectionResetError, aiohttp.ClientConnectionError):
                pass
            return response
        return web.Response(body=b"\xff\xd8native\xff\xd9", content_type="image/jpeg")

    app = web.Application()
    app.router.add_get("/clients_api/snapshots/image/42", handler)
    runner = web.AppRunner(app, access_log=None, shutdown_timeout=0.1)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=server_tls)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    class Resolver(aiohttp.abc.AbstractResolver):
        async def resolve(self, host, port=0, family=socket.AF_INET):
            assert host == "api.ring.com"
            return [
                {
                    "hostname": host,
                    "host": "127.0.0.1",
                    "port": fixture_port,
                    "family": socket.AF_INET,
                    "proto": 0,
                    "flags": socket.AI_NUMERICHOST,
                }
            ]

        async def close(self):
            pass

    fixture_port = port
    session = aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(resolver=Resolver(), use_dns_cache=False),
        trust_env=False,
        cookie_jar=aiohttp.DummyCookieJar(),
    )
    transport = SnapshotHttpSession(session=session)
    auth = Auth(
        "fixture",
        token={
            "access_token": "fixture-access",
            "refresh_token": "fixture-refresh",
            "token_type": "Bearer",
            "expires_at": time.time() + 3600,
        },
        http_client_session=transport,
    )
    ring = Ring(auth)
    ring.session = {"fixture": True}
    reader = SnapshotReader(ring)
    if mode == "slow-drip":
        monkeypatch.setattr(snapshots, "SNAPSHOT_TOTAL_SECONDS", 0.04)
    try:
        result = await reader.fetch(SimpleNamespace(id=42))
        assert result == (b"\xff\xd8native\xff\xd9" if mode == "valid" else None)
        assert calls == (
            []
            if mode == "bad-tls"
            else [("/clients_api/snapshots/image/42", "Bearer fixture-access")]
        )
        assert not reader._tasks
    finally:
        await reader.close()
        await transport.close()
        await runner.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("timestamps", "polls"),
    [
        (b'{"timestamps":[{"timestamp":"malformed"}]}', 1),
        # An empty list means still pending to the new SDK. Keep the original
        # bounded poll budget, then fall back to the cached picture.
        (b'{"timestamps":[]}', snapshots.SNAPSHOT_FRESH_SECONDS),
    ],
)
async def test_malformed_fresh_sdk_timestamps_can_use_bounded_cached_fallback(
    monkeypatch, timestamps, polls
):
    original_sleep = asyncio.sleep

    async def fast_sleep(_delay):
        await original_sleep(0)

    monkeypatch.setattr("ring_doorbell.videodevice.asyncio.sleep", fast_sleep)
    responses = [
        Response(b"{}"),
        *(Response(timestamps) for _ in range(polls)),
        Response(b"\xff\xd8cached\xff\xd9"),
    ]
    reader, transport, session, device = fixture(responses)
    assert await reader.fetch(device, fresh=True) == b"\xff\xd8cached\xff\xd9"
    assert [method for method, *_ in session.calls] == ["POST"] * (polls + 1) + ["GET"]
    assert all(response.closed and response.eager_reads == 0 for response in responses)
    await transport.close()


@pytest.mark.asyncio
async def test_fresh_and_cached_fallback_share_one_image_byte_budget(monkeypatch):
    monkeypatch.setattr(snapshots, "MAX_SNAPSHOT_BYTES", 16)
    first, second = Response(b"not-a-jpeg!!!"), Response(b"\xff\xd8cached\xff\xd9")
    reader, transport, _session, device = fixture([first, second])

    async def fresh(**_kwargs):
        response = await reader._ring.async_query("/clients_api/snapshots/image/42")
        return response.content

    device.async_get_snapshot = fresh
    assert await reader.fetch(device, fresh=True) is None
    assert first.content.position + second.content.position == 17
    assert first.closed and second.closed
    await transport.close()


@pytest.mark.asyncio
async def test_invalid_device_id_is_rejected_before_fresh_trigger():
    reader, transport, session, device = fixture([])
    device.id = "../unbounded"
    assert await reader.fetch(device, fresh=True) is None
    assert not session.calls
    await transport.close()


@pytest.mark.asyncio
async def test_real_fcm_checkin_uses_provided_session_post_context():
    from firebase_messaging.fcmregister import FcmRegister, FcmRegisterConfig
    from firebase_messaging.proto.checkin_pb2 import AndroidCheckinResponse

    payload = AndroidCheckinResponse(
        stats_ok=True, android_id=123, security_token=456
    ).SerializeToString()
    response = Response(payload)

    async def read_ordinary_registration():
        return payload

    response.read = read_ordinary_registration
    session = Session([response])
    transport = SnapshotHttpSession(session=session)
    register = FcmRegister(
        FcmRegisterConfig(
            project_id="fixture", app_id="fixture", api_key="fixture", messaging_sender_id="fixture"
        ),
        http_client_session=transport,
    )
    result = await register.gcm_check_in()
    assert result["androidId"] == "123" and result["securityToken"] == "456"
    assert session.calls[0][0] == "POST"
    assert session.calls[0][1] == "https://android.clients.google.com/checkin"
    assert response.closed
    await register.close()
    assert not session.closed  # Provided transport remains RingClient-owned.
    await transport.close()
    assert session.closed


@pytest.mark.asyncio
async def test_public_request_and_post_contexts_keep_snapshot_caps(monkeypatch):
    monkeypatch.setattr(snapshots, "MAX_TIMESTAMP_BYTES", 16)
    responses = [Response(b"x" * 100), Response(b"x" * 100)]
    session = Session(responses)
    transport = SnapshotHttpSession(session=session)
    url = "https://api.ring.com/clients_api/snapshots/timestamps"
    for operation in (transport.request("POST", url), transport.post(url)):
        with pytest.raises(SnapshotError):
            async with operation as response:
                await response.read()
    assert all(response.content.position == 17 and response.closed for response in responses)
    await transport.close()


@pytest.mark.asyncio
async def test_revoked_snapshot_fresh_failure_never_falls_back_to_cached_http():
    reader, transport, session, device = fixture([])
    permitted = True

    async def fresh_then_revoked(**kwargs):
        nonlocal permitted
        permitted = False
        raise SnapshotError("synthetic fresh failure")

    device.async_get_snapshot = fresh_then_revoked
    try:
        assert await reader.fetch(device, fresh=True, admission=lambda: permitted) is None
        assert session.calls == []
        assert not reader._tasks
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_snapshot_http_transport_rechecks_admission_at_request_entry():
    reader, transport, session, device = fixture([])
    checks = 0

    def admission():
        nonlocal checks
        checks += 1
        return checks == 1

    try:
        assert await reader.fetch(device, fresh=True, admission=admission) is None
        assert checks >= 2
        assert session.calls == []
        assert not reader._tasks
    finally:
        await reader.close()
        await transport.close()


def diagnostic_records(caplog):
    prefix = "Ring snapshot result "
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == snapshots.__name__ and record.getMessage().startswith(prefix)
    ]
    for message in messages:
        assert all(
            value not in message
            for value in (
                "camera_id",
                "fixture-access",
                "fixture-refresh",
                "https://",
                "SECRET",
                "JPEG-BODY",
            )
        )
    return [
        dict(token.split("=", 1) for token in message[len(prefix) :].split())
        for message in messages
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,reason",
    [
        (404, "cached_missing"),
        (403, "forbidden"),
        (429, "rate_limited"),
        (302, "redirect_rejected"),
        (500, "http_error"),
    ],
)
async def test_real_sdk_snapshot_diagnostics_distinguish_cached_http_failures(
    caplog, status, reason
):
    response = Response(b"SECRET JPEG-BODY", status=status)
    reader, transport, session, device = fixture([response])
    try:
        assert await reader.fetch(device) is None
        records = diagnostic_records(caplog)
        assert len(records) == 1
        assert records[0] | {"elapsed_ms": "bounded"} == {
            "phase": "cached",
            "stage": "image",
            "reason": reason,
            "http_status": str(status),
            "error_class": "none" if status < 400 else "ClientResponseError",
            "fresh_requested": "False",
            "elapsed_ms": "bounded",
        }
        assert 0 <= int(records[0]["elapsed_ms"]) <= 3_600_000
        assert response.closed and response.eager_reads == 0 and len(session.calls) == 1
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_401_snapshot_diagnostic_keeps_image_status_after_real_token_refresh(caplog):
    token = {
        "access_token": "renewed-fixture",
        "refresh_token": "fixture-refresh",
        "token_type": "Bearer",
        "expires_in": 3600,
    }
    response = Response(status=401)
    reader, transport, session, device = fixture(
        [response, Response(json.dumps(token).encode()), Response(status=401)]
    )
    updates = []
    reader._ring.auth.token_updater = updates.append
    try:
        assert await reader.fetch(device) is None
        records = diagnostic_records(caplog)
        assert len(records) == 1
        assert records[0]["reason"] == "unauthorized"
        assert records[0]["stage"] == "image" and records[0]["http_status"] == "401"
        assert records[0]["error_class"] == "ClientResponseError"
        assert len(session.calls) == 3 and len(updates) == 1
        assert response.closed and response.eager_reads == 0
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure,reason,error_class",
    [
        (TimeoutError("SECRET URL"), "timeout", "TimeoutError"),
        (aiohttp.ClientConnectionError("SECRET URL"), "network_error", "ClientConnectionError"),
    ],
)
async def test_wrapped_sdk_transport_diagnostic_uses_types_not_messages(
    caplog, failure, reason, error_class
):
    reader, transport, session, device = fixture([])

    async def fail(*_args, **_kwargs):
        raise failure

    session.request = fail
    try:
        assert await reader.fetch(device) is None
        record = diagnostic_records(caplog)[0]
        assert record["reason"] == reason and record["error_class"] == error_class
        assert record["stage"] == "image" and record["http_status"] == "None"
        assert not reader._tasks
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body,headers,reason",
    [
        (b"SECRET JPEG-BODY", {}, "invalid_jpeg"),
        (b"SECRET JPEG-BODY", {"Content-Encoding": "gzip"}, "encoding_rejected"),
        (b"SECRET JPEG-BODY", {"Content-Length": "999999999"}, "size_limit"),
    ],
)
async def test_image_rejection_diagnostic_preserves_exact_transport_guards(
    caplog, body, headers, reason
):
    response = Response(body, headers=headers)
    reader, transport, session, device = fixture([response])
    try:
        assert await reader.fetch(device) is None
        record = diagnostic_records(caplog)[0]
        assert record["reason"] == reason and record["http_status"] == "200"
        assert response.closed and response.eager_reads == 0
        if headers:
            assert response.content.position == 0
        assert len(session.calls) == 1
        assert not session.calls[0][2]["allow_redirects"]
        assert not session.calls[0][2]["auto_decompress"]
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_parallel_diagnostic_provenance_is_per_operation(caplog, monkeypatch):
    monkeypatch.setattr(snapshots, "_DIAGNOSTIC_SECONDS", 0)
    responses = [Response(status=404), Response(status=403)]
    reader, transport, session, device = fixture(responses)
    both, gates = asyncio.Event(), {404: asyncio.Event(), 403: asyncio.Event()}
    request = session.request

    async def delayed(*args, **kwargs):
        response = await request(*args, **kwargs)
        if len(session.calls) == 2:
            both.set()
        await gates[response.status].wait()
        return response

    session.request = delayed
    tasks = [asyncio.create_task(reader.fetch(device)) for _ in range(2)]
    try:
        await asyncio.wait_for(both.wait(), 1)
        gates[403].set()
        assert await tasks[1] is None
        gates[404].set()
        assert await tasks[0] is None
        records = diagnostic_records(caplog)
        assert [(item["http_status"], item["reason"]) for item in records] == [
            ("403", "forbidden"),
            ("404", "cached_missing"),
        ]
        assert all(item["stage"] == "image" for item in records)
        assert snapshots._snapshot_scope.get() is None
    finally:
        for gate in gates.values():
            gate.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_failed_diagnostic_handler_never_changes_snapshot_outcome_or_cleanup(monkeypatch):
    response = Response(status=403)
    reader, transport, _session, device = fixture([response])

    def broken(*_args, **_kwargs):
        raise RuntimeError("SECRET diagnostic failure")

    monkeypatch.setattr(snapshots._LOG, "warning", broken)
    try:
        assert await reader.fetch(device) is None
        assert not reader._tasks and response.closed
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_snapshot_failure_diagnostics_are_throttled_and_success_is_quiet(caplog):
    reader, transport, session, device = fixture(
        [Response(b"\xff\xd8ok\xff\xd9"), Response(status=403), Response(status=429)]
    )
    try:
        assert await reader.fetch(device) == b"\xff\xd8ok\xff\xd9"
        assert diagnostic_records(caplog) == []
        assert await reader.fetch(device) is None
        assert await reader.fetch(device) is None
        assert len(diagnostic_records(caplog)) == 1 and len(session.calls) == 3
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["authority_retired", "capacity", "closed"])
async def test_snapshot_admission_diagnostics_do_not_trigger_http(caplog, case):
    reader, transport, session, device = fixture([])
    if case == "capacity":
        reader._tasks = {object(), object()}
    elif case == "closed":
        reader._closed = True
    try:
        assert await reader.fetch(device, admission=lambda: case != "authority_retired") is None
        record = diagnostic_records(caplog)[0]
        assert record["reason"] == case and record["stage"] == "admission"
        assert record["http_status"] == "None" and session.calls == []
    finally:
        reader._tasks.clear()
        await reader.close()
        await transport.close()


def fresh_responses(image=b"\xff\xd8fresh\xff\xd9"):
    timestamp = json.dumps({"timestamps": [{"timestamp": (time.time() + 60) * 1000}]}).encode()
    return [Response(b"{}"), Response(timestamp), Response(image)]


@pytest.fixture
def instant_snapshot_poll(monkeypatch):
    sleep = asyncio.sleep

    async def immediate(_delay):
        await sleep(0)

    monkeypatch.setattr("ring_doorbell.videodevice.asyncio.sleep", immediate)


@pytest.mark.asyncio
async def test_mains_cached_404_uses_one_existing_sdk_fresh_sequence_in_same_scope(
    caplog, instant_snapshot_poll
):
    responses = [Response(status=404), *fresh_responses()]
    reader, transport, session, device = mains_fixture(responses)
    try:
        assert await reader.fetch(device, fresh=False) == b"\xff\xd8fresh\xff\xd9"
        assert [
            (method, url.removeprefix("https://api.ring.com")) for method, url, _ in session.calls
        ] == [
            ("GET", "/clients_api/snapshots/image/42"),
            ("POST", "/clients_api/snapshots/timestamps"),
            ("POST", "/clients_api/snapshots/timestamps"),
            ("GET", "/clients_api/snapshots/image/42"),
        ]
        assert not reader._tasks and snapshots._snapshot_scope.get() is None
        assert all(response.closed and response.eager_reads == 0 for response in responses)
        for _method, _url, options in session.calls:
            assert options["allow_redirects"] is False and options["auto_decompress"] is False
            assert options["ssl"].verify_mode == ssl.CERT_REQUIRED
            assert options["ssl"].check_hostname and options["timeout"].total == 7
            assert options["headers"]["Accept-Encoding"] == "identity"
        # A recovered initial miss is not falsely emitted as a failed request.
        assert diagnostic_records(caplog) == []
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_mains_cache_hit_does_not_trigger_fresh_capture():
    reader, transport, session, device = mains_fixture([Response(b"\xff\xd8cached\xff\xd9")])
    try:
        assert await reader.fetch(device) == b"\xff\xd8cached\xff\xd9"
        assert len(session.calls) == 1 and session.calls[0][0] == "GET"
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403, 429, 302, 500])
async def test_mains_non_404_errors_never_trigger_fresh_capture(caplog, status):
    responses = [Response(status=status)]
    if status == 401:
        responses.append(
            Response(
                json.dumps(
                    {
                        "access_token": "new-fixture",
                        "refresh_token": "fixture-refresh",
                        "token_type": "Bearer",
                        "expires_in": 3600,
                    }
                ).encode()
            )
        )
        responses.append(Response(status=401))
    reader, transport, session, device = mains_fixture(responses)
    try:
        assert await reader.fetch(device) is None
        assert not any("/snapshots/timestamps" in url for _method, url, _options in session.calls)
        assert diagnostic_records(caplog)[0]["http_status"] == str(status)
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["stickup_cam", "stickup_cam_v3", "spotlight_pro", "unknown"])
async def test_battery_mixed_and_unknown_hardware_stay_cached_only_on_404(kind):
    reader, transport, session, device = mains_fixture([Response(status=404)], kind=kind)
    try:
        assert await reader.fetch(device) is None
        assert len(session.calls) == 1 and session.calls[0][0] == "GET"
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("video,battery", [(False, False), (True, True), (True, None), (1, 0)])
async def test_positive_kind_still_requires_explicit_sdk_video_and_no_battery(video, battery):
    reader, transport, session, device = mains_fixture([Response(status=404)])
    device.has_capability = lambda capability: {"video": video, "battery": battery}[capability]
    try:
        assert await reader.fetch(device) is None
        assert len(session.calls) == 1
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_revocation_after_cached_404_prevents_the_fresh_trigger(caplog):
    reader, transport, session, device = mains_fixture([Response(status=404)])
    permitted = True
    request = session.request

    async def revoke(*args, **kwargs):
        nonlocal permitted
        result = await request(*args, **kwargs)
        permitted = False
        return result

    session.request = revoke
    try:
        assert await reader.fetch(device, admission=lambda: permitted) is None
        assert len(session.calls) == 1
        assert diagnostic_records(caplog)[0]["reason"] == "authority_retired"
        assert not reader._tasks
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_cached_miss_fallback_whole_deadline_does_not_restart(caplog, monkeypatch):
    monkeypatch.setattr(snapshots, "SNAPSHOT_TOTAL_SECONDS", 0.05)
    waiting = Response(content=Content(wait=asyncio.Event()))
    reader, transport, session, device = mains_fixture([Response(status=404), waiting])
    request = session.request

    async def delayed(*args, **kwargs):
        if not session.calls:
            await asyncio.sleep(0.025)
        return await request(*args, **kwargs)

    session.request = delayed
    began = asyncio.get_running_loop().time()
    try:
        assert await reader.fetch(device) is None
        elapsed = asyncio.get_running_loop().time() - began
        assert 0.04 <= elapsed < 0.5
        assert len(session.calls) == 2 and waiting.closed and not reader._tasks
        assert diagnostic_records(caplog)[0]["reason"] == "timeout"
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_close_cancels_cached_miss_fallback_and_joins_its_original_owner():
    waiting = Response(content=Content(wait=asyncio.Event()))
    reader, transport, session, device = mains_fixture([Response(status=404), waiting])
    task = asyncio.create_task(reader.fetch(device))
    try:
        await asyncio.wait_for(waiting.content.entered.wait(), 1)
        assert len(reader._tasks) == 1  # Fallback does not acquire a second job.
        await reader.close()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert len(session.calls) == 2 and waiting.closed and not reader._tasks
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_revocation_during_fallback_body_never_returns_an_image(instant_snapshot_poll):
    responses = [Response(status=404), *fresh_responses()]
    waiting = responses[-1]
    waiting.content.wait = asyncio.Event()
    reader, transport, _session, device = mains_fixture(responses)
    permitted = True
    task = asyncio.create_task(reader.fetch(device, admission=lambda: permitted))
    try:
        await asyncio.wait_for(waiting.content.entered.wait(), 1)
        permitted = False
        waiting.content.wait.set()
        assert await task is None
        assert waiting.closed and not reader._tasks
    finally:
        waiting.content.wait.set()
        await asyncio.gather(task, return_exceptions=True)
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_cached_miss_fallback_metadata_retains_existing_byte_bound(monkeypatch):
    monkeypatch.setattr(snapshots, "MAX_TIMESTAMP_BYTES", 16)
    large = Response(b"x" * 100)
    reader, transport, session, device = mains_fixture([Response(status=404), large])
    try:
        assert await reader.fetch(device) is None
        assert large.content.position == 17 and large.closed
        assert len(session.calls) == 2 and not reader._tasks
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_invalid_fallback_image_reports_final_fresh_failure_only(
    caplog, instant_snapshot_poll
):
    reader, transport, session, device = mains_fixture(
        [Response(status=404), *fresh_responses(b"invalid-jpeg")]
    )
    try:
        assert await reader.fetch(device) is None
        assert len(session.calls) == 4
        records = diagnostic_records(caplog)
        assert len(records) == 1
        assert records[0]["phase"] == "fresh" and records[0]["reason"] == "invalid_jpeg"
        assert records[0]["http_status"] == "200" and records[0]["fresh_requested"] == "False"
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_missing_fresh_image_never_restarts_cached_miss_recovery(
    caplog, instant_snapshot_poll
):
    replies = fresh_responses()
    replies[-1] = Response(status=404)
    reader, transport, session, device = mains_fixture([Response(status=404), *replies])
    try:
        assert await reader.fetch(device) is None
        assert len(session.calls) == 4
        record = diagnostic_records(caplog)[0]
        assert record["phase"] == "fresh" and record["stage"] == "image"
        assert record["http_status"] == "404" and record["reason"] == "http_error"
        assert not reader._tasks
    finally:
        await reader.close()
        await transport.close()


@pytest.mark.asyncio
async def test_no_new_sdk_timestamp_ends_bounded_fallback_without_another_get(
    caplog, instant_snapshot_poll
):
    old = b'{"timestamps":[{"timestamp":0}]}'
    reader, transport, session, device = mains_fixture(
        [Response(status=404), Response(b"{}"), *[Response(old) for _ in range(5)]]
    )
    try:
        assert await reader.fetch(device) is None
        assert [method for method, _url, _options in session.calls] == [
            "GET",
            "POST",
            "POST",
            "POST",
            "POST",
            "POST",
            "POST",
        ]
        record = diagnostic_records(caplog)[0]
        assert record["phase"] == "fresh" and record["stage"] == "timestamps"
        assert record["http_status"] == "200" and record["reason"] == "source_empty"
        assert not reader._tasks
    finally:
        await reader.close()
        await transport.close()

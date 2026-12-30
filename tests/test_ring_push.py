import asyncio
import base64
import binascii
import json
import logging
from importlib.metadata import PackageNotFoundError
from types import SimpleNamespace

import pytest
import ring_doorbell.listen.eventlistener as sdk_listener
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from firebase_messaging import FcmPushClient, FcmPushClientConfig, FcmRegisterConfig
from firebase_messaging.fcmpushclient import FcmPushClientRunState
from firebase_messaging.proto.mcs_pb2 import DataMessageStanza
from http_ece import ECEException, encrypt
from ring_doorbell import RingEventListener, RingEventListenerConfig
from ring_doorbell.const import FCM_API_KEY, FCM_APP_ID, FCM_PROJECT_ID, FCM_RING_SENDER_ID
from ring_doorbell.listen.fcmclient import RingFcmPushClient

from halo_server.ring import push
from halo_server.ring.events import EventListener


def _base64(value):
    return base64.urlsafe_b64encode(value).decode("ascii")


def _public(key):
    return key.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
    )


@pytest.fixture
def encrypted():
    return _encrypted(b'{"fixture":"offline-only"}')


def _encrypted(plaintext):
    receiver = ec.generate_private_key(ec.SECP256R1())
    sender = ec.generate_private_key(ec.SECP256R1())
    salt, auth = bytes(range(16)), bytes(range(16, 32))
    credentials = {
        "keys": {
            "private": _base64(
                receiver.private_bytes(
                    serialization.Encoding.DER,
                    serialization.PrivateFormat.PKCS8,
                    serialization.NoEncryption(),
                )
            ).rstrip("="),
            "secret": _base64(auth).rstrip("="),
        },
        "gcm": {"app_id": "offline-fixture"},
    }
    ciphertext = encrypt(
        plaintext,
        salt=salt,
        private_key=sender,
        dh=_public(receiver),
        auth_secret=auth,
        version="aesgcm",
    )
    return SimpleNamespace(
        credentials=credentials,
        plaintext=plaintext,
        ciphertext=ciphertext,
        key=_base64(_public(sender)),
        salt=_base64(salt),
    )


@pytest.mark.parametrize("key_padding", [False, True])
@pytest.mark.parametrize("salt_padding", [False, True])
def test_decrypts_authenticated_payload_with_padded_or_unpadded_headers(
    encrypted, key_padding, salt_padding
):
    key = encrypted.key if key_padding else encrypted.key.rstrip("=")
    salt = encrypted.salt if salt_padding else encrypted.salt.rstrip("=")
    if not (key_padding and salt_padding):
        with pytest.raises(binascii.Error, match="Incorrect padding"):
            FcmPushClient._decrypt_raw_data(encrypted.credentials, key, salt, encrypted.ciphertext)
    assert (
        push._HaloFcmPushClient._decrypt_raw_data(
            encrypted.credentials, key, salt, encrypted.ciphertext
        )
        == encrypted.plaintext
    )


def _malformed_header(encrypted, name):
    key, salt = encrypted.key, encrypted.salt
    if name == "empty":
        return "", salt
    if name == "wrong_type":
        return key.encode("ascii"), salt
    if name == "non_ascii":
        return "é" + key[1:], salt
    if name == "whitespace":
        return " " + key[1:], salt
    if name == "alphabet":
        return "!" + key[1:], salt
    if name == "standard_alphabet":
        return "+" + key[1:], salt
    if name == "oversized":
        return key + "A", salt
    if name == "excess_padding":
        return key + "=", salt
    if name == "interior_padding":
        return key[:3] + "=" + key[4:], salt
    if name == "partial_padding":
        return key, salt[:-1]
    if name == "noncanonical_bits":
        alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
        unpadded = key.rstrip("=")
        last = alphabet[(alphabet.index(unpadded[-1]) & ~3) | 1]
        return unpadded[:-1] + last, salt
    if name == "key_length":
        return _base64(bytes(64)), salt
    if name == "salt_length":
        return key, _base64(bytes(15))
    if name == "point_prefix":
        return _base64(b"\x03" + bytes(64)), salt
    if name == "invalid_point":
        return _base64(b"\x04" + bytes(64)), salt
    raise AssertionError(name)


@pytest.mark.parametrize(
    "name",
    [
        "empty",
        "wrong_type",
        "non_ascii",
        "whitespace",
        "alphabet",
        "standard_alphabet",
        "oversized",
        "excess_padding",
        "interior_padding",
        "partial_padding",
        "noncanonical_bits",
        "key_length",
        "salt_length",
        "point_prefix",
        "invalid_point",
    ],
)
def test_rejects_malformed_headers_without_retaining_the_value(encrypted, name):
    key, salt = _malformed_header(encrypted, name)
    with pytest.raises(push._InvalidPushHeader, match="^invalid-push-header$"):
        push._HaloFcmPushClient._decrypt_raw_data(
            encrypted.credentials, key, salt, encrypted.ciphertext
        )


@pytest.mark.parametrize("failure", ["ciphertext", "key", "salt", "empty"])
def test_cryptographic_verification_still_rejects_invalid_payloads(encrypted, failure):
    key, salt, ciphertext = encrypted.key, encrypted.salt, encrypted.ciphertext
    if failure == "ciphertext":
        ciphertext = ciphertext[:-1] + bytes([ciphertext[-1] ^ 1])
    elif failure == "key":
        key = _base64(_public(ec.generate_private_key(ec.SECP256R1())))
    elif failure == "salt":
        salt = _base64(bytes(reversed(range(16))))
    else:
        ciphertext = b""
    with pytest.raises(ECEException):
        push._HaloFcmPushClient._decrypt_raw_data(encrypted.credentials, key, salt, ciphertext)


def _stanza(encrypted, *, identifier="fixture", key=None):
    message = DataMessageStanza(persistent_id=identifier, raw_data=encrypted.ciphertext)
    message.app_data.add(key="crypto-key", value="dh=" + (encrypted.key if key is None else key))
    message.app_data.add(key="encryption", value="salt=" + encrypted.salt.rstrip("="))
    message.app_data.add(key="subtype", value="offline-fixture")
    return message


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("key", "salt"),
    [
        ("dh={key};keyid=one", "salt={salt};rs=4096"),
        ('keyid="one"; DH = "{key}"', 'rs=4096; Salt="{salt}"'),
        ("p256ecdsa=extra, keyid=one; dh={key}", "keyid=one; salt={salt}; rs=4096"),
    ],
)
async def test_named_push_headers_reach_sdk_callback_without_mutating_stanza(encrypted, key, salt):
    receiver = push.create_ring_event_listener(
        _ring(), encrypted.credentials, None, config=RingEventListenerConfig.default_config()
    )._create_receiver()
    delivered, acknowledged = [], []
    receiver.callback = lambda data, *args: delivered.append(data)

    async def acknowledge(identifier):
        acknowledged.append(identifier)

    receiver._send_selective_ack = acknowledge
    message = _stanza(encrypted)
    message.app_data[0].value = key.format(key=encrypted.key.rstrip("="))
    message.app_data[1].value = salt.format(salt=encrypted.salt)
    before = message.SerializePartialToString()
    await receiver._handle_message(message)
    assert message.SerializePartialToString() == before
    assert delivered == [{"fixture": "offline-only"}]
    assert acknowledged == ["fixture"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "problem",
    ["missing", "duplicate", "duplicate-salt", "duplicate-dh", "quote", "corrupt", "subtype"],
)
async def test_bad_push_is_acknowledged_and_next_delivers(encrypted, problem, caplog):
    receiver = push.create_ring_event_listener(
        _ring(), encrypted.credentials, None, config=RingEventListenerConfig.default_config()
    )._create_receiver()
    delivered, acknowledged = [], []
    receiver.callback = lambda data, *args: delivered.append(data)

    async def acknowledge(identifier):
        acknowledged.append(identifier)

    receiver._send_selective_ack = acknowledge
    bad = _stanza(encrypted, identifier="private-id")
    if problem == "missing":
        del bad.app_data[1]
    elif problem == "duplicate":
        bad.app_data.add(key="crypto-key", value="dh=" + encrypted.key)
    elif problem == "duplicate-salt":
        bad.app_data[1].value += ";SALT=" + encrypted.salt
    elif problem == "duplicate-dh":
        bad.app_data[0].value += ", DH=" + encrypted.key
    elif problem == "quote":
        bad.app_data[0].value += ';keyid="private-id'
    elif problem == "corrupt":
        bad.raw_data = encrypted.ciphertext[:-1]
    elif problem == "subtype":
        bad.app_data[2].value = "private-id"
    await receiver._handle_message(bad)
    assert delivered == []
    await receiver._handle_message(_stanza(encrypted))
    assert delivered == [{"fixture": "offline-only"}]
    assert acknowledged == ["private-id", "fixture"]
    assert "private-id" not in caplog.text
    assert encrypted.salt not in caplog.text
    assert encrypted.key not in caplog.text


@pytest.mark.asyncio
async def test_malformed_headers_drop_with_bounded_warning_and_next_message_delivers(
    encrypted, caplog
):
    delivered, acknowledged = [], []
    config = FcmPushClientConfig(log_warn_limit=2)
    receiver = push._HaloFcmPushClient(
        lambda data, *args: delivered.append(data),
        FcmRegisterConfig("fixture-project", "fixture-app", "fixture-key", "fixture-sender"),
        encrypted.credentials,
        config=config,
    )
    receiver.run_state = FcmPushClientRunState.STARTED

    async def acknowledge(identifier):
        acknowledged.append(identifier)

    receiver._send_selective_ack = acknowledge
    with caplog.at_level(logging.WARNING):
        for index in range(4):
            await receiver._handle_message(
                _stanza(encrypted, identifier=f"invalid-{index}", key="!private-header")
            )
        assert delivered == []
        await receiver._handle_message(
            _stanza(encrypted, identifier="valid", key=encrypted.key.rstrip("="))
        )
    assert delivered == [{"fixture": "offline-only"}]
    assert receiver.run_state is FcmPushClientRunState.STARTED
    assert receiver.persistent_ids == ["invalid-0", "invalid-1", "invalid-2", "invalid-3", "valid"]
    assert acknowledged == receiver.persistent_ids
    assert [record.getMessage() for record in caplog.records] == [
        "Ignoring malformed Ring push encryption header"
    ] * 2


def _ring():
    return SimpleNamespace(
        auth=SimpleNamespace(get_device_model=lambda: "offline-fixture", session=object())
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy", [True, False])
@pytest.mark.parametrize("kind", ["motion", "ding"])
async def test_encrypted_push_through_sdk_parser_to_content_free_diagnostics(legacy, kind, caplog):
    from ring_doorbell import const

    ding = {"created_at": "2026-01-02T00:00:00Z", "id": 100, "subtype": "active"}
    if legacy:
        legacy_data = {
            "ding": dict(ding, doorbot_id=12, device_kind="fixture", device_name="private"),
            "action": const.PUSH_ACTION_MOTION if kind == "motion" else const.PUSH_ACTION_DING,
            "subtype": "active",
        }
        data = {"gcmData": json.dumps(legacy_data)}
    else:
        category = (
            const.PUSH_NOTIFICATION_MOTION if kind == "motion" else const.PUSH_NOTIFICATION_DING
        )
        data = {
            "android_config": json.dumps({"category": category}),
            "data": json.dumps({"device": {"id": 12, "name": "private"}, "event": {"ding": ding}}),
        }
    delivered, acknowledged = [], []
    listener = EventListener(SimpleNamespace(), delivered.append)
    envelope = _encrypted(json.dumps({"data": data}).encode())
    sdk = push.create_ring_event_listener(
        _ring(),
        envelope.credentials,
        None,
        config=RingEventListenerConfig.default_config(),
        health=listener._health,
    )
    sdk.add_notification_callback(listener._emit)
    receiver = sdk._create_receiver()

    async def acknowledge(identifier):
        acknowledged.append(identifier)

    receiver._send_selective_ack = acknowledge
    with caplog.at_level(logging.DEBUG):
        await receiver._handle_message(_stanza(envelope, identifier="private-id", key="invalid"))
        corrupt = _stanza(envelope, identifier="private-other")
        corrupt.raw_data = envelope.ciphertext[:-1]
        await receiver._handle_message(corrupt)
        sdk._on_notification({"data": {"gcmData": "private-json"}}, "private-id")
        sdk._on_notification({"data": {}}, "private-id")
        valid = _stanza(envelope)
        valid.app_data[0].value += ";keyid=one"
        valid.app_data[1].value += ";rs=4096"
        await receiver._handle_message(valid)
    assert acknowledged == ["private-id", "private-other", "fixture"]
    assert [event.type.value for event in delivered] == [
        "motion" if kind == "motion" else "doorbell"
    ]
    snapshot = listener.diagnostics()
    assert snapshot["messages"] == 3
    assert snapshot["header_rejected"] == snapshot["payload_rejected"] == 1
    assert snapshot["callbacks"] == 3
    assert snapshot["parse_rejected"] == 2
    assert snapshot["parsed"] == 1
    assert snapshot["last_callback_age_seconds"] == 0
    assert "private" not in caplog.text
    assert "private" not in json.dumps(snapshot)
    snapshot.clear()
    assert listener.diagnostics()["messages"] == 3


@pytest.mark.asyncio
async def test_sdk_resets_cannot_loop_or_leave_tasks_running(monkeypatch):
    resets = []

    async def reset(_self):
        resets.append(True)

    monkeypatch.setattr(FcmPushClient, "_reset", reset)
    receiver = push.create_ring_event_listener(
        _ring(), None, None, config=RingEventListenerConfig.default_config()
    )._create_receiver()
    await receiver.stop()  # Even a failed check-in must be safe to retire.
    receiver.do_listen = True
    receiver.tasks = [asyncio.create_task(asyncio.Event().wait())]
    for _ in range(10):
        await receiver._reset()
    await receiver.stop()
    assert len(resets) == receiver.health.snapshot()["transport_resets"] == 3
    assert not receiver.do_listen
    assert all(task.cancelled() for task in receiver.tasks)


def test_factory_installs_only_its_receiver_with_exact_sdk_inputs():
    ring = _ring()
    credentials = {"fixture": "credentials"}
    updates = []
    config = RingEventListenerConfig.default_config()
    listener = push.create_ring_event_listener(ring, credentials, updates.append, config=config)
    second = push.create_ring_event_listener(ring, None, None, config=config)
    original = RingEventListener(ring, credentials, config=config)
    receiver = listener._create_receiver()
    assert isinstance(listener, RingEventListener)
    assert isinstance(receiver, push._HaloFcmPushClient)
    assert receiver is not second._create_receiver()
    assert original._receiver is None
    assert sdk_listener.RingFcmPushClient is RingFcmPushClient
    assert receiver.callback == listener._on_notification
    assert receiver.credentials is credentials
    assert receiver.credentials_updated_callback == listener._credentials_updated_cb
    assert receiver.config is config
    assert receiver._http_client_session is ring.auth.session
    assert receiver.fcm_config == FcmRegisterConfig(
        FCM_PROJECT_ID, FCM_APP_ID, FCM_API_KEY, FCM_RING_SENDER_ID
    )
    updated = {"fixture": "updated"}
    receiver.credentials_updated_callback(updated)
    assert listener._credentials is updated
    assert updates == [updated]
    assert second._credentials is None


@pytest.mark.asyncio
async def test_sdk_start_and_stop_use_only_the_listener_receiver(monkeypatch):
    ring = _ring()
    ring._add_event_to_dings_data = lambda event: None
    updates, calls = [], []
    listener = push.create_ring_event_listener(
        ring, None, updates.append, config=RingEventListenerConfig.default_config()
    )
    assert listener._receiver is None
    create = listener._create_receiver
    updated = {"fixture": "updated"}

    async def checkin():
        calls.append("checkin")
        listener._receiver.credentials_updated_callback(updated)
        return "offline-fixture-token"

    async def subscribe(token):
        assert token == "offline-fixture-token"
        calls.append("subscribe")
        listener.subscribed = True

    async def start():
        calls.append("start")

    async def stop():
        calls.append("stop")

    async def refresh():
        await asyncio.Event().wait()

    def unexpected_receiver(*args, **kwargs):
        raise AssertionError("SDK bypassed listener receiver factory")

    def create_once():
        calls.append("create")
        receiver = create()
        receiver.checkin_or_register = checkin
        receiver.start = start
        receiver.is_started = lambda: True
        receiver.stop = stop
        return receiver

    monkeypatch.setattr(sdk_listener, "RingFcmPushClient", unexpected_receiver)
    monkeypatch.setattr(listener, "_create_receiver", create_once)
    monkeypatch.setattr(listener, "add_subscription_to_ring", subscribe)
    monkeypatch.setattr(listener, "_renew_periodically", refresh)
    assert await listener.start()
    refresh_task = listener.session_refresh_task
    receiver = listener._receiver
    assert isinstance(receiver, push._HaloFcmPushClient)
    assert receiver._http_client_session is ring.auth.session
    assert listener._credentials is updated
    assert updates == [updated]
    await listener.stop()
    await asyncio.sleep(0)
    assert calls == ["create", "checkin", "subscribe", "start", "stop"]
    assert listener._receiver is None
    assert not listener.started
    assert listener._callbacks == {}
    assert listener.session_refresh_task is None
    assert refresh_task.cancelled()


@pytest.mark.parametrize("unsupported", ["ring-doorbell", "firebase-messaging", "missing"])
def test_factory_version_gate_precedes_private_contract_access(monkeypatch, unsupported):
    def installed(name):
        if unsupported == "missing":
            raise PackageNotFoundError(name)
        if name == unsupported:
            return "999.0"
        return {"ring-doorbell": "0.11.2", "firebase-messaging": "0.4.5"}[name]

    monkeypatch.setattr(push, "version", installed)
    with pytest.raises(push.RingPushCompatibilityError, match="^unsupported-ring-push-contract$"):
        push.create_ring_event_listener(object(), None, None, config=object())


def test_unidentified_new_push_is_rejected_without_sdk_payload_log(caplog):
    from ring_doorbell import const

    listener = push.create_ring_event_listener(
        _ring(), None, None, config=RingEventListenerConfig.default_config()
    )
    ding = {"created_at": "2026-01-02T00:00:00Z", "subtype": "active"}
    event = {"ding": ding}
    payload = {"device": {"id": 12, "name": "private-fixture"}, "event": event}
    data = {"android_config": json.dumps({"category": const.PUSH_NOTIFICATION_MOTION})}
    delivered = []
    listener.add_notification_callback(delivered.append)
    with caplog.at_level(logging.DEBUG):
        data["data"] = json.dumps(payload)
        listener._on_notification({"data": data}, "private-message")
        event["eventito"] = {"timestamp": 42}
        data["data"] = json.dumps(payload)
        listener._on_notification({"data": data}, "private-message")
    assert "private" not in caplog.text
    assert [received.id for received in delivered] == [42]
    assert listener.health.snapshot()["parse_rejected"] == 1

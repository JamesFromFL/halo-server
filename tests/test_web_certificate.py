"""Aging the HTTPS certificate must warn owners without changing the trusted identity."""

import json
from datetime import UTC, datetime, timedelta

import pytest

from halo_server import cli
from halo_server.diagnostics import local_doctor
from halo_server.paths import ServerPaths
from halo_server.web import settings

RENEW = "halo-server web configure --renew-certificate"


@pytest.fixture
def configured(tmp_path, monkeypatch):
    class Clock(datetime):
        current = datetime(2026, 1, 1, tzinfo=UTC)

        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz)

    monkeypatch.setattr(settings, "datetime", Clock)
    paths = ServerPaths(tmp_path / "state", tmp_path / "runtime")
    paths.prepare()
    access = settings.configure(
        paths, host="0.0.0.0", port=19443, canonical_host="fixture.local", allow_lan=True
    )
    return paths, Clock, access


@pytest.mark.parametrize(
    ("days", "expected", "code"),
    [
        (334, "pass", "valid"),
        (335, "warn", "expiring"),
        (336, "warn", "expiring"),
        (364, "warn", "expiring"),
        (365, "fail", "expired"),
        (366, "fail", "expired"),
    ],
)
async def test_certificate_age_in_access_and_doctor(configured, capsys, days, expected, code):
    paths, clock, original = configured
    saved = settings.SettingsStore(paths).load()
    clock.current += timedelta(days=days)
    args = ["web", "--state-directory", str(paths.state_directory), "access"]
    if expected == "fail":
        assert cli.main(args) == 1
        assert RENEW in capsys.readouterr().err
        with pytest.raises(settings.WebSettingsError, match=RENEW):
            settings.tls_context(paths, saved)
    else:
        assert cli.main(args) == 0
        access = json.loads(capsys.readouterr().out)
        assert access["certificate_fingerprint"] == original["certificate_fingerprint"]
        assert access["certificate"]["status"] == expected
        assert access["certificate"]["code"] == code
        assert (access["certificate"].get("renewal_command") == RENEW) == (expected == "warn")
        assert settings.tls_context(paths, saved)
    report = await local_doctor(paths)
    (check,) = [item for item in report["checks"] if item["name"] == "web-certificate"]
    assert (check["status"], check["code"]) == (expected, code)
    assert (check.get("renewal_command") == RENEW) == (expected != "pass")
    assert saved.canonical_host not in json.dumps(report)
    assert original["certificate_fingerprint"] not in json.dumps(report)
    assert settings.SettingsStore(paths).load() == saved
    assert len(list(settings.web_directory(paths).glob("tls-*.pem"))) == 1


def test_explicit_renewal_preserves_saved_lan_and_port(configured, capsys):
    paths, clock, original = configured
    clock.current += timedelta(days=366)
    assert (
        cli.main(
            [
                "web",
                "--state-directory",
                str(paths.state_directory),
                "configure",
                "--renew-certificate",
            ]
        )
        == 0
    )
    renewed = json.loads(capsys.readouterr().out)
    assert renewed["canonical_url"] == original["canonical_url"]
    assert renewed["host"] == original["host"] and renewed["lan_enabled"]
    assert renewed["certificate_fingerprint"] != original["certificate_fingerprint"]
    assert renewed["certificate"]["code"] == "valid"


async def test_certificate_doctor_does_not_initialize_web_or_load_key(configured, monkeypatch):
    paths, _, _ = configured

    def forbidden(*args, **kwargs):
        pytest.fail("doctor must not deserialize a private key")

    monkeypatch.setattr(settings.serialization, "load_pem_private_key", forbidden)
    directory = settings.web_directory(paths)
    before = set(directory.iterdir())
    report = await local_doctor(paths)
    assert any(c["name"] == "web-certificate" and c["code"] == "valid" for c in report["checks"])
    assert set(directory.iterdir()) == before
    empty = ServerPaths(paths.state_directory / "new", paths.runtime_directory)
    empty.prepare()
    report = await local_doctor(empty)
    assert all(c["name"] != "web-certificate" for c in report["checks"])
    assert not settings.web_directory(empty).exists()

"""Verify browser acceptance coverage without launching browsers in pytest."""

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

import halo_server

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/check_web_suite.py"
spec = importlib.util.spec_from_file_location("check_web_suite", SCRIPT)
suite = importlib.util.module_from_spec(spec)
spec.loader.exec_module(suite)


@pytest.mark.parametrize("installed,browser", [(False, "chromium"), (True, "firefox")])
def test_suite_covers_every_driver_and_smoke_script_once(tmp_path, monkeypatch, installed, browser):
    monkeypatch.chdir(tmp_path)
    package = tmp_path / "wheel/halo_server" if installed else ROOT / "src/halo_server"
    monkeypatch.setattr(halo_server, "__file__", str(package / "__init__.py"))
    monkeypatch.setenv("PLAYWRIGHT_BROWSERS_PATH", str(tmp_path / "browsers"))
    monkeypatch.setenv("HALO_STATIC_ROOT", "wrong-bundle")
    monkeypatch.setenv("HALO_LIGHT_KIND", "group")
    monkeypatch.setenv("HALO_TEST_URL", "stale-fixture")
    calls = []

    def run(command, *, cwd, env, timeout, check):
        assert cwd == ROOT
        assert check is True and 0 < timeout <= 420
        assert env["PLAYWRIGHT_BROWSERS_PATH"] == str(tmp_path / "browsers")
        assert env["HALO_BROWSER"] == browser
        assert env["HALO_STATIC_ROOT"] == str(package / "web/static")
        assert "HALO_TEST_URL" not in env and "HALO_LIGHT_KIND" not in env
        directory = Path(env["HALO_BROWSER_OUTPUT"])
        assert directory.parent == tmp_path / "evidence" / browser and directory.is_dir()
        script = ROOT / command[1]
        assert script.is_file()
        if script.suffix == ".py":
            assert command[0] == sys.executable
            assert command[2:] == ["--output", str(directory)] + (
                ["--installed"] if installed else []
            )
        else:
            assert command == ["node", f"web-ui/scripts/{directory.name}-smoke.mjs"]
            if directory.name == "group":
                assert "import('./light-smoke.mjs')" in script.read_text()
            else:
                assert "HALO_STATIC_ROOT" in script.read_text()
        calls.append((script, directory))

    monkeypatch.setattr(suite.subprocess, "run", run)
    arguments = ["--output", "evidence"]
    if installed:
        arguments += ["--installed", "--browser", browser]
    suite.main(arguments)

    assert len(calls) == len({directory for _, directory in calls}) == 13
    assert calls[0][0].name == "check_web_browser.py"
    drivers = {path for path, _ in calls if path.suffix == ".py"}
    assert drivers == set((ROOT / "scripts").glob("check_web*browser.py"))
    scripts = [path for path, _ in calls if path.suffix == ".mjs"]
    for wrapper, cases in {
        "check_web_browser.py": ("browser", "shell"),
        "check_web_pairing_browser.py": ("pairing",),
        "check_web_upgrade_browser.py": ("upgrade",),
    }.items():
        for case in cases:
            name = f"{case}-smoke.mjs"
            assert name in (ROOT / "scripts" / wrapper).read_text()
            scripts.append(ROOT / "web-ui/scripts" / name)
    assert sorted(scripts) == sorted((ROOT / "web-ui/scripts").glob("*-smoke.mjs"))


@pytest.mark.parametrize("failure", ["nonzero", "timeout"])
def test_suite_stops_at_first_failed_case_without_retry(tmp_path, monkeypatch, failure):
    calls = []

    def run(command, *, timeout, check, **kwargs):
        calls.append(command[1])
        assert check is True
        if command[1].endswith("check_web_upgrade_browser.py"):
            if failure == "timeout":
                raise subprocess.TimeoutExpired(command, timeout)
            raise subprocess.CalledProcessError(9, command)

    monkeypatch.setattr(suite.subprocess, "run", run)
    message = "timed out" if failure == "timeout" else "failed with exit status 9"
    with pytest.raises(SystemExit, match=f"firefox/upgrade {message}"):
        suite.main(["--browser", "firefox", "--output", str(tmp_path)])
    assert len(calls) == 3
    assert calls[-1] == "scripts/check_web_upgrade_browser.py"


def test_suite_rejects_checkout_in_installed_mode_and_invalid_destinations(tmp_path, monkeypatch):
    monkeypatch.setattr(halo_server, "__file__", str(ROOT / "src/halo_server/__init__.py"))
    monkeypatch.setattr(suite.subprocess, "run", lambda *a, **kw: pytest.fail("unexpected child"))
    with pytest.raises(SystemExit, match="built wheel"):
        suite.main(["--installed", "--output", str(tmp_path)])
    with pytest.raises(SystemExit) as exc:
        suite.main(["--browser", "unknown", "--output", str(tmp_path)])
    assert exc.value.code == 2
    for folder in ("web-ui", "src/halo_server/web/static"):
        with pytest.raises(SystemExit) as exc:
            suite.main(["--output", str(ROOT / folder)])
        assert exc.value.code == 2


def test_push_and_pr_ci_exercise_both_installed_browser_suites():
    workflow = (ROOT / ".github/workflows/ci.yml").read_text()
    assert "playwright install --with-deps chromium firefox" in workflow
    for engine in ("chromium", "firefox"):
        assert (
            f"scripts/check_web_suite.py --installed --browser {engine} --output browser-evidence"
            in workflow
        )

"""Run the synthetic HTTPS and standalone browser checks in one Playwright engine."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# The console driver validates the bundle before any standalone fixture runs.
# It also runs the shell regression against the same temporary HTTPS server.
HTTPS = {
    "browser": ("check_web_browser.py", 420),
    "pairing": ("check_web_pairing_browser.py", 210),
    "upgrade": ("check_web_upgrade_browser.py", 120),
}
STANDALONE = (
    "pages",
    "noncamera",
    "camera-light",
    "privacy",
    "alarm",
    "bridge-homekit",
    "chime",
    "group",
    "keypad",
    "light",
)


def _static_root(installed: bool) -> Path:
    if installed:
        import halo_server

        package = Path(halo_server.__file__).resolve().parent
        if package.is_relative_to(ROOT / "src"):
            raise SystemExit("--installed requires the built wheel, but imported the checkout")
    else:
        package = ROOT / "src/halo_server"
    return package / "web/static"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--installed", action="store_true", help="Exercise the installed wheel")
    parser.add_argument(
        "--output", type=Path, required=True, help="Evidence root, grouped by engine"
    )
    parser.add_argument("--browser", choices=("chromium", "firefox"), default="chromium")
    args = parser.parse_args(argv)
    output = args.output.resolve() / args.browser
    static = _static_root(args.installed)
    if output.is_relative_to(ROOT / "web-ui") or output.is_relative_to(static):
        parser.error("Keep browser evidence outside web-ui and the served bundle")

    # Keep the pinned Playwright cache and toolchain. Only the HTTPS drivers
    # may supply test URLs and credentials. The group fixture sets its own mode.
    environment = {k: v for k, v in os.environ.items() if not k.startswith("HALO_")}
    environment.update(HALO_BROWSER=args.browser, HALO_STATIC_ROOT=str(static))
    for case in (*HTTPS, *STANDALONE):
        folder = output / case
        folder.mkdir(parents=True, exist_ok=True)
        if case in HTTPS:
            script, timeout = HTTPS[case]
            command = [sys.executable, f"scripts/{script}", "--output", str(folder)]
            if args.installed:
                command.append("--installed")
        else:
            timeout = 180
            command = ["node", f"web-ui/scripts/{case}-smoke.mjs"]
        label = f"{args.browser}/{case}"
        print(f"Running {label}", flush=True)
        try:
            subprocess.run(
                command,
                cwd=ROOT,
                env=environment | {"HALO_BROWSER_OUTPUT": str(folder)},
                timeout=timeout,
                check=True,
            )
        except subprocess.TimeoutExpired as error:
            raise SystemExit(f"{label} timed out after {timeout}s") from error
        except subprocess.CalledProcessError as error:
            raise SystemExit(f"{label} failed with exit status {error.returncode}") from error


if __name__ == "__main__":
    main()

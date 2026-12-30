"""Partition the Python suite and verify the identity and outcome of every collected case."""

from __future__ import annotations

import argparse
import json
import re
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path, PurePosixPath

GROUPS = ("group-1", "group-2", "group-3", "group-4")
MAX_NODEID_BYTES = 512


def group_for_file(filename: str) -> str:
    path = PurePosixPath(filename)
    match = re.fullmatch(r"test_([a-z]).*\.py", path.name)
    if not match or path.is_absolute() or ".." in path.parts or path.parts[0] != "tests":
        raise ValueError(f"Unrecognized collected test file: {filename}")
    letter = match[1]
    if path.parts[:2] == ("tests", "hub") or letter <= "g":
        return GROUPS[0]
    # The end-to-end recording cases take about 75 seconds. Run them with
    # the smaller media group to keep both under the five-minute deadline.
    if filename == "tests/test_homekit_recording_s12_composed.py":
        return GROUPS[2]
    if letter == "h":
        return GROUPS[1]
    if letter <= "q":
        return GROUPS[2]
    return GROUPS[3]


def partition(items: list[tuple[str, str]]) -> dict:
    groups = {name: {"files": [], "nodeids": []} for name in GROUPS}
    seen = set()
    for nodeid, filename in items:
        if len(nodeid.encode()) > MAX_NODEID_BYTES:
            raise ValueError(
                f"Case ID in {filename} exceeds {MAX_NODEID_BYTES} bytes. "
                "Supply a short explicit pytest.param ID."
            )
        if nodeid in seen or nodeid.partition("::")[0] != filename:
            raise ValueError(f"Duplicate or inconsistent collected case: {nodeid}")
        seen.add(nodeid)
        group = groups[group_for_file(filename)]
        if filename not in group["files"]:
            group["files"].append(filename)
        group["nodeids"].append(nodeid)
    flattened = [nodeid for group in groups.values() for nodeid in group["nodeids"]]
    if len(flattened) != len(items) or set(flattened) != seen:
        raise ValueError("Test groups do not cover the collected suite exactly")
    if any(not group["nodeids"] for group in groups.values()):
        raise ValueError("Every CI test group must contain collected cases")
    return {"schema": 1, "case_count": len(items), "groups": groups}


def collect(output: Path) -> None:
    import pytest

    class Collector:
        def __init__(self):
            self.items: list[tuple[str, str]] = []

        def pytest_collection_finish(self, session):
            root = session.config.rootpath
            self.items = [
                (item.nodeid, item.path.relative_to(root).as_posix()) for item in session.items
            ]

    collector = Collector()
    result = pytest.main(
        [
            "--collect-only",
            "-qqq",
            "-p",
            "pytest_asyncio.plugin",
            "-p",
            "no:cacheprovider",
        ],
        plugins=[collector],
    )
    if result:
        raise SystemExit(result)
    manifest = partition(collector.items)
    output.mkdir(parents=True, exist_ok=True)
    for name, group in manifest["groups"].items():
        (output / f"{name}.txt").write_text("\n".join(group["files"]) + "\n")
        print(f"{name}: {len(group['files'])} files, {len(group['nodeids'])} cases")
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")


class Evidence:
    """Preserve raw pytest IDs on the corresponding JUnit result, even for setup skips."""

    def __init__(self):
        self.warnings = Counter()

    def pytest_collection_modifyitems(self, items):
        for item in items:
            # The JUnit classname/name pair loses separators. JSON also protects
            # parameter IDs containing control characters from XML normalization.
            item.user_properties.append(("halo_nodeid", json.dumps(item.nodeid)))

    def pytest_warning_recorded(self, warning_message):
        path = Path(warning_message.filename)
        package = next(
            (part for part in path.parts if part in {"site-packages", "dist-packages"}), None
        )
        source = "dependency" if package else "other"
        location = Path(*path.parts[path.parts.index(package) + 1 :]) if package else path.name
        self.warnings[
            source, str(location), warning_message.lineno, warning_message.category.__name__
        ] += 1

    def write_warnings(self, path):
        rows = [
            {"source": source, "file": filename, "line": line, "category": category, "count": count}
            for (source, filename, line, category), count in sorted(self.warnings.items())
        ]
        path.write_text(json.dumps(rows, indent=2) + "\n")


def run(output: Path, name: str) -> int:
    import pytest

    evidence = Evidence()
    result = pytest.main(
        [
            f"@{output / name}.txt",
            "-q",
            "-x",
            "-o",
            "faulthandler_timeout=60",
            "-p",
            "pytest_asyncio.plugin",
            "-p",
            "no:cacheprovider",
            f"--junitxml={output / name}.xml",
        ],
        plugins=[evidence],
    )
    evidence.write_warnings(output / f"{name}.warnings.json")
    return int(result)


def _case_id(case: ET.Element) -> str:
    properties = case.findall("./properties/property[@name='halo_nodeid']")
    if len(properties) != 1:
        raise ValueError("Each JUnit case needs one halo_nodeid. Use ci_test_groups.py run")
    nodeid = json.loads(properties[0].get("value", ""))
    if not isinstance(nodeid, str) or not nodeid:
        raise ValueError("Invalid JUnit test ID")
    return nodeid


def _examples(counts: Counter) -> str:
    return (
        ", ".join(f"{count} × {nodeid[:200]}" for nodeid, count in counts.most_common(3)) or "none"
    )


def verify(output: Path) -> None:
    manifest = json.loads((output / "manifest.json").read_text())
    items = [
        (nodeid, nodeid.partition("::")[0])
        for group in manifest["groups"].values()
        for nodeid in group["nodeids"]
    ]
    if manifest != partition(items):
        raise ValueError("Collected test manifest is inconsistent")
    total = 0
    skips = []
    for name, group in manifest["groups"].items():
        expected = len(group["nodeids"])
        paths = (output / f"{name}.txt").read_text().splitlines()
        if paths != group["files"]:
            raise ValueError(f"{name} file selection changed after collection")
        root = ET.parse(output / f"{name}.xml").getroot()
        suites = [root] if root.tag == "testsuite" else list(root)
        if root.tag not in {"testsuite", "testsuites"} or len(suites) != 1:
            raise ValueError(f"{name} has an unexpected JUnit report structure")
        suite = suites[0]
        cases = suite.findall("testcase")
        if suite.tag != "testsuite" or int(suite.get("tests", "-1")) != expected:
            raise ValueError(f"{name} did not report all {expected} collected cases")
        if len(cases) != expected:
            raise ValueError(f"{name} JUnit case count does not match collection")
        if int(suite.get("errors", "0")) or int(suite.get("failures", "0")):
            raise ValueError(f"{name} contains test errors or failures")
        if any(
            case.find("error") is not None or case.find("failure") is not None for case in cases
        ):
            raise ValueError(f"{name} contains a failed test case")
        ids = [_case_id(case) for case in cases]
        collected, reported = Counter(group["nodeids"]), Counter(ids)
        if collected != reported:
            raise ValueError(
                f"{name} test IDs differ. Missing {_examples(collected - reported)}. "
                f"Unexpected or repeated {_examples(reported - collected)}"
            )
        skipped = 0
        for nodeid, case in zip(ids, cases, strict=True):
            skip = case.find("skipped")
            if skip is not None:
                skipped += 1
                skips.append((nodeid, skip.get("message") or skip.text or "no reason given"))
        if int(suite.get("skipped", "0")) != skipped:
            raise ValueError(f"{name} skipped count disagrees with JUnit case outcomes")
        print(f"{name} verified {expected - skipped} passed, {skipped} skipped")
        total += expected
    if total != manifest["case_count"]:
        raise ValueError("Executed case count does not match the collected suite")
    if skips:
        for nodeid, reason in skips:
            print(f"SKIPPED {nodeid} ({reason})")
        raise ValueError(f"{len(skips)} of {total} collected cases were skipped")
    print(f"Verified all {total} collected cases across {len(GROUPS)} test groups")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("collect", "run", "verify"))
    parser.add_argument("--group", choices=GROUPS)
    parser.add_argument("--output-dir", type=Path, default=Path("test-evidence"))
    args = parser.parse_args()
    if (args.command == "run") != bool(args.group):
        parser.error("--group is required for run and only valid with run")
    try:
        if args.command == "run":
            raise SystemExit(run(args.output_dir, args.group))
        {"collect": collect, "verify": verify}[args.command](args.output_dir)
    except (KeyError, OSError, TypeError, ValueError, ET.ParseError) as error:
        parser.exit(1, f"CI test coverage check failed: {error}\n")


if __name__ == "__main__":
    main()

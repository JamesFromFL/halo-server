import copy
import importlib.util
import json
import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parents[1] / "scripts" / "ci_test_groups.py"
spec = importlib.util.spec_from_file_location("ci_test_groups", SCRIPT)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

ITEMS = [
    ("tests/hub/test_hub.py::test_one", "tests/hub/test_hub.py"),
    ("tests/test_account.py::test_one", "tests/test_account.py"),
    ("tests/test_homekit.py::test_one", "tests/test_homekit.py"),
    ("tests/test_media.py::test_one", "tests/test_media.py"),
    ("tests/test_web.py::test_one", "tests/test_web.py"),
]


@pytest.fixture
def reports(tmp_path):
    manifest = module.partition(ITEMS)
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    for name, group in manifest["groups"].items():
        (tmp_path / f"{name}.txt").write_text("\n".join(group["files"]) + "\n")
        root = ET.Element("testsuites")
        suite = ET.SubElement(
            root,
            "testsuite",
            tests=str(len(group["nodeids"])),
            errors="0",
            failures="0",
            skipped="0",
        )
        for nodeid in group["nodeids"]:
            case = ET.SubElement(suite, "testcase", name=nodeid)
            ET.SubElement(
                ET.SubElement(case, "properties"),
                "property",
                name="halo_nodeid",
                value=json.dumps(nodeid),
            )
        ET.ElementTree(root).write(tmp_path / f"{name}.xml")
    return tmp_path


def test_valid_partition_is_disjoint_exhaustive_and_includes_hub():
    manifest = module.partition(ITEMS)
    assert manifest["case_count"] == 5
    assert [len(g["nodeids"]) for g in manifest["groups"].values()] == [2, 1, 1, 1]
    assert manifest["groups"]["group-1"]["files"][0] == "tests/hub/test_hub.py"


def test_recording_integration_cases_run_once_in_the_media_group():
    recording = "tests/test_homekit_recording_s12_composed.py"
    cases = [(f"{recording}::test_{index}", recording) for index in range(2)]
    manifest = module.partition(ITEMS + cases)
    groups = manifest["groups"]
    assert groups["group-2"]["files"] == ["tests/test_homekit.py"]
    assert groups["group-3"]["files"].count(recording) == 1
    assert groups["group-3"]["nodeids"][-2:] == [node for node, _ in cases]
    assert manifest["case_count"] == len(ITEMS) + len(cases)


@pytest.mark.parametrize(
    "path",
    [
        "",
        "tests/other_test.py",
        "tests/test_Upper.py",
        "../tests/test_alpha.py",
        "/tests/test_alpha.py",
        "other/test_alpha.py",
    ],
)
def test_rejects_unrecognized_collected_path(path):
    with pytest.raises(ValueError):
        module.group_for_file(path)


@pytest.mark.parametrize(
    "items",
    [
        ITEMS + [ITEMS[0]],
        ITEMS[:-1],
        [("tests/test_wrong.py::case", ITEMS[0][1]), *ITEMS[1:]],
    ],
)
def test_rejects_duplicate_missing_or_inconsistent_collection(items):
    with pytest.raises(ValueError):
        module.partition(items)


def test_valid_junit_reports_allow_different_execution_order(reports, capsys):
    path = reports / "group-1.xml"
    tree = ET.parse(path)
    suite = tree.getroot()[0]
    suite[:] = list(reversed(suite))
    tree.write(path)
    module.verify(reports)
    assert "Verified all 5 collected cases" in capsys.readouterr().out


def test_same_count_cannot_hide_an_omission_and_duplicate(reports):
    path = reports / "group-1.xml"
    tree = ET.parse(path)
    suite = tree.getroot()[0]
    suite[1] = copy.deepcopy(suite[0])
    tree.write(path)
    with pytest.raises(ValueError, match="test IDs differ") as error:
        module.verify(reports)
    assert ITEMS[1][0] in str(error.value)
    assert ITEMS[0][0] in str(error.value)


def test_skipped_case_identified_by_exact_id_and_reason(reports, capsys):
    path = reports / "group-4.xml"
    tree = ET.parse(path)
    suite = tree.getroot()[0]
    suite.set("skipped", "1")
    ET.SubElement(suite[0], "skipped", message="missing fixture")
    tree.write(path)
    with pytest.raises(ValueError, match="1 of 5 collected cases were skipped"):
        module.verify(reports)
    output = capsys.readouterr().out
    assert "group-4 verified 0 passed, 1 skipped" in output
    assert f"SKIPPED {ITEMS[-1][0]} (missing fixture)" in output
    assert "Verified all" not in output


@pytest.mark.parametrize(
    "fault",
    [
        "total",
        "cross_group",
        "manifest_files",
        "argument_file",
        "missing_report",
        "reported_count",
        "actual_count",
        "failures",
        "failure_element",
        "duplicate_suite",
        "incorrect_skip_counter",
        "hidden_skip",
        "missing_id",
        "duplicate_id_property",
        "wrong_group_id",
        "malformed_id",
        "error_element",
    ],
)
def test_verification_refuses_incomplete_or_changed_evidence(reports, fault):
    manifest_path = reports / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    report_path = reports / "group-1.xml"
    tree = ET.parse(report_path)
    suite = tree.getroot()[0]
    if fault == "total":
        manifest["case_count"] += 1
    elif fault == "cross_group":
        manifest["groups"]["group-2"]["nodeids"].append(ITEMS[0][0])
    elif fault == "manifest_files":
        manifest["groups"]["group-1"]["files"].pop()
    elif fault == "argument_file":
        (reports / "group-1.txt").write_text("tests/test_account.py\n")
    elif fault == "missing_report":
        report_path.unlink()
    elif fault == "reported_count":
        suite.set("tests", "1")
    elif fault == "actual_count":
        suite.remove(suite[0])
    elif fault == "failures":
        suite.set("failures", "1")
    elif fault == "failure_element":
        ET.SubElement(suite[0], "failure")
    elif fault == "incorrect_skip_counter":
        suite.set("skipped", "1")
    elif fault == "hidden_skip":
        ET.SubElement(suite[0], "skipped")
    elif fault == "missing_id":
        suite[0].remove(suite[0][0])
    elif fault == "duplicate_id_property":
        suite[0][0].append(copy.deepcopy(suite[0][0][0]))
    elif fault == "wrong_group_id":
        suite[0][0][0].set("value", json.dumps(ITEMS[-1][0]))
    elif fault == "malformed_id":
        suite[0][0][0].set("value", "null")
    elif fault == "error_element":
        ET.SubElement(suite[0], "error")
    elif fault == "duplicate_suite":
        tree.getroot().append(copy.deepcopy(suite))
    manifest_path.write_text(json.dumps(manifest))
    if fault != "missing_report":
        tree.write(report_path)
    with pytest.raises((ValueError, OSError)):
        module.verify(reports)


def test_group_runner_emits_real_parameterized_ids_skips_and_dependency_warnings(tmp_path):
    tests = tmp_path / "tests"
    tests.mkdir()
    fixture = tests / "test_account.py"
    fixture.write_text(
        """import pytest
import warnings

class TestNested:
    @pytest.mark.parametrize("label", ["<a>&::[x]", "B::C"])
    def test_value(self, label):
        warnings.warn_explicit("fixture", DeprecationWarning, "/lib/site-packages/vendor/api.py", 7)

    @pytest.mark.skip(reason="intentional setup skip")
    def test_disabled(self):
        pass
"""
    )
    (tmp_path / "group-1.txt").write_text("tests/test_account.py\n")
    result = subprocess.run(
        [sys.executable, SCRIPT, "run", "--group", "group-1", "--output-dir", tmp_path],
        cwd=tmp_path,
        env=os.environ | {"PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1", "PYTEST_ADDOPTS": ""},
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    cases = ET.parse(tmp_path / "group-1.xml").findall(".//testcase")
    expected = [
        "tests/test_account.py::TestNested::test_value[<a>&::[x]]",
        "tests/test_account.py::TestNested::test_value[B::C]",
        "tests/test_account.py::TestNested::test_disabled",
    ]
    assert [module._case_id(case) for case in cases] == expected
    assert cases[-1].find("skipped").get("message") == "intentional setup skip"
    warnings = json.loads((tmp_path / "group-1.warnings.json").read_text())
    assert {
        "category": "DeprecationWarning",
        "line": 7,
        "source": "dependency",
        "file": "vendor/api.py",
        "count": 2,
    } in warnings


def test_rejects_oversized_explicit_ids_without_printing_the_payload():
    path = "tests/test_account.py"
    huge = f"{path}::test_value[{'x' * 1024}]"
    with pytest.raises(ValueError, match="short explicit") as error:
        module.partition([*ITEMS, (huge, path)])
    assert huge not in str(error.value)


def test_large_payload_ids_stay_small_unique_and_exact_across_ci_processes(tmp_path):
    tests = tmp_path / "tests"
    tests.mkdir()
    (tests / "conftest.py").write_bytes(Path(__file__).with_name("conftest.py").read_bytes())
    for name in ("homekit", "media", "web"):
        (tests / f"test_{name}.py").write_text("def test_example(): pass\n")
    (tests / "test_account.py").write_text(
        """import pytest
payload = b'x' * (8 * 1024 * 1024)
@pytest.mark.parametrize("data", [payload + b'a', payload + b'b', 'x' * 65536, 'small'])
def test_value(data):
    assert data
"""
    )
    for command in (["collect"], ["run", "--group", "group-1"]):
        result = subprocess.run(
            [sys.executable, SCRIPT, *command, "--output-dir", tmp_path],
            cwd=tmp_path,
            env=os.environ | {"PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1", "PYTEST_ADDOPTS": ""},
            capture_output=True,
            timeout=30,
        )
        assert result.returncode == 0, (result.stdout + result.stderr)[-2000:]
        assert len(result.stdout + result.stderr) < 4096
        assert b"test_value[" not in result.stdout
    manifest, report = tmp_path / "manifest.json", tmp_path / "group-1.xml"
    assert manifest.stat().st_size + report.stat().st_size < 8192
    ids = json.loads(manifest.read_text())["groups"]["group-1"]["nodeids"]
    assert len(set(ids)) == 4
    assert ids[-1].endswith("[small]")
    assert ids == [module._case_id(case) for case in ET.parse(report).findall(".//testcase")]


def test_workflow_runs_each_group_with_identity_reporting_and_preserves_evidence():
    workflow = (SCRIPT.parents[1] / ".github/workflows/ci.yml").read_text()
    for group in module.GROUPS:
        assert workflow.count(f"ci_test_groups.py run --group {group} ") == 1
        for suffix in ("xml", "warnings.json"):
            assert f"test-evidence/{group}.{suffix}" in workflow
    assert "ci_test_groups.py verify --output-dir test-evidence" in workflow

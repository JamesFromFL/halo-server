"""Offline contract checks for the HAP upgrade gate."""

import importlib.util
import json
import tarfile
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "hap_builder", Path(__file__).parents[1] / "tools/build_hap_dependency.py"
)
builder = importlib.util.module_from_spec(spec)
spec.loader.exec_module(builder)


def test_reviewed_pin_matches_committed_archive_and_lock():
    manifest = json.loads(builder.ARCHIVE.with_suffix(".provenance.json").read_text())
    builder.verify_pin(manifest)
    manifest["archive"]["integrity"] = "different"
    with pytest.raises(SystemExit, match="must agree"):
        builder.verify_pin(manifest)


@pytest.mark.parametrize("change", ["altered", "extra", "missing"])
def test_installation_must_match_every_archived_file(tmp_path, change):
    with tarfile.open(builder.ARCHIVE) as archive:
        archive.extractall(tmp_path, filter="data")
    root = tmp_path / "package"
    builder.verify_install(builder.ARCHIVE, root)
    if change == "missing":
        (root / "README.md").unlink()
    else:
        (root / ("README.md" if change == "altered" else "extra")).write_text("changed")
    with pytest.raises(SystemExit, match="installed|Installed"):
        builder.verify_install(builder.ARCHIVE, root)


@pytest.mark.parametrize("damage", ["missing", "duplicate", "skip", "empty", None])
def test_upstream_tests_must_cover_every_source_suite(tmp_path, monkeypatch, damage):
    source = tmp_path / "src"
    source.mkdir()
    files = []
    for name in ("eventedhttp.spec.ts", "storage.test.ts"):
        (source / name).touch()
        files.append({"name": str(source / name), "assertionResults": [{"status": "passed"}]})
    if damage == "missing":
        files.pop()
    if damage == "duplicate":
        files[0] = files[1]
    if damage == "skip":
        files[1]["assertionResults"][0]["status"] = "skipped"
    if damage == "empty":
        files[1]["assertionResults"] = []

    def run(command, *, cwd):
        assert command[:2] == ["npm", "test"]
        (cwd / "upstream-tests.json").write_text(json.dumps({"testResults": files}))

    monkeypatch.setattr(builder, "run", run)
    if damage is None:
        assert builder.upstream_suite(tmp_path) == {"upstream_files": 2, "upstream_cases": 2}
    else:
        with pytest.raises(SystemExit):
            builder.upstream_suite(tmp_path)

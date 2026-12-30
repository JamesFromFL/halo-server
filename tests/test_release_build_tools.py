"""Offline checks for bootstrap recovery and managed Python release inputs."""

import hashlib
import importlib
import io
import json
import tarfile
import tomllib
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]


@pytest.fixture
def bootstrap(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "tools"))
    return importlib.import_module("bootstrap_tools")


@pytest.mark.parametrize("failure", ["interrupted", "short", "wrong_digest"])
def test_fetch_retries_without_publishing_partial_input(bootstrap, tmp_path, monkeypatch, failure):
    target = tmp_path / "node.tar.xz"
    contents = b"x" * 100
    checksum = hashlib.sha256(contents).hexdigest()
    calls = []

    class Broken(io.BytesIO):
        headers = {"Content-Length": "100"}

        def read(self, size):
            assert not target.exists()
            if self.tell() and failure == "interrupted":
                raise TimeoutError
            return super().read(32)

    def open_input(url, timeout):
        calls.append(url)
        if len(calls) == 1:
            return Broken(b"y" * (100 if failure == "wrong_digest" else 32))
        return io.BytesIO(contents)

    monkeypatch.setattr(bootstrap.urllib.request, "urlopen", open_input)
    with pytest.raises(TimeoutError if failure == "interrupted" else ValueError):
        bootstrap.fetch("fixture", target, sha256=checksum)
    assert list(tmp_path.iterdir()) == []
    bootstrap.fetch("fixture", target, sha256=checksum)
    bootstrap.fetch("fixture", target, sha256=checksum)
    assert target.read_bytes() == contents and calls == ["fixture", "fixture"]


def test_bootstrap_identifies_corrupt_cached_input_without_overwriting(bootstrap, tmp_path):
    path = tmp_path / "nodejs-keyring.kbx"
    path.write_bytes(b"truncated")
    with pytest.raises(ValueError, match="nodejs-keyring.kbx.*retry"):
        bootstrap.fetch("unused", path, sha256="a" * 64)
    assert path.read_bytes() == b"truncated"


@pytest.fixture
def builder(bootstrap):
    return importlib.import_module("build_release")


def write_wheel(directory, name, version, *, headers=None):
    stem = name.replace("-", "_")
    info = f"{stem}-{version}.dist-info"
    path = directory / f"{stem}-{version}-py3-none-any.whl"
    with zipfile.ZipFile(path, "w") as wheel:
        wheel.writestr(f"{stem}/__init__.py", f'__version__ = "{version}"\n')
        wheel.writestr(
            f"{info}/METADATA",
            "Metadata-Version: 2.1\n" + (headers or f"Name: {name}\nVersion: {version}\n"),
        )
        wheel.writestr(
            f"{info}/WHEEL", "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n"
        )
        record = f"{info}/RECORD"
        wheel.writestr(record, "".join(f"{item},,\n" for item in [*wheel.namelist(), record]))
    return path


@pytest.fixture
def project(tmp_path):
    dist = tmp_path / "source/dist"
    dist.mkdir(parents=True)
    (dist.parent / "pyproject.toml").write_text('[project]\nname="halo-server"\nversion="0.1.1"\n')
    return dist


def test_offline_install_uses_application_wheel_version_and_hash(builder, tmp_path, project):
    # Install tiny local fixture wheels through the production hash-locked pip
    # invocation. No ambient package can satisfy the isolated import check.
    wheel = write_wheel(project, "halo-server", "0.1.1")
    wheelhouse, work = tmp_path / "wheels", tmp_path / "release"
    wheelhouse.mkdir()
    (work / "notices").mkdir(parents=True)
    records, requirements = [], []
    for name in ("av", "pylibsrtp", "numpy", "aiortc", "ring-doorbell", "textual"):
        version = "17.1.0" if name == "av" else "1.0.0"
        dep = write_wheel(wheelhouse, name, version)
        records.append(
            dict(
                name=name,
                version=version,
                filename=dep.name,
                sha256=builder.digest(dep),
                size=dep.stat().st_size,
            )
        )
        requirements.append(f"{name}=={version} --hash=sha256:{builder.digest(dep)}\n")
    (wheelhouse / "wheel-inputs.json").write_text(json.dumps({"wheels": records}))
    (wheelhouse / "runtime-requirements.txt").write_text("".join(requirements))
    builder.install_python(wheel, wheelhouse, work)
    site = work / builder.ENTRIES["site_packages"]
    assert (site / "halo_server-0.1.1.dist-info/METADATA").is_file()
    assert (work / "notices/runtime-requirements.txt").read_text().splitlines()[-1] == (
        f"halo-server==0.1.1 --hash=sha256:{builder.digest(wheel)}"
    )


@pytest.mark.parametrize(
    "headers",
    [
        "Name: other\nVersion: 0.1.1\n",
        "Name: halo-server\nVersion: 0.1.0\n",
        "Name: halo-server\nVersion: 0.1.1\nVersion: 0.1.0\n",
        "Name: halo-server\n",
    ],
)
def test_contradictory_wheel_metadata_is_rejected(builder, project, headers):
    wheel = write_wheel(project, "halo-server", "0.1.1", headers=headers)
    with pytest.raises(ValueError, match="metadata differs"):
        builder.application_requirement(wheel)


def test_wrong_wheel_filename_or_multiple_metadata_files_are_rejected(builder, project):
    wheel = write_wheel(project, "halo-server", "0.1.0")
    with pytest.raises(ValueError, match="filename differs"):
        builder.application_requirement(wheel)
    wheel = write_wheel(project, "halo-server", "0.1.1")
    with zipfile.ZipFile(wheel, "a") as archive:
        archive.writestr("other-0.1.1.dist-info/METADATA", "Name: other\n")
    with pytest.raises(ValueError, match="single application"):
        builder.application_requirement(wheel)


@pytest.fixture
def source_tools(bootstrap):
    return importlib.import_module("build_http_ece")


@pytest.mark.parametrize("fault", [None, "archive", "backend", "payload", "different"])
def test_offline_source_build_checks_archive_and_two_independent_outputs(
    source_tools, tmp_path, monkeypatch, fault
):
    tools = source_tools
    source = tools.locked_http_ece(tomllib.loads((ROOT / "uv.lock").read_text()))
    module = b"# synthetic payload\n"
    archive = tmp_path / source["filename"]
    with tarfile.open(archive, "w:gz") as tar:
        script = tarfile.TarInfo("http_ece-1.1.0/http_ece/__init__.py")
        script.size = len(module)
        tar.addfile(script, io.BytesIO(module))
    source.update(
        size=archive.stat().st_size, sha256=hashlib.sha256(archive.read_bytes()).hexdigest()
    )
    if fault == "archive":
        archive.write_bytes(b"wrong")
    versions = tools.SOURCE_BUILD_TOOLS.copy()
    if fault == "backend":
        versions["wheel"] = "0.0"
    monkeypatch.setattr(tools.importlib.metadata, "version", versions.__getitem__)
    calls = []

    def simulate_pip(args, *, cwd, env, umask, check, timeout):
        assert check and timeout and umask == 0o077
        assert {"--no-index", "--no-cache-dir", "--no-deps", "--no-build-isolation"} <= set(args)
        assert env["SOURCE_DATE_EPOCH"] == "1793145600" and env["TMPDIR"] == str(cwd)
        assert "PYTHONPATH" not in env and args[-1].read_bytes() == archive.read_bytes()
        assert cwd not in calls
        calls.append(cwd)
        with zipfile.ZipFile(cwd / tools.HTTP_ECE_WHEEL, "w") as wheel:
            wheel.writestr(
                zipfile.ZipInfo("http_ece/__init__.py"), b"" if fault == "payload" else module
            )
            if fault == "different" and len(calls) == 2:
                wheel.comment = b"non-reproducible"

    monkeypatch.setattr(tools.subprocess, "run", simulate_pip)
    destination = tmp_path / "reviewed"
    if fault:
        with pytest.raises(ValueError):
            tools.reproduce(source, tmp_path, destination)
        assert len(calls) == (0 if fault in {"archive", "backend"} else 2)
        assert not destination.exists()
        return
    receipt = tools.reproduce(source, tmp_path, destination)
    assert len(calls) == 2
    assert receipt == json.loads((destination / tools.HTTP_ECE_RECEIPT).read_text())
    assert receipt["reproduced_identical_twice"] is True
    assert receipt["build_tools"] == versions | {"python": tools.platform.python_version()}
    assert (
        receipt["wheel_sha256"]
        == hashlib.sha256((destination / tools.HTTP_ECE_WHEEL).read_bytes()).hexdigest()
    )
    assert not any(path.exists() for path in calls)


@pytest.mark.parametrize(
    "fault", [None, "epoch", "filename", "python", "pip", "hash", "url", "wheel", "truthy", "extra"]
)
def test_preparation_and_installer_share_exact_receipt_validation(builder, tmp_path, fault):
    prep = importlib.import_module("prepare_release_wheels")
    package = next(
        p
        for p in tomllib.loads((ROOT / "uv.lock").read_text())["package"]
        if p["name"] == "http-ece"
    )
    lock_path = tmp_path / "uv.lock"
    source = package["sdist"]
    lock_path.write_text(
        '[[package]]\nname = "halo-server"\ndependencies = [{name = "http-ece"}]\n'
        '[[package]]\nname = "http-ece"\nversion = "1.1.0"\n[package.sdist]\n'
        f'url = "{source["url"]}"\nhash = "{source["hash"]}"\nsize = {source["size"]}\n'
    )
    lock = tomllib.loads(lock_path.read_text())
    wheel = tmp_path / prep.HTTP_ECE_WHEEL
    wheel.write_bytes(b"reviewed")
    receipt = prep.source_receipt(prep.locked_http_ece(lock), builder.digest(wheel), "3.14.10")
    proof = tmp_path / prep.HTTP_ECE_RECEIPT
    proof.write_text(json.dumps(receipt))
    (record,) = prep.select_wheels(lock, tmp_path)
    record.pop("_path")
    if fault == "epoch":
        receipt["source_date_epoch"] += 1
    elif fault == "filename":
        receipt["wheel_filename"] = "other.whl"
    elif fault == "python":
        receipt["build_tools"]["python"] = ""
    elif fault == "pip":
        receipt["build_tools"]["pip"] = "0.1"
    elif fault == "hash":
        receipt["source_sha256"] = "f" * 64
    elif fault == "url":
        receipt["source_url"] += ".bak"
    elif fault == "wheel":
        receipt["wheel_sha256"] = "0" * 64
    elif fault == "truthy":
        receipt["reproduced_identical_twice"] = 1
    elif fault == "extra":
        receipt["directory"] = "/tmp/build"
    proof.write_text(json.dumps(receipt))
    record["source_build"] = receipt
    (tmp_path / "wheel-inputs.json").write_text(
        json.dumps({"uv_lock_sha256": builder.digest(lock_path), "wheels": [record]})
    )
    if fault:
        with pytest.raises(ValueError):
            prep.select_wheels(lock, tmp_path)
        with pytest.raises(ValueError):
            builder.check_wheel_lock(lock_path, tmp_path)
    else:
        builder.check_wheel_lock(lock_path, tmp_path)

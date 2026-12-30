# Managed offline releases

A managed release contains the Python application and its locked dependencies,
the production JavaScript adapter and dependencies, and Node 26.12.1. Startup
uses absolute verified paths. It does not run npm, pip, a compiler, or a download.
Each distribution requires its recorded Linux host ABI, Python interpreter
path and compatible libraries. The [host checks](#before-changing-the-host)
allow compatible in-place updates. A missing interpreter or changed Python
ABI still requires a new build and host qualification.

## Trust and installation

Obtain the archive and its receipt through a trusted distribution channel. Check
the archive SHA-256 against that receipt **before executing its installer**. The
receipt also gives the expected manifest and installer hashes. These are local
integrity checks; an unsigned receipt is not publisher authentication. No code
can authenticate its own installer against a checksum supplied by the same
untrusted download.

Extract the archive under a private absolute prefix:

```sh
install -d -m 700 '/absolute/halo prefix' '/absolute/halo prefix/releases'
tar -xJf RELEASE_ID.tar.xz --no-same-owner --same-permissions -C '/absolute/halo prefix/releases'
```

The archive has one directory named by its 64-character release ID. It contains
no account, token, privacy, recording, or pairing state. First installation uses
the included standalone `install.py`; it does not require a source checkout,
existing selection, existing reader policy, Node, npm, or Python site packages.
Use the exact host interpreter recorded in the receipt/manifest:

```sh
/usr/bin/python3.14 -I -S -B \
  '/absolute/halo prefix/releases/RELEASE_ID/install.py' \
  --manifest-sha256 MANIFEST_SHA256 \
  --state-directory '/absolute/canonical/halo-state' \
  --prefix '/absolute/halo prefix' \
  activate --release-id RELEASE_ID --expected-revision 0 --install-unit \
  --initial-mode homekit
```

`--initial-mode homekit` explicitly initializes a missing configuration. Existing
saved modes are preserved; managed releases support `homekit` and `ring-only`.
A saved `compatibility` or `dual` configuration needs an explicit change through
the source daemon before migration, since this GI-free release does not bundle
GStreamer RTSP. No unit command silently overrides the saved mode.

`--install-unit` is an explicit request to prepare the single user unit and reload
it. A different existing unit is refused. Omit it when managing the unit yourself.
After a successful activation, `systemctl --user enable halo-server.service`
explicitly enables startup at login. Installation does not enable lingering or
automatically change login startup.

The operator stops the old service, proves that its adapter/native children have
retired through the canonical lifetime lock, installs the stable launchers,
durably records the reader floor, and atomically selects the release. It starts
the unit and checks local software health. Local health does not qualify a real
Ring account, Apple Home pairing, or Apple recording delivery.

The installer verifies every release file and the current protected reader floor
before importing bundled code. Only this explicit first-install entry may begin
without a policy, and only when the durable enrollment marker is also absent.
An enrolled state directory with a missing policy fails closed. Normal managed
launch always requires the selection and policy.

The immutable release files must retain their recorded owner and modes:
directories `0555`, ordinary files `0444`, Node `0555`. Keep the prefix private.
Do not edit a release in place. A changed, extra, missing, linked, or unsafe file
makes verification fail.

## Upgrades, rollback, and removal

Extract the new archive beside the old release. **For the first upgrade from
a strict host-hash launcher**, use the new verified distribution's installer
or the new release's trusted source operator. The existing operator runs the
old upgrade logic and leaves the old launcher in place. From the matching
trusted checkout, with the recorded interpreter, run

```sh
/usr/bin/python3.14 -I -S -B tools/install_release.py \
  --prefix '/absolute/halo prefix' --state-directory '/absolute/canonical/halo-state' \
  activate --release-id NEW_RELEASE_ID --manifest-sha256 NEW_MANIFEST_SHA256 \
  --expected-revision CURRENT_REVISION
```

Under the exclusive gate this operator verifies the exact known former launcher,
then atomically exchanges its complete verifier directory using Linux
`renameat2`. It preserves the entry scripts. It refuses unknown launcher bytes.

For subsequent upgrades at the same reader version, use the installed operator
and **current** selection revision. If `reader_recovery_required` is true, follow
the [reader upgrade procedure](managed-release-activation.md#upgrading-the-state-reader)
with an operator that supports the new reader and a separate recovery release.

```sh
'/absolute/halo prefix/bin/halo-release' \
  --state-directory '/absolute/canonical/halo-state' \
  activate --release-id NEW_RELEASE_ID --manifest-sha256 NEW_MANIFEST_SHA256 \
  --expected-revision CURRENT_REVISION
```

`rollback --expected-revision CURRENT_REVISION` selects the recorded previous
code only if it supports the current reader floor. It never restores old mutable
state or lowers that floor. **After interruption use `rollback --resume` with
the current revision.** A new rollback after completion switches back to the
release you just left. See [rollback recovery](managed-release-activation.md#recovering-an-interrupted-rollback)
for examples on either side of the selector change.

`uninstall --expected-revision CURRENT_REVISION`
disables the managed unit and removes the selection while preserving release
files and mutable state. The lifetime guard also covers source-launched services
and inherited adapter/native/helper children; a vanished parent PID is not
retirement proof. A managed launcher cannot stop someone manually executing an
unmanaged legacy program outside this path.

## Before changing the host

Run this read-only check while the current interpreter and libraries still
work. Supply the optional candidate arguments to include a staged recovery
build in the check.

```sh
PREFIX/bin/halo-release --prefix /absolute/prefix \
  --state-directory /absolute/state preflight \
  --release-id RECOVERY_ID --manifest-sha256 RECOVERY_MANIFEST_SHA256
```

A ready result requires a verified active release and a distinct compatible
recovery choice. Check `minimum_reader`, `shared_host_files` and
`active_can_read_after_candidate`. Reader 19 understands committed empty
registries after owner reclamation. After advancement to 19, recovery also
requires at least 19.

Preflight measures the current host. Changed hashes of a safe host library or
interpreter and a changed glibc version produce warnings on standard error.
After verifying the entire release, Halo checks its installed dependencies,
native audio and video codecs, and SRTP support in an isolated process. A
failed probe blocks use of that release. This check also runs on managed
startup and rollback when host files have changed.

Older releases enforce the original host hashes a second time at startup.
They can still be selected on their original host. After a host change,
`legacy_host_file_mismatch` indicates that this older recovery choice would
fail. Keep a second compatible build with the new verifier before updating
the OS. A changed Python ABI, missing recorded host files or unsafe file
ownership and permissions can still block startup. Rehearse the update on a
disposable copy of the target OS first. Build the intended and
recovery revisions there with the instructions below. Verify each launch and
run preflight again with a disposable selection and state. Keep both sets of
qualified artifacts until the transition succeeds. If the old launcher no
longer works, use the verified distribution installer with a build qualified
for the new host and the existing reader floor. Preserve the state directory,
policy and enrollment marker. Never lower the floor or edit the hashes.

## Rebuilding offline

Prepare inputs on a connected Linux x64 build host. The bootstrap creates
a project-local virtual environment with uv 0.11.24, Hatchling 1.33.0,
Node 26.12.1 and npm 12.2.1. It verifies the official Node archive with
the pinned keyring and signer, and verifies npm against the pinned archive.
Use a Python with venv support and install gpgv on the build host.
The source wheel build uses pip 26.2.2, packaging 26.4, setuptools 84.2.1
and wheel 0.48.0 in this private environment. Bootstrap installs all four.
Interrupted downloads can be retried. If bootstrap reports a corrupt cached
input, remove the named file and run the command again.

```sh
python3 tools/bootstrap_tools.py
export PATH="$PWD/.halo-tools/bin:$PATH"
export TOOLS="$PWD/.halo-tools"
for project in homekit-adapter web-ui; do
  (cd "$project" && npm ci --ignore-scripts --no-audit --no-fund --cache "$TOOLS/cache")
done
python tools/build_http_ece.py --lock uv.lock --inputs "$TOOLS/inputs" --download
```

### Reproducing the source wheel

The download command fetches only the locked 4,902-byte `http_ece-1.1.0.tar.gz`
archive. Review its source and build script before proceeding. The next
command runs offline. Use a new output directory for each review.

```sh
tar -tzf "$TOOLS/inputs/http_ece-1.1.0.tar.gz"
tar -xOf "$TOOLS/inputs/http_ece-1.1.0.tar.gz" http_ece-1.1.0/setup.py
python tools/build_http_ece.py --lock uv.lock --inputs "$TOOLS/inputs" \
  --destination "$TOOLS/reviewed"
cat "$TOOLS/reviewed/http_ece-1.1.0.build.json"
sha256sum "$TOOLS/reviewed/http_ece-1.1.0-py2.py3-none-any.whl"
```

The builder rechecks the archive against `uv.lock`, then builds twice in
separate directories with no index, cache or dependency resolution. It fixes
`SOURCE_DATE_EPOCH=1793145600` and the subprocess file creation mask to
`0077` because ZIP entries include file permissions. Both wheels must contain
the original Python module and match byte for byte before publication.

The receipt contains `source_url`, `source_sha256`, `wheel_filename`,
`wheel_sha256`, `source_date_epoch`, `reproduced_identical_twice` (true)
and `build_tools` with the Python, pip, packaging, setuptools and wheel
versions. Compare the wheel digest to the receipt. Keep both files together.
On the qualified Linux x64 CPython 3.14.10 host, the wheel SHA-256 was
`c8d2cc6f0f445dd856c3bf2d5afb24041df672188f8fc89c813e70db7d1dd32c`.

### Preparing the remaining dependencies

Use the connected build host for this step after reviewing the wheel.

```sh
python tools/prepare_release_wheels.py --lock uv.lock \
  --built-wheels "$TOOLS/reviewed" --destination "$TOOLS/wheelhouse"
```

The wheel preparer selects compatible runtime wheels from `uv.lock`, verifies
hashes and sizes, and writes `wheel-inputs.json` and the frozen requirements.
Both preparation and assembly verify the receipt for the one permitted
source build. Neither step runs the source build automatically.

### Assembling the release

Start offline assembly from a clean committed checkout. Keep the destination
and archives outside it, in an owner-controlled path. The assembler resolves
HEAD, exports that commit to a temporary directory and builds the browser
assets, adapter and application wheel together. It rejects dirty source,
supplied revision labels and prebuilt application inputs. It checks the
wheelhouse against the exported lock and records the Git revision, tool
versions, lock digests and component output digests in the manifest.
It checks the application wheel name and version against the archived
`pyproject.toml` before writing the exact hashed installation requirement.

```sh
python -I -B tools/build_release.py \
  --wheelhouse "$TOOLS/wheelhouse" --node-inputs "$TOOLS/inputs" \
  --npm-tool "$TOOLS/inputs/package" --npm-cache "$TOOLS/cache" \
  --destination '/absolute/staging/releases' \
  --archive-directory '/absolute/staging/archives'
```

Before publishing, the builder runs `--help` via a disposable selection and
the verified launcher. The output includes the elapsed `verified_cli_launch_ms`
for this host, outside the reproducible manifest. No live selection or units
are changed.

Assembly uses `pip --no-index --only-binary=:all: --require-hashes` and
`npm ci --offline --ignore-scripts --omit=dev`. It verifies the exact production
package graph, rejects development packages, tests native imports without a
loader-path override, audits bundled versus external ELF libraries, seals every
file, and verifies the complete result before publishing the staging directory.
The archive normalizes ownership and timestamps; repeat builds from identical
qualified inputs produce the same release ID, manifest, and archive bytes.
Neither building nor staging changes the current selection or running service.

Installed release verification checks a complete bounded manifest, host ABI,
interpreter and external-library hashes, no-follow regular file
ownership/modes, all file bytes, and a complete file census. Runtime worker
admission uses the immutable startup-verified context and the inherited lifetime
lock; it does not rehash the whole installation for every frame or request.

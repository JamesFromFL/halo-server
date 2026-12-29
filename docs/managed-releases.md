# Managed offline releases

A managed release contains the Python application and its locked dependencies,
the production JavaScript adapter and dependencies, and Node 26.12.1. Startup
uses absolute verified paths. It does not run npm, pip, a compiler, or a download.
The first qualified distribution is specific to its recorded Linux host ABI,
Python interpreter, libc, and host shared-library hashes. It is not a portable
Linux binary distribution. An OS update may require rebuilding and qualifying a
new release.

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

Extract the new archive beside the old release. Then use the existing stable
operator and the **current** selection revision:

```sh
'/absolute/halo prefix/bin/halo-release' \
  --state-directory '/absolute/canonical/halo-state' \
  activate --release-id NEW_RELEASE_ID --manifest-sha256 NEW_MANIFEST_SHA256 \
  --expected-revision CURRENT_REVISION
```

`rollback --expected-revision CURRENT_REVISION` selects the recorded previous
code only if it supports the current reader floor. It never restores old mutable
state or lowers that floor. `uninstall --expected-revision CURRENT_REVISION`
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

Preflight measures the current host. An OS update can replace a shared
interpreter or library and invalidate both installed releases. Rehearse the
update on a disposable copy of the target OS first. Build the intended and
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

```sh
python3 tools/bootstrap_tools.py
export PATH="$PWD/.halo-tools/bin:$PATH"
export TOOLS="$PWD/.halo-tools"
for project in homekit-adapter web-ui; do
  (cd "$project" && npm ci --ignore-scripts --no-audit --no-fund --cache "$TOOLS/cache")
done
python tools/prepare_release_wheels.py --lock uv.lock \
  --built-wheels REVIEWED_BUILDS --destination "$TOOLS/wheelhouse"
```

The wheel preparer selects compatible runtime wheels from `uv.lock`, verifies
hashes and sizes, and writes `wheel-inputs.json` and the frozen requirements.
For the source-only `http-ece==1.1.0` dependency, supply the reviewed wheel
and `http_ece-1.1.0.build.json` in REVIEWED_BUILDS. Record the source URL,
source and wheel SHA-256 values, build tool versions and two byte-identical
offline builds using `SOURCE_DATE_EPOCH=1793145600`.

Start offline assembly from a clean committed checkout. Keep the destination
and archives outside it, in an owner-controlled path. The assembler resolves
HEAD, exports that commit to a temporary directory and builds the browser
assets, adapter and application wheel together. It rejects dirty source,
supplied revision labels and prebuilt application inputs. It checks the
wheelhouse against the exported lock and records the Git revision, tool
versions, lock digests and component output digests in the manifest.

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

Installed release verification checks a complete bounded manifest, exact host
qualification, interpreter and external-library hashes, no-follow regular file
ownership/modes, all file bytes, and a complete file census. Runtime worker
admission uses the immutable startup-verified context and the inherited lifetime
lock; it does not rehash the whole installation for every frame or request.

# Managed release activation

A release contains code and qualified runtime artifacts. Credentials, camera
identities, privacy preferences, enrolled markers, pairing records and pending
deny journals stay in the canonical XDG state directory. Activation and rollback
never restore a state-directory backup.

`prefix/selection.json` is a private revision-checked reference to immutable
`prefix/releases/<release-id>/manifest.json`. The canonical
`state_directory/release-policy.json` is a private, monotonically increasing
minimum code-reader version. An enrollment marker prevents deletion of an
existing policy from becoming an implicit first install. Managed launch refuses
missing or invalid policy before importing selected code.

The independent `halo-release` operator verifies code under the launcher's
shared lifetime gate, then releases only its own inherited gate before starting
any service, event loop, thread or child. Daemon administration cannot activate
code. The operator first verifies staged files, drains the web companion,
stops the companion and daemon, and acquires the canonical exclusive lifetime
gate. A live daemon,
adapter, helper or native worker retains a shared descriptor and blocks the
switch even if the original parent PID has exited. Different installation
prefixes use this same canonical state gate. A separate canonical-state `release-install.lock` serializes the entire
operator lifecycle across prefixes, including restart and health checks; a
prefix install lock adds local serialization. The lock order is canonical
operator, prefix operator, then exclusive lifetime gate after stopping the
service. These locks do not deadlock the running service.

Before stopping the unit, the operator captures a responding local daemon's
authenticated peer PID when available. After the stop it requires the admin
socket to be unavailable and the captured process to have exited. A manually
started older daemon is reported as `active_unmanaged`; the operator does not
kill it or change selection or the reader floor. Releases predating the shared
lifetime guard cannot prove orphan-child retirement with that guard. Fully exit
such manual installations and their children before the first managed install.

A second policy read under the exclusive gate catches changes from another
prefix. Selection writes use atomic replace, file fsync, directory fsync and
revision checks. An uncertain write reports uncertainty. A canceled caller
waits for the owned operation to settle.

After the gate is released, daemon health checks require the exact selected release
identity and local mode/resource/adapter readiness. Ring login, cloud reachability,
camera availability, recording warm demand and Home hub connectivity are not
upgrade health checks. A local failure may restore previous code only after it
is verified against the latest reader floor. Mutable files are never rolled back.

After safe retirement, a companion startup or readiness failure is reported
separately as `web_warning`. Check the certificate for `certificate_expired`
or `certificate_unavailable`, and the saved LAN address for `address_unavailable`.
For `web_start_failed` or `web_health_failed`, check the web unit and its logs.
These warnings preserve a healthy daemon on activation and on rollback.
The pre-switch checks still require safe managed units and a drained console.

### Space and release retention

Stage and verify the candidate before activation. The operator requires at least
16 MiB of remaining space and 32 available inodes on the prefix and state
filesystems before draining either service. This margin covers the launchers,
journals and small startup writes. It does not cover staging the release itself.
An `insufficient_space` refusal leaves running services alone.

The initial service intent must be durable before shutdown. On an ordinary
upgrade, the operator also prepares a reverse selector before committing the
switch. If storage fills after the switch, a failed candidate can still return
to verified previous code without allocating another selector. A progress note
cannot prevent a restart once the original unit masks are durable. If the final
journal write fails, free space and follow the interrupted activation procedure.

After a healthy activation, the operator keeps the active and previous releases
and the newest other build that verifies against the current reader floor.
Keep archives you want to retain outside the managed releases directory.
If there is no verified spare, cleanup is deferred. A pending transition,
an in-use release or a cleanup error can leave additional builds on disk.
Check `prune_warning` in the result. These warnings leave the healthy daemon
running. Explicit rollback and unsuccessful activation do not prune releases.

### Upgrading the state reader

Startup can change durable state before the health check finishes. A pairing
revocation written during startup must survive a failed upgrade. For an existing
installation moving to a higher reader version, stage a separately qualified
recovery release with the **same reader version as the candidate**. Use an
operator that supports that version. An older operator reports
`operator_reader_too_old`. A missing recovery build blocks the switch with
`recovery_required` before stopping either unit.

Supply both IDs and verified manifest digests to preflight and activation.
Check for `ready` and the expected `reader_recovery` before proceeding.

```sh
.venv/bin/python -I -B tools/install_release.py --prefix /absolute/prefix \
  --state-directory /absolute/state preflight \
  --release-id "$NEW_ID" --manifest-sha256 "$NEW_DIGEST" \
  --recovery-release-id "$RECOVERY_ID" --recovery-manifest-sha256 "$RECOVERY_DIGEST"
.venv/bin/python -I -B tools/install_release.py --prefix /absolute/prefix \
  --state-directory /absolute/state activate --expected-revision "$REVISION" \
  --release-id "$NEW_ID" --manifest-sha256 "$NEW_DIGEST" \
  --recovery-release-id "$RECOVERY_ID" --recovery-manifest-sha256 "$RECOVERY_DIGEST"
```

The temporary version 2 selector pins the original, candidate and recovery
releases. Before the reader floor advances, a reboot uses the original release.
After the floor advances, the candidate can start while the operator holds the
trial lock. An interrupted trial then boots the recovery release. Successful
confirmation writes a normal selector with the candidate active and recovery
previous. A failed start selects recovery. Read the resulting revision before
any retry because this transition can advance the selector twice.
Use the current standalone operator to resume an interrupted transition.
The original release's operator may be unable to read the temporary selector.

For a first install or an upgrade at the current reader version, omit the two
recovery arguments. An ordinary failed upgrade can return to the previous code.

### Recovering an interrupted activation

Before draining or stopping either service, the operator saves the intended
active and enabled states for each unit in the private
`state_directory/release-service-intent.json` file. The operation phase is
updated during retirement, selection, startup and verification. On retry the
operator uses those saved states, so an intentionally inactive companion stays
inactive and a daemon stopped for maintenance starts again. Completion requires
verified health or confirmed inactivity and the expected login startup state.
Activation starts a failed daemon or an enabled but inactive daemon, preserving
its login enablement. To keep the daemon stopped across an upgrade, stop and
disable it first. An inactive, disabled daemon stays stopped. The operator then
reports `selected_not_running` with code `daemon_inactive` and exits nonzero.
Explicit uninstall cancels any pending startup intent.

If the operator exits unexpectedly, check the current revision in
`prefix/selection.json` and retry activation of a verified compatible release
using the same prefix and state directory. Use revision zero if the first
selection has not yet been written. A failed selection write may already have
changed the revision. Re-read it before retrying.

- `activation_pending` means restoration could not be confirmed. Retry with the
  original prefix and a compatible release after correcting the reported
  problem. Keep the intent file intact.
- `rollback_incompatible` means recovery needs a release at or above the
  current reader floor. This release uses reader 19 for per-camera audio,
  compacted journals and empty registries after owner reclamation.
- `intent_completion_failed` means the final journal write could not be
  confirmed. Check storage and rerun activation with the current revision.

### Recovering an interrupted rollback

**Use `rollback --resume` after an interruption.** A plain rollback after
completion swaps the releases again. Check `prefix/selection.json` and keep
the original prefix and state directory. The operator saves both release IDs,
both manifest digests and the starting revision with the service states before
stopping either unit. It also records the target of an automatic rollback
after failed health checks.

For example, suppose revision 2 has release ID `B_ID` active and `A_ID`
previous. A rollback aims to activate `A_ID`. Use the command matching the
selector on disk.

| Current revision | Active ID | Previous ID | Recovery command |
| --- | --- | --- | --- |
| 2 | `B_ID` | `A_ID` | `PREFIX/bin/halo-release --prefix /absolute/prefix --state-directory /absolute/state rollback --resume --expected-revision 2` |
| 3 | `A_ID` | `B_ID` | `PREFIX/bin/halo-release --prefix /absolute/prefix --state-directory /absolute/state rollback --resume --expected-revision 3` |

Both paths verify `A_ID` against the current reader floor and finish with
`A_ID` active at revision 3. A changed pair or unexpected revision returns
`conflict`. While that rollback is pending, plain `rollback` also uses its
pinned target. Once complete, `--resume` returns `no_rollback_pending` without
stopping either service. Check selection and service health before deciding
whether to take any further action. Only use plain `rollback` at revision 3
after completion if you intend to switch back to `B_ID`.

If the selected operator predates `--resume`, use a current verified source
operator (`python tools/install_release.py`) with the same arguments. A pending
intent from an older operator or a regular activation has no saved rollback
target. In that case `explicit_activation_required` means you must name the
intended release and its verified manifest digest. For example, to finish the
switch to `A_ID` at revision 3, run

```sh
python tools/install_release.py --prefix /absolute/prefix --state-directory /absolute/state \
  activate --release-id "$A_ID" --manifest-sha256 "$A_MANIFEST_SHA256" --expected-revision 3
```

### Other operator commands

Operator commands after staging a verified release:

```console
PREFIX/bin/halo-release --prefix /absolute/prefix activate --release-id SHA256 --manifest-sha256 SHA256 --expected-revision 0
PREFIX/bin/halo-release --prefix /absolute/prefix rollback --expected-revision 2
PREFIX/bin/halo-release --prefix /absolute/prefix --state-directory /absolute/state unit
PREFIX/bin/halo-release --prefix /absolute/prefix uninstall --expected-revision 3
```

For a first installation without an existing selection, or recovery when the
selected code cannot start its operator, invoke the audited distribution/source
installer rather than weakening managed launch's missing-policy checks:

```console
python tools/install_release.py --prefix /absolute/prefix --state-directory /absolute/state activate --install-unit --initial-mode homekit --release-id SHA256 --manifest-sha256 SHA256 --expected-revision 0
```

The installer requires an already staged offline artifact. `--install-unit`
explicitly installs the exact single private user unit and reloads the manager,
refusing to overwrite an existing different unit. Stable launchers are installed
under the exclusive lifetime gate before first selection. It performs no
dependency downloads. The generated unit binds this exact state directory so
the daemon uses the same reader floor and mutable data as its operator.
`--initial-mode homekit` saves the initial HomeKit mode only when configuration
is absent, under the same exclusive gate and private configuration transaction.
It never overwrites saved settings. A fresh install without that explicit choice
returns `initial_mode_required` before selecting code. Existing `homekit` or
`ring-only` settings are preserved; `compatibility` and `dual` require an owner
mode change through the existing source administration before managed migration.
The isolated managed bundle does not include PyGObject/GStreamer RTSP and cannot
read system GI packages. The unit obeys saved mode and has no mode override.
The `unit` command prints a unit without installing, enabling or starting it.
`uninstall` stops and disables that unit and removes active selection. It keeps
mutable state and immutable release files for explicit recovery. It does not
purge credentials, pairing keys or privacy/deny records.

Installation starts the unit without implicitly enabling login startup. To opt
into starting it with the user service manager, run explicitly:

```console
systemctl --user enable halo-server.service
```

This enables user-session startup. Running before login or surviving logout
requires separate owner-approved lingering setup and acceptance testing.

The unit uses `/usr/bin/env --` with an absolute quoted launcher argument, a
private umask and group-wide stop. No shell processes its command line.
Dollar and percent signs in paths are escaped using systemd command syntax.
These choices follow the primary [systemd service command rules](https://www.freedesktop.org/software/systemd/man/261/systemd.service.html)
and [systemd process-group lifecycle rules](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html).
Synthetic/disposable-prefix tests do not qualify a real reboot or Apple/Ring
interoperability; those remain separate acceptance checks.

Managed TUI and client processes also retain the canonical lifetime lock. Close
them before activation, rollback or removal. The operator checks for visible
extra owners before stopping services. If a client arrives during the stop,
the exclusive lock still blocks the switch and the operator attempts to restore
the selected services. Retry a busy operation after the client exits.
Do not bypass or remove the lock to force an upgrade.

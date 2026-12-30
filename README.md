# Halo one-camera qualification

This is a source-only test workspace for the TypeScript and supervised FFmpeg
prototype. It is independent of the server installation. It contains no grants,
pairing state, account files or private media. Keep hardware disarmed.

This public snapshot replaces the original camera and network identifiers
with synthetic fixtures. The sign-in worker refuses to contact Ring and the
physical launcher refuses to run with this identity. Hardware procedures below
describe the private lab build. Use only the offline checks in this snapshot.
Event tests supply a simulated push receiver. This snapshot contains no
Firebase API key and requires no Google project configuration for tests.

## Reproduce the offline checks

Use Linux with a private network namespace, Node 24, dependencies matching
`package-lock.json`, FFmpeg and FFprobe with libx264 and libopus, and Python
with NumPy. Run `bash scripts/validate.sh` from the repository. The wrapper
checks for loopback isolation before generating its own fixtures. It rebuilds
the FFmpeg copy and conversion comparisons, runs the TypeScript and Python
tests, and writes summaries and hashes under `evidence/`. The optional historical
GStreamer comparison is separate and requires its x264 encoder plugin.

The [cold recording measurements](docs/phase2-cold-recording.md) describe the
synthetic peer, source quality checks, and limits of the evidence. A local
acknowledgment cannot confirm a playable Apple Home timeline item.

## Separate pairing check

A missing Apple Home tile and a saved accessory identity can coexist. Preserve
the original identity and pairing directory. For a separately approved
pairing-only run, the launcher accepts a one-use grant with `pairingOnly: true`,
`pairingProfile: "replacement"`, zero source opens, zero media time, no
recording permission, no diagnostic capture and an empty list of allowed phases.
The window is at most five minutes. The ordinary claim ledger and independent
stop mechanism apply. No Ring sign-in or event listener runs in this mode.

This mode advertises the same camera capabilities using a separate persistent
identity. The local page shows a private PIN and **STOP ENTIRE TEST**. Live
View, snapshots and recording reject media requests. Apple Home can select
a recording format. Verify the paired event, the accepted motion format and
the audio setting separately. The switches alone do not verify negotiation.
A future authorized media run must explicitly select the replacement profile
to use it. Completing pairing never starts that run.

## Renew a rejected Ring sign-in

Leave the paired **Halo Qualification Camera** in Apple Home. Stop any
qualification run and verify cleanup first. From the named Phase 2 checkout,
use Node 24 in a private local terminal.

```sh
state=../halo-one-camera-prototype-2026-11-17/private
node src/private-setup.ts --renew "$state"
```

Open the one-use loopback link locally in Firefox. Keep the link, password
and verification code out of chat and logs. The page expires in five minutes
and accepts one password submission and at most one verification code.
To cancel, use **Cancel setup** or press Ctrl+C in the terminal.

Renewal reuses the saved Ring system ID. It signs in, registers the existing
client and checks the selected camera in the account inventory. After the
worker closes, Halo atomically replaces only the local Ring refresh token.
The original setup metadata, push registration, Apple Home identities,
controller stores and spent test grants stay in place. The initial setup
command still refuses to replace existing files.

A failed sign-in or camera mismatch leaves the old file in place. Ring may
invalidate an old credential independently. If worker shutdown cannot be
proved, the active marker continues to block new runs. Never remove the
marker to force a retry. A renewal cannot publish HomeKit, arm a camera,
subscribe to events or start media. A recording test needs a new grant.

## Independent emergency stop

The Phase 2 checkout named `halo-one-camera-phase2` uses the existing sibling
`halo-one-camera-prototype-2026-11-17/private` for all grants, claims, setup,
pairing and stop records. Other standalone checkouts use their own `private`.
Keep the lab checkout name and layout fixed. Never copy the state or create a
second ledger. Run both commands directly as the same desktop user, in the same
host environment. Separate user namespaces can prevent identity verification.

For the named Phase 2 checkout, use Node 24 from its root. The first command
checks the registered launcher without interrupting it. Confirm `verified`
from the independent terminal before arming. The second command is for stopping.

```sh
state=../halo-one-camera-prototype-2026-11-17/private
node src/qualification-stop.ts --probe "$state"
node src/qualification-stop.ts --stop "$state"
```

Startup and arming also run the independent helper against the actual launcher.
If verification fails, leave the test disarmed and use **STOP ENTIRE TEST**.
An exited launcher alone cannot prove source cleanup. Require the final report
and retirement of the active claim. Never manually clear an unproved claim.

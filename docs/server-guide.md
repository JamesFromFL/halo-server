# Halo Server guide

Installation, platform support, account setup and day-to-day operation. See the
[README](../README.md) for the product overview and screenshots.

- [Platforms and requirements](#platforms-and-requirements)
- [Installation](#installation)
- [Web console](#web-console)
- [Connect to Apple Home](#connect-to-apple-home)
- [Recording and privacy](#recording-and-privacy)
- [Devices and controls](#devices-and-controls)
- [Network and private data](#network-and-private-data)
- [Operations and troubleshooting](#operations-and-troubleshooting)
- [Development and documentation](#development-and-documentation)

## Platforms and requirements

Halo runs on an always-on computer with internet access to Ring and local-network
access to Apple Home. The daemon owns the Ring session; closing its web console
or terminal interface leaves it running. Direct HomeKit and the managed HTTPS
companion currently target **Linux**.

These tiers describe repository qualification scope, not a promise that every
model, host configuration or distribution release has been tested.

| Platform | Qualification | Notes |
| --- | --- | --- |
| Arch Linux, x86_64 | Development and local package verification | Principal development environment; managed archives must match the receiving host. |
| Ubuntu 24.04, x86_64 | Primary CI target | Native integration, package and browser checks use an explicit Ubuntu 24.04 runner. Portable Python contracts also run on `ubuntu-latest`; this does not establish native results for every Ubuntu version. |
| Debian 12 or newer, x86_64 | Source target | Documented dependencies; distribution-specific clean-host/media qualification remains separate. |
| Fedora 42 or newer, x86_64 | Source target | Documented dependencies; distribution-specific clean-host/media qualification remains separate. |
| Linux ARM64 | Unqualified | x86_64 packages/results do not establish ARM64 support. |
| macOS, Apple Silicon or Intel | Experimental source use | Direct HomeKit and managed HTTPS/services are not qualified. Compatibility experiments need matching Homebrew Python/GStreamer bindings. |
| Windows with WSL2 | Experimental Linux use | Discovery, routing and unattended operation need separate qualification. |
| Native Windows | Unsupported | Halo relies on Unix peer credentials, POSIX permissions, file locks and local sockets. |

| Dependency | Requirement |
| --- | --- |
| Python | 3.11 through 3.14 (`>=3.11,<3.15`) |
| Python tooling | `uv 0.11.24` and the checked-in lockfile |
| HomeKit adapter | Node **26.12.1**, npm **12.2.1** for its build, and compiled adapter resources |
| Native media | Locked PyAV/aiortc/SRTP dependencies; H.264, AAC, Opus and JPEG codecs |
| Web frontend | Packaged static assets; Node rebuilds them but does not serve the website |
| Optional RTSP compatibility | System PyGObject, GStreamer and RTSP/RTP/parser plugins |
| Managed services | Linux systemd user service manager |

Native HomeKit uses **FFmpeg libraries through PyAV**, with reference libopus
decoding where needed. No custom FFmpeg command-line arguments are required.
CI installs the `ffmpeg` executable for validation; that alone does not supply
a missing PyAV codec or HomeKit adapter. `halo-server doctor --probe` checks local
codecs/resources without logging into Ring or opening cameras.

HomeKit Secure Video requires eligible iCloud+ access and a compatible home hub.
Consult [Apple's setup guidance](https://support.apple.com/guide/icloud/mm7c90d21583/icloud)
for current device/account requirements. Ring permissions, connectivity and
applicable subscription requirements still apply; Halo does not bypass them.

## Installation

Choose a source checkout or a trusted managed archive qualified for your exact
host. Run as the user who will own credentials and pairings, rather than root.
Do not run a foreground daemon and managed service against the same state.

### From source

On Linux x86_64, clone the project and prepare tools inside the checkout.
The bootstrap needs Python with venv support, gpgv and network access. It
leaves system Python and Node installations unchanged.

```sh
git clone https://github.com/JamesFromFL/halo-server.git
cd halo-server
python3 tools/bootstrap_tools.py
export PATH="$PWD/.halo-tools/bin:$PATH"
uv --version
node --version
npm --version
```

Check for uv 0.11.24, Node v26.12.1 and npm 12.2.1. Restore the PATH entry in
new development shells. On other architectures, supply the same versions
for that platform. Keep the selected Node executable on the service's PATH.
Use the distribution's Python 3.11–3.14 for the runtime environment.

```sh
uv venv --python /usr/bin/python3 --system-site-packages
uv sync --frozen --all-groups
cd homekit-adapter
npm ci --ignore-scripts --no-audit --no-fund
npm run check
npm run build
cd ../web-ui
npm ci --ignore-scripts --no-audit --no-fund
npm run build
cd ..
uv run --frozen halo-server doctor --probe
uv run --frozen halo-server daemon
```

The build supplies `homekit-adapter/dist/src/main.js` and its device companion.
Keep the checkout and dependencies available; startup does not download or build
them. A standalone Python wheel is not a complete direct HomeKit installation.
Before first startup/publication, Doctor can report state or pairing directories
as `unverified/not-created`. Halo creates them when needed; do not reset pairing
or create pairing records by hand. Missing codec or adapter errors still need
attention before using HomeKit.

Leave the daemon running. Open the owner console from another terminal in the checkout.

```sh
uv run --frozen halo-server tui
```

New source installations start in direct HomeKit mode. Halo keeps any saved
mode on upgrade. If you previously relied on plugin and RTSP listeners **without
a saved mode**, install the optional packages below and run
`uv run --frozen halo-server daemon --mode compatibility` for one launch.
Use `--mode dual` to run both paths. Save your choice with
`uv run --frozen halo-server config set --mode compatibility` or
`uv run --frozen halo-server config set --mode dual` and restart the daemon.
Managed installations retain their separate initial mode requirement.

In subsequent examples, source users substitute
`uv run --frozen halo-server` for `halo-server`. Managed users use their
`PREFIX/bin/halo-server` launcher.

### Optional system media packages

Compatibility RTSP and the full source test suite additionally need these packages.
Use the distribution's Python so it shares an ABI with PyGObject.

```sh
# Arch Linux
sudo pacman -S --needed python-gobject gst-rtsp-server \
  gst-plugins-base gst-plugins-good gst-plugins-bad ffmpeg

# Debian / Ubuntu
sudo apt install python3-gi gir1.2-gst-rtsp-server-1.0 \
  gstreamer1.0-plugins-base gstreamer1.0-plugins-good \
  gstreamer1.0-plugins-bad ffmpeg

# Fedora
sudo dnf install python3-gobject gstreamer1-rtsp-server \
  gstreamer1-plugins-base gstreamer1-plugins-good gstreamer1-plugins-bad-free
```

RTSP checks for `appsrc`, `h264parse`, `rtph264pay` and `rtpopuspay` at startup.
It uses GStreamer's bounded appsrc queues (1.20 or newer). After a sustained
stall, both tracks resume from a decodable keyframe at most one second old.
Ubuntu 22.04's default Python 3.10 is below Halo's minimum. Experimental
macOS compatibility work uses Homebrew `gstreamer` and matching Python with
`--system-site-packages`; check Python's version and imports of both `Gst` and
`GstRtspServer`. This does not qualify native HomeKit or managed macOS services.

### Managed offline release

A managed archive includes Python dependencies, production adapter, web assets
and official Node runtime. It supports `homekit` and `ring-only`, without bundled
GStreamer RTSP. The archive requires a compatible host. Release file hashes,
the Python interpreter path and the Python ABI must match. If an OS update
changes the hash of the host interpreter or a host library, Halo logs a warning
and checks imports and codecs before continuing. A failed check may require a
rebuilt archive.

Obtain the archive and receipt through a trusted channel. Verify its SHA-256
before executing the installer. A checksum from the same untrusted download
establishes integrity, not publisher authenticity.

Use the exact interpreter and values from the receipt in this template:

```sh
install -d -m 700 /absolute/halo-prefix /absolute/halo-prefix/releases
tar -xJf RELEASE_ID.tar.xz --no-same-owner --same-permissions \
  -C /absolute/halo-prefix/releases
/absolute/path/to/qualified-python -I -S -B \
  /absolute/halo-prefix/releases/RELEASE_ID/install.py \
  --manifest-sha256 MANIFEST_SHA256 \
  --state-directory /absolute/canonical/halo-state \
  --prefix /absolute/halo-prefix \
  activate --release-id RELEASE_ID --expected-revision 0 \
  --install-unit --install-web-unit --initial-mode homekit
```

Installation prepares/starts the daemon, without replacing unrelated units or
enabling login startup. It prepares the independent web unit; configure access
before starting it. Preserve the canonical state directory across updates.

```sh
systemctl --user enable halo-server.service
```

This enables user-session startup. For unattended operation before login, arrange
user lingering explicitly with the administrator and verify a reboot. Read the
[managed release](managed-releases.md) and [activation](managed-release-activation.md)
guides for complete trust, installation and rollback procedures.

## Web console

The single owner account is **`admin`**. There is no default password, and the
Halo password is separate from your Ring password.

```sh
halo-server web configure
halo-server web setup
```

`configure` prints the URL/certificate fingerprint. `setup` prints a single-use
code valid for ten minutes. Source users then run `halo-server web` in another
terminal. For the installed managed companion:

```sh
systemctl --user enable --now halo-server-web.service
```

Open **`https://127.0.0.1:18444`** on the server, verify its certificate against the
trusted terminal's fingerprint, enter the code and choose a **15–128 character**
password privately. Keep credentials/setup codes out of screenshots and reports.

For access from another LAN device, configure the actual server address before
starting the companion; the address below is only an example:

```sh
halo-server web configure --host 192.168.1.20 \
  --canonical-host 192.168.1.20 --allow-lan
```

Changing an existing certificate's hostname requires `--renew-certificate` and
renewed browser trust. Alternatively import a matching trusted certificate/key
locally with `web certificate`. Port **18444** is configurable with
`web configure --port`; inspect settings with `web access`. Keep the owner console
off the public internet. Certificate trust does not pair a HomeKit camera.

The console offers Overview, Devices, Integrations, Activity, Diagnostics and
Settings, with light/dark/system appearance. Browsing it does not open cameras
or request snapshots. The [web guide](web-interface.md) covers TLS and sessions.

## Connect to Apple Home

In **Settings → Ring account**, choose **Connect account…** to open the sign-in
form. Enter your Ring credentials, choose **Connect Ring** and complete any
verification privately. `halo-server tui` also supports two-factor login.
Keep an existing connected account during upgrades. Halo owns one active Ring
session; identities/preferences/control grants are scoped to that account.

### Cameras

1. Use HomeKit mode and confirm Doctor/adapter readiness.
2. Select cameras in **Devices** and wait for publication/pairing status.
3. Reveal each camera's setup code after confirming the Halo password.
4. Add it in Apple Home and choose its room/settings.

**Cameras pair individually.** Already-paired cameras need no new code. Do not
reset one merely to reveal a code. CLI equivalents:

```sh
halo-server homekit list
halo-server homekit select CAMERA_ID ANOTHER_CAMERA_ID
halo-server homekit pairing list
halo-server homekit pairing reveal CAMERA_ID
```

`select` replaces the entire set, so include existing selections when adding a
camera. Web/TUI selection buttons preserve other selected cameras.

### Halo Bridge

Enable non-camera monitoring in **Devices**, review the import preview and select
supported devices. In **Integrations**, choose **Connect Halo Bridge to Apple Home**,
reveal its code and pair once. Cameras stay standalone.

Discovery, import, publication and control permission are separate choices.
Importing an alarm/light does not enable controls. Groups require explicit
inclusion even with auto-import, avoiding unexpected duplicate lighting controls.

![Halo Bridge pairing and independent camera selection in Integrations](images/halo-server-integrations.webp)

*The interface above uses demonstration devices and pairing status.*

## Recording and privacy

**HomeKit Secure Video (HKSV) is experimental.** In **Devices → camera → Recording**,
turn on **Allow HomeKit event recording** for each camera you choose. Set recording,
audio and Home/Away preferences separately in Apple Home. You can also set Halo's
permission from the terminal.

```sh
halo-server homekit recording CAMERA_ID on
halo-server homekit recording CAMERA_ID off
```

Any selected video-capable camera is eligible, including battery-powered and
unrecognized models. Permission alone opens no stream. Halo needs a fresh,
authorized Ring event and a matching request from Apple Home for that camera.
It keeps no idle recording stream or continuous pre-event buffer. A clip can
miss the beginning of an event while Halo waits for the request and camera
startup. Whether Apple Home will accept clips without pre-event footage still
needs hardware verification. Check the timeline and play the clip to verify
picture and sound.

Halo accepts a matching Home request for up to 12 seconds from a fresh trigger.
A later distinct signal can extend the current event. Halo normally allows 30
seconds of quiet and two seconds of tail, then finishes the clip. The server
requests a finish after 150 seconds at the latest and enforces a 180-second
absolute limit. Apple Home can end the transfer earlier. The Ring app’s clip
duration does not determine the length of a HomeKit recording.

**Waiting for Apple Home format** means the Home hub has yet to select a
recording format. **Waiting for event** means the camera is eligible for a new
event. Neither status confirms a saved clip. See [recording status details](web-interface.md#event-recording).

Halo follows Ring privacy by default, checking Live View, event recording and
microphone permissions separately. Missing/stale permissions block affected access.
**HomeKit-managed privacy** is an explicit, password-confirmed per-camera choice:
allow Live View/motion detection in the Ring modes you need, then configure privacy
in Apple Home. Halo still enforces Apple's camera/audio/snapshot/recording settings.
This does not alter Ring settings/cloud recordings, enable HKSV itself or bypass
Ring-enforced restrictions. Other integrations still honor Ring privacy.

Privacy changes retire old media authority and cached/history data. Ring changes
normally arrive on the next inventory refresh. See the [privacy details](engineering/camera-privacy-2026-11-15.md).

HomeKit negotiates quality: the classic live catalogue advertises H.264 up to
**1920×1080**, not every Ring source's full resolution. Compatible compressed
media is preserved; format/bitrate/timing mismatches can require conversion.
Live audio is mono Opus; HKSV uses H.264/AAC fragmented MP4.

Update the daemon and console together. If the daemon is older, a new client
will refuse to enable recording. It can still turn the previous setting off.
The current managed release requires a reader 19 recovery build. It supports
per-camera audio preferences, compacted journals and intentionally emptied
registries after retention cleanup. Keep a compatible recovery
build available before upgrading. A rollback to an older reader is blocked
once the new build advances the reader floor.

Run [release preflight](managed-releases.md#before-changing-the-host) before
changing the OS, Python or system libraries. The [local bootstrap](managed-releases.md#rebuilding-offline)
installs the pinned development tools in this checkout.

### Camera session limits

A recording request must arrive within 12 seconds of a fresh event and before
its source expiry. Each incident allows one request. A failed start consumes
that permission. The recording lease ends within three minutes. Live View
ends within ten minutes, intercom within five minutes and snapshot leases
within thirty seconds. RTSP lease URLs are temporary.

Halo allows up to three attempts for a single demand, including the initial
attempt. Within a running service, the limits below include failed starts.
A camera awaiting confirmation that its previous stream closed cannot reopen.

| Rolling limit | Per camera | Across all cameras |
| --- | --- | --- |
| Starts per minute | 6 | 24 |
| Source time per hour | 20 minutes | 120 camera-minutes |

Simultaneous cameras each count toward total time. Halo reserves time while
a source is active and returns unused time after cleanup. Limits never trigger
an automatic restart when time becomes available.

## Devices and controls

Support depends on model, fresh evidence and Ring role. Unknown/stale values stay
unknown rather than becoming fabricated closed, dry, disarmed or off states.

| Family | Halo behavior | Apple Home |
| --- | --- | --- |
| Cameras/doorbells | Video/audio, snapshots, events, talkback, recording/privacy and supported light/siren controls | Standalone camera/doorbell |
| Contact sensors/retrofit zones | Contact/health observations | Contact sensor |
| Motion sensors | Motion/health observations | Motion sensor |
| Flood/flood-freeze sensors | Leak and other reported observations | Leak; no invented temperature/freeze service |
| Smoke/CO alarms/listeners | Smoke/CO observations | Applicable smoke/CO services |
| Alarm panel | Modes, entry/exit/alarm phases, faults, guarded normal controls | Security system |
| Supported physical Smart Lighting/Beams | State and finite manual On | Light |
| Lighting groups | Aggregate state and permitted group commands | Explicitly selected group light |
| Qualified keypad | Brightness, persistent lock, evidence-qualified proximity | Dimmable light, lock switch, conditional motion |
| Qualified legacy Chime | Volume, snooze, available automatic nightlight and permitted sound tests | Halo controls; no fabricated HomeKit Chime service |

Non-camera services use Halo Bridge. Unknown hardware can remain visible without
invented controls. Generic switches/outlets, locks, valves, thermostats, newer
Chimes and access-control products require model-specific support.

At the 1,024-device catalog limit, a complete inventory can still mark old
devices absent. Halo keeps their identities for review and reports partial
inventory while replacements await space. Use `halo-server homekit retention catalog`
to review absent devices. Check `halo-server homekit retention bridge` for enrolled
children before reclaiming any identities. After space is reclaimed, the
next inventory can admit replacements. A partial discovery cannot establish
that a device was removed.

Normal alarm controls require opt-in, owner-role evidence and fresh panel state.
Halo also checks each supported smoke and carbon monoxide channel on that base
station. Active, unknown or stale detector readings block mode changes. Each
channel keeps its own reading and observation time. A carbon monoxide update
cannot clear a smoke alarm. Check Ring for current detector status if Halo
withholds the controls.

Halo permits Home, Away and Disarmed. Unknown and shared roles stay read-only. Night is not
silently mapped to another mode. Panic, dispatch, bypass and active-alarm
cancellation are blocked; use Ring's app/keypad for those workflows. Triggered
state reaches HomeKit, while notifications/interruption behavior depend on Apple
Home/device permissions. Halo is not a monitored alarm or guaranteed alert service.

Camera lights use native On/Off. Halo reports fresh light state and motion shutoff
interval when supplied; motion configuration stays in Ring. Halo adds no indefinite
hold or repeated On keepalive. Verify whether a particular camera's manual On
survives its motion timeout before relying on physical-switch automation.

Standalone Smart Lighting offers finite On durations (30 seconds, 1, 5 or 15
minutes). **Return to automatic** releases the override; Ring motion/schedules
may still keep it on. Group Off leaves future automation available, and aggregate
state does not prove all members match.

Keypad **Brightness lock** starts locked when enabled, survives restart and blocks
Halo/HomeKit light writes. It cannot block Ring firmware/app changes. Brightness
means configured level, not currently illuminated LEDs. Motion requires a qualified
proximity event. Camera siren On remains bounded to 30 seconds; Chime sound tests
require separate permission/confirmation. Uncertain commands are not automatically
replayed, and acknowledgement alone is not physical confirmation.

### Camera control from scripts

For compatibility, `halo-server camera-control` exits 0 after receiving a
valid response, including a rejection or an unknown outcome. Scripts can
request separate exit codes for light and siren commands with `--strict-exit`.
Both modes print the same JSON receipt.

| Strict exit code | Meaning |
| --- | --- |
| 0 | `accepted` means the command was accepted. Verify the physical result separately. |
| 3 | `rejected` means the command was refused. Check the receipt's `code`. |
| 4 | `unknown` means the command may have taken effect. Obtain a fresh observation before making another decision. |
| 1 or 2 | A client, daemon or argument error prevented a valid receipt. |

For example, to request Siren Off for camera 42 and retain the result in a
shell script, run the command once and capture its exit code.

```sh
status=0
receipt=$(halo-server camera-control 42 siren off --strict-exit) || status=$?
printf '%s\n' "$receipt"
```

Do not automatically retry a command on a nonzero exit. If delivery is
uncertain, check the current camera state first.

## Network and private data

| Service | Default/allocation | Scope |
| --- | --- | --- |
| Owner web | HTTPS TCP **18444**, initially `127.0.0.1` | LAN binding explicit |
| Owner administration | Unix socket `admin.sock` | Same local user |
| HomeKit discovery | mDNS/Bonjour | Reachable controller/home hub LAN |
| HomeKit accessories | Stable preferred TCP port per camera and bridge | Halo tries another port if the preferred one is unavailable |
| HomeKit Data Stream (HDS) | Dynamic TCP port | Reachable controller/home hub path |
| HomeKit media | Negotiated UDP/SRTP | Reachable controller/home hub path |
| Compatibility API | `127.0.0.1:18443` HTTP/WebSocket | Authenticated loopback |
| Compatibility RTSP | `127.0.0.1:18554` | Digest-authenticated loopback |

Web port changes do not change HomeKit ports. Guest isolation/VLAN/VPN routing can
affect discovery/playback. Compatibility consumers such as Scrypted must share
Halo's network namespace; these plugin/RTSP listeners do not offer TLS-protected
remote access and should not be publicly forwarded.

Modes are `homekit` (native Apple Home), `ring-only` (administration/Ring session),
`compatibility` (plugin/RTSP), or `dual` (both paths). The latter two require source
GStreamer dependencies. `config get` separates saved/applied settings; `config set`
does not restart automatically. A daemon `--mode` flag affects only that run.

State defaults to `${XDG_STATE_HOME:-$HOME/.local/state}/halo-server`, containing
credentials, identities, pairings/preferences and web authentication/TLS. Keep it
private and owned by the service user; do not copy pairings to another running
instance. Runtime sockets use `$XDG_RUNTIME_DIR/halo-server`, then
`/run/user/$UID/halo-server` if available, otherwise private
`/tmp/halo-server-runtime-$UID`. Place path overrides after the top-level command:

```sh
halo-server homekit --state-directory /private/state --runtime-directory /private/run list
halo-server web --state-directory /private/state --runtime-directory /private/run access
```

Managed launchers bind canonical state. Code rollback does not restore old data.
Backups contain secrets; restoring old pairing/pending-operation state is not an
ordinary upgrade recovery step.

## Operations and troubleshooting

For managed updates, verify/stage the matching archive, close terminal clients,
and let controls settle. Use the current selection revision:

```sh
/absolute/halo-prefix/bin/halo-release \
  --state-directory /absolute/canonical/halo-state \
  activate --release-id NEW_RELEASE_ID --manifest-sha256 NEW_MANIFEST_SHA256 \
  --expected-revision CURRENT_REVISION
```

Activation stops the daemon and web service before switching code. It preserves
each service's startup setting and restarts services that were running. It also
tries to start a failed service or an enabled but inactive daemon. Wait for busy
work to finish. Never delete locks or edit immutable releases.
`halo-release rollback --expected-revision CURRENT_REVISION`
selects compatible previous code with current data. Minimum reader versions still
apply. Follow the [activation guide](managed-release-activation.md).

For source updates, stop daemon/companion, update source, repeat locked dependency
sync and both builds, check diagnostics and restart with the same owner/state.
Do not mix source and managed launch methods.

Lost web password: `halo-server web reset --yes` issues a new setup code and revokes
web authentication while preserving Ring, pairings and preferences. Choose a new
password privately and use `admin`. Pairing reset is a separate action.

```sh
halo-server status
halo-server config get
halo-server doctor
halo-server doctor --probe
halo-server support --output ./halo-support.json
```

Support creates a new private file excluding credentials, codes, footage, signed
URLs, account email and private home paths. Review other attachments separately.

| Symptom | Check first |
| --- | --- |
| Web unavailable | Companion health, `web access`, port/address/certificate |
| Blank/stale page after update | Reload, selected release and companion health; current HTML is uncached |
| Ring disconnected | Settings/event health; reauthenticate only if required |
| Selected camera absent | Mode, codec/adapter readiness, publication; selection is not pairing |
| Code reveal unavailable | Already-paired cameras need no new code; unknown status needs refresh/healthy adapter |
| Preview/live failure | Source, privacy, push health and HomeKit network path |
| No HKSV clips | Halo permission, privacy, Apple settings/account/hub, format selection, fresh event and matching recording request |
| Out-of-date sensor | Monitoring, hub/location connectivity and freshness |
| Control unavailable | Opt-in, owner role, fresh state and keypad lock |
| Uncertain command | Inspect current state/existing operation instead of repeating it |
| Managed failure after OS update | Requalify host/interpreter/libraries; do not disable integrity checks |
| Pairing recovery marker | Preserve files/marker for explicit recovery rather than deleting them |

Activity is bounded recent activity, not a permanent audit. [Stream diagnostics](engineering/bounded-stream-diagnostics.md)
can capture private excerpts/timing for coordinated investigation; those are
separate from sanitized support exports and need deliberate owner handling.

## Development and documentation

```sh
uv lock --check
uv run --frozen pytest
uv run --frozen ruff check --no-cache src tests scripts
uv run --frozen ruff format --check --no-cache src tests scripts
uv build --out-dir dist
```

Run `npm run check`, `npm run build`, `npm test` in `homekit-adapter`, and
`npm run verify` in `web-ui`. Full Python tests need the system media packages
and built adapter. To reproduce the four [CI](../.github/workflows/ci.yml)
groups from the repository root, use the project virtual environment.

```sh
(
  set -e
  export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
  evidence=$(mktemp -d)
  echo "$evidence"
  .venv/bin/python scripts/ci_test_groups.py collect --output-dir "$evidence"
  for group in group-1 group-2 group-3 group-4; do
    .venv/bin/python scripts/ci_test_groups.py run --group "$group" --output-dir "$evidence"
  done
  .venv/bin/python scripts/ci_test_groups.py verify --output-dir "$evidence"
)
```

Each JUnit case carries its exact pytest ID. Full CI requires each collected
case to pass exactly once. The verifier lists skipped IDs and reasons and fails
the check if any were skipped. Each group's `*.warnings.json` separates warnings
reported inside dependency packages from those reported elsewhere.
CI also checks advisories and runs the [browser suite](web-interface.md#build-and-local-setup)
against the installed wheel. Physical devices, playback and notifications still
need separate acceptance checks.

| Document | Details |
| --- | --- |
| [Current HomeKit status](direct-homekit-status.md#current-source-and-verification) | Source pins, upgrade gate, local verification and remaining hardware checks |
| [Owner administration](owner-administration.md) | CLI/TUI, selection, pairing and diagnostics |
| [Web interface](web-interface.md) | TLS, enrollment, sessions and UI behavior |
| [Managed releases](managed-releases.md) | Trust, qualification and offline assembly |
| [Release activation](managed-release-activation.md) | Services, upgrades, rollback/removal |
| [HomeKit acceptance](homekit-acceptance.md) | Physical verification checklist |
| [Non-camera acceptance](noncamera-acceptance.md) | Device-family/control verification |
| [Engineering notes](engineering/README.md) | Dated research, decisions and test evidence |
| [Adapter internals](../homekit-adapter/README.md) | HAP dependency, protocol and media contracts |

Historical notes/runbooks retain candidate-specific versions and pending
checklists; they are not the current installed-version report. Check your launcher,
status and release receipt. Halo is an independent GPL-3.0-or-later project.
Ring/Apple services and policies can change independently. Use [GitHub Issues](https://github.com/JamesFromFL/halo-server/issues)
with version/release, platform, model, expected behavior and a sanitized report.

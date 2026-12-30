# Halo Server browser interface

The owner console uses the same visual language as Halo GTK. It manages Halo's
existing Ring connection and HomeKit cameras through the private daemon API.
Opening the console does not open cameras, request snapshots, or enable recording.

The console runs as a separate HTTPS companion. The daemon remains the owner of
Ring credentials, devices, events, media, and HomeKit pairing. Both processes run
under the same local user; the process boundary provides independent recovery,
not protection from arbitrary code running as that user.

This first web companion and its managed service lifecycle are qualified on
Linux. Physical Firefox/iPhone certificate onboarding and the live server pilot
are separate acceptance steps. The existing experimental macOS label does not
qualify this web TLS implementation there.

## Build and local setup

Build the static browser assets before packaging Halo:

```sh
cd web-ui
npm ci --ignore-scripts --no-audit --no-fund
npm run check
npm test
npm run build
cd ..
```

The lockfile pins the build dependencies. The resulting assets are bundled in
the Python package; the running interface needs no frontend Node process, CDN,
remote font, or dependency download. Existing managed release qualification
still applies to the Python daemon and HAP adapter.

The browser suite starts a temporary HTTPS companion with seven synthetic
cameras, uses the real owner API, and checks that viewing the interface never
opens media. It also runs the shell, pairing, cached upgrade and specialized
device workflows. Run both engines from the repository root after building
the console and installing the pinned Playwright browsers.

```sh
(cd web-ui && npm exec -- playwright install chromium firefox)
python scripts/check_web_suite.py --browser chromium --output /tmp/halo-browser-evidence
python scripts/check_web_suite.py --browser firefox --output /tmp/halo-browser-evidence
```

The suite separates evidence by browser and workflow. CI adds `--installed`
in an isolated environment containing the built wheel. The standalone device
fixtures then serve that wheel's console assets. The non-camera test checks
that a camera detail view reads controls, pairing, privacy, recording and
selection once on entry and once at ten seconds. A battery update between
those reads must not trigger another request.

For a focused HTTPS check, run the individual driver.

```sh
python scripts/check_web_browser.py --output /tmp/halo-browser-evidence
python scripts/check_web_pairing_browser.py --output /tmp/halo-pairing-evidence
python scripts/check_web_upgrade_browser.py --output /tmp/halo-upgrade-evidence
```

The pairing regression uses real HTTPS, password
verification and status events with synthetic pairing metadata. It checks that
a password-confirmed reveal survives session rotation and still clears when
visibility, navigation or authentication changes. All fixtures use synthetic
accounts. Set `HALO_BROWSER=firefox` to run an individual driver in Firefox.
Chromium remains the default. The
upgrade harness keeps the browser cache across a server change and verifies an
ordinary reload even when release files share identical sizes and timestamps.

Prepare loopback-only access from the local owner's terminal:

```sh
halo-server web configure
halo-server web setup
halo-server web
```

`configure` prints the HTTPS URL and certificate fingerprint. `setup` prints a
ten-minute, single-use enrollment code. Open the console, use the fixed owner
username **`admin`**, enter the enrollment code, and choose a **Halo web password**
privately in the browser. The password must contain 15–128 characters. There is
no default password, and the Halo password is separate from the Ring password.
The username is exactly lowercase `admin`; it is a public account name, not a
second secret. This console currently has one owner account.

Do not share the enrollment code or put it in a URL, screenshot, journal, or chat.
Keep using the existing Ring session when it is already connected. If you already
created a Halo web password on an earlier release, sign in with `admin` and that
same password after upgrading. No new enrollment or password reset is required.

The default HTTPS port is **18444**, and the initial address is
`https://127.0.0.1:18444`. The port can be overridden with `--port` during
configuration. Local-network binding requires explicit owner configuration, for
example:

```sh
halo-server web configure --host 192.168.1.20 --canonical-host 192.168.1.20 --allow-lan
```

Use the server's actual LAN address. The generated certificate identifies the
configured hostname/address. Establish trust using the fingerprint received
through the local terminal or your trusted SSH connection before entering any
credentials. A self-signed leaf is not automatically trusted by Firefox or
iPhone Safari. Physical-device certificate onboarding remains a deployment
acceptance check; a synthetic browser test does not qualify that workflow.
Halo does not install a local certificate authority or expose an internet service.

Changing the certificate hostname after initial setup requires the explicit
`--renew-certificate` option. This changes the fingerprint and requires renewed
browser trust. To use an existing trusted certificate instead, import the
matching PEM files locally with `halo-server web certificate --certificate
/private/server-cert.pem --private-key /private/server-key.pem`. Never place the
private key in the repository or transfer it through the browser interface.

Use `halo-server web access` to inspect the configured access information. Path
overrides belong immediately after `web`, before the subcommand. The web settings,
password verifier, and TLS key live in a separate private `web` directory under
Halo's state directory.

### Renew a web certificate

The generated certificate lasts 365 days. Starting 30 days before it expires,
the console, `halo-server web access` and `halo-server doctor` warn the owner.
The console checks the certificate it is serving. The local commands check the
saved certificate, which can differ while a web restart is pending.

To replace a generated certificate, run `halo-server web configure --renew-certificate`
locally. Using this flag alone keeps the saved address, port, hostname and LAN
choice. If you use a custom state directory, include `--state-directory PATH`
after `web`. For an imported certificate, renew with its issuer and import the
replacement instead. Apply the change by restarting only the web companion.
Verify the new fingerprint through the trusted terminal before accepting it
in a browser. Halo never renews the certificate automatically. After expiry
the companion requires a valid certificate to start.

## Managed installations and recovery

The managed companion unit is `halo-server-web.service`. It is independent of
`halo-server.service`, so stopping the daemon does not remove the recovery UI.
Release activation must retire both owners before switching immutable releases.
The release operator preserves each unit's enabled and active state separately.
Rollback to an older release without the web command suppresses web startup and
retains its desired state for a later compatible upgrade.

Install the unit through the managed release operator's `--install-web-unit`
option. That option does not implicitly start or enable a previously inactive
companion. Complete local web configuration before deliberately enabling it.
Do not hand-edit generated managed units; custom units are refused during
managed changes rather than overwritten.

If release maintenance cannot drain an outstanding browser operation, activation
stops before changing the selected release. The console remains readable but
pauses new changes. Retry the release operation after the outstanding work settles.
To abandon maintenance, inspect the owner health socket's `pending_operations`
count; once it is zero, locally restart only `halo-server-web.service`. Do not
force a restart while a possibly-sent operation is still running. This recovery
does not restart cameras or discard pairing data.

The browser's **Restart Halo** action only restarts the managed daemon. It
requires confirmation, temporarily interrupts camera access, and verifies the
new daemon instance before reporting completion. A missing response is an
uncertain operation, not permission to repeat it. Software installation and
release activation remain owner-terminal operations.

If the web password is lost, run:

```sh
halo-server web reset --yes
```

This revokes web authentication and issues a new enrollment code. Use `admin`
and choose a replacement password privately in the browser. Recovery preserves
Ring credentials, HomeKit pairing, device selection, and recording preferences.

The fixed owner username preserves the stored password format. Managed releases
with support for emptied registries after owner reclamation require reader 19. The
release operator rejects rollback to older readers after the floor advances.
A compatible rollback keeps the current password and other mutable state.

## Everyday use

The console shares one small live summary and reads additional pages of
inventory and activity when a screen needs them. Reconnecting clients receive
a current summary. When the account or inventory changes during a read, the
console discards the outdated pages and retries with the next observation.

When opening an authenticator app, leave the Settings page open. Returning
to the same signed-in tab offers **Resume verification**. Halo clears sensitive
inputs while hidden. The original five-minute deadline and attempt limit
remain in force. Account or session changes require a fresh sign-in flow.
Managed restart asks for your Halo password before sending the command.
Compatibility fields are locked while a save is in progress.

- **Overview** shows current daemon, Ring event, and HomeKit publication facts.
  It reports unavailable alerts and publication separately from web availability.
  The companion measures the age of each observation. The browser uses elapsed
  time since receipt and treats a 15-second-old observation as stale even when
  its own clock differs from the server clock.
- **Devices** lists current cameras and their evidenced capabilities. Selection,
  publication, pairing, source availability, and recording are separate states.
  **Needs attention** includes unavailable sources and selected cameras with
  blocked access, unconfirmed publication or delivery failures. Camera details
  refresh independently on relevant changes and every ten seconds while open.
- **Integrations** manages the existing HomeKit integration. Selecting a camera
  does not mean it has been paired or that live viewing has been tested.
- **Activity** shows the most recent 256 session entries. It clears on account
  change and daemon restart. Repeated deliveries of one physical event count
  once. A requested operation and its outcome are separate from an observed
  device event. Device labels follow the current catalog across renames.
- **Diagnostics** runs bounded Halo Doctor checks and downloads an allowlisted
  support report. Advanced probes are explicit actions.
- **Settings** separates saved and applied configuration. Saving never restarts
  Halo automatically, and conflicts preserve the owner's draft.

Pairing codes are available only for a camera or Halo Bridge confirmed to be
unpaired. Already-paired accessories show **Already paired** instead of prompting
for a password; an unknown pairing status requires a refresh. A setup code is not
needed to keep using the current Apple Home. To move an accessory to another Home,
remove it from its current Apple Home first, and explicitly reset its Halo pairing
only if it remains paired. The interface never resets a pairing automatically.
Available pairing codes require explicit reveal and recent web authentication. They are
hidden after one minute, navigation, logout, or a relevant authority change.
Hiding a code does not rotate it. Reset affects one explicitly named camera and
may temporarily interrupt the HomeKit adapter. Resume an existing pending reset
by its original operation ID rather than starting another reset.

Camera light and siren responses distinguish accepted, rejected, and unknown outcomes.
Check the device itself if you need to verify a command took effect. The siren
request lasts up to 30 seconds.

**Stop** remains available while camera details load, settings save or a siren
start is pending, provided Halo still has current information for that camera.
Stop cancels queued starts for the same camera. If a start has already reached
Ring, Halo orders Stop after it. Check the separate **Siren Stop request** result
if you see responses for both actions.

The browser and managed daemon restart journals retain pending and uncertain
requests. When old completed receipts expire, Halo keeps their UUIDs in private
`*-expired-*.json` files and rejects those IDs if they appear again. Preserve
those files with their journals when backing up or moving state. The UUID index
grows with completed operations. It holds no command parameters or results.

Each web journal can hold up to 4,096 unresolved requests within its 4 MiB
limit. **Overview** and **Diagnostics** report when the journal is full or a
receipt cannot be saved. The console stays readable. Stop uses its own journal
and remains available if the ordinary journal is full. If Halo cannot record a
new Stop request, it cannot send it. Halo never automatically retries an
uncertain command.

### Event recording

Under **Devices → camera → Recording**, turn on **Allow HomeKit event recording**
and confirm the permission for that camera. Any selected video-capable camera is
eligible, including battery-powered and unrecognized models. Choose recording
and audio separately in Apple Home.

Halo opens a recording stream only after a fresh Ring event passes privacy checks
and Apple Home requests the matching recording. Permission, notification delivery
and format selection alone open no recording stream. There is no idle capture
or guaranteed pre-event footage. A clip can miss the start of the event.

**Recording status** reflects the last device refresh.

| Status | Meaning |
| --- | --- |
| Disabled | Halo's event recording permission is off. |
| Unavailable | Check video availability, privacy, and the current recording and audio selections in Apple Home. |
| Waiting for Apple Home format | The Home hub has yet to select a recording format. |
| Waiting for event | Halo can accept a new eligible event. A matching request is still required. |
| Unknown | Refresh camera details to get a current, recognized status. |

Expand **Recording activity** to see which steps Halo observed for this
camera. The panel shows a five-minute session reference, stage offsets relative
to the Ring event, available history and a bounded failure reason when known.
Use the [cold-start trial](homekit-acceptance.md#record-one-cold-start-trial)
to measure actual opening loss in a playable clip. The panel
keeps no pictures, audio, pairing codes or event payloads.

- A restored format came from saved settings. It cannot confirm a new write by the hub.
- An offered event allows one matching request. It does not start a stream.
- First video and audio measure how long Halo waited for usable source samples
  after the Ring trigger. A missing measurement means there is no observation.
- A sent fragment reached the adapter. Acknowledgment means the Home hub
  acknowledged the final transfer. Apple Home still decides whether to save it.
- A cleanup failure leaves release unconfirmed. Stop testing and verify that
  all source sessions have ended before another attempt.

HomeKit Secure Video is experimental. Check the Apple Home timeline and play
the clip with sound to confirm delivery.

### Camera privacy

In **Devices → camera → Privacy**, Halo follows Ring's camera privacy settings by
default. Live View and motion recording are separate permissions: disabling Ring
motion detection blocks event recording and snapshots, while manual viewing
can remain available if Ring still permits Live View. Recording capture also needs
Live View permission because it uses the same upstream connection. Missing or stale
Ring permissions block the affected access rather than assuming consent. Settings
normally propagate on the next inventory refresh (up to about a minute); the last
successful Ring observation expires after two minutes.
Ring's audio privacy setting also gates the camera microphone in live and recorded
media; HomeKit's microphone and recording-audio permissions remain additional gates.

**HomeKit-managed privacy** is an explicit, password-confirmed choice for each
camera. In the Ring app, allow Live View and enable motion detection/recording in
every mode you intend to use; then choose when the camera may stream or record in
Apple Home. Halo still enforces Apple's camera, microphone, snapshot and recording
permissions. The setting only changes Halo's admission of HomeKit requests: it
does not change Ring settings or Ring cloud recordings, enable HKSV by itself,
or bypass a restriction enforced by Ring. Other integrations continue to follow
Ring privacy settings. Subscription status is not guessed from an alarm mode or
used to silently enable this override.

Saved privacy choices and current source permissions are displayed separately.
Changing a choice retires existing media authority and old snapshot/history data;
returning permission does not revive an old request. Pairings and other cameras'
saved choices are preserved. Opening this settings page never starts a camera.

## Scope

The interface manages cameras, non-camera monitoring, Halo Bridge imports,
guarded Ring Alarm mode controls, individual Ring Smart Lighting, optional lighting
groups and qualified Chime settings/actions. Brightness, additional hardware
families and other ecosystems require further qualification. It does not automatically preview or play video,
browse arbitrary files, expose raw logs, or provide browser-driven software updates.

## Halo Bridge for non-camera devices

Enable read-only monitoring in Devices, prepare the Halo Bridge import preferences,
and select supported sensors. Then use **Integrations → Halo Bridge → Connect Halo Bridge to
Apple Home** to explicitly enable publication. Saved import preferences alone do
not publish. One bridge pairing brings its selected contact, motion, leak, smoke,
carbon monoxide, Ring Alarm and qualified physical Beams light services into Apple
Home; each camera retains its own pairing. Importing an alarm or light exposes
observed state and does not enable control.

Reveal the bridge setup code after confirming the Halo password. The code is
short-lived and disappears when the page or account changes. Reset pairing only
when intentionally replacing the Apple Home association. A reset disables bridge
publication before deleting its pairing; cameras and other account identities are
preserved. An interrupted reset offers **Resume reset**, using the original
operation. After completion, remove the old bridge from Apple Home, explicitly
reconnect publication and pair again.

Unavailable or stale readings produce a HomeKit fault rather than a fabricated
closed/dry/clear/disarmed/off state. Installed and physical qualification is pending.

Open the security panel in Devices to see its observed mode, entry/exit/alarm phase,
Ring account authority and pending or uncertain command status. **Allow normal
alarm controls** is a separate, password-confirmed preference for that account and
location. It permits Home, Away and Disarmed requests from Halo and the paired
Apple Home bridge. Disabling remains available without recent password confirmation.
No mode is changed by enabling the preference, restarting, or importing a device.

Halo requires explicit Ring owner-role evidence and fresh panel state. Ring still
enforces account and subscription permissions; unknown or shared roles currently
remain read-only. Web mode changes require confirmation and recent authentication.
Halo checks the latest fresh panel report before confirming success. If the
panel changes back or goes offline before confirmation, the result is uncertain.
Check the observed state. Halo never automatically replays the command.

Arming cannot bypass open/faulted sensors, and Night mode is not mapped to another
mode. Panic, emergency dispatch, siren activation and active-alarm cancellation
remain blocked. Use the Ring app or keypad for an active alarm or a bypass flow.

## Individual Smart Lighting controls

Open a supported Beams light in Devices to see its actual reported state and
control authority. **Allow light controls** defaults off. Choose an On duration
of 30 seconds, 1 minute, 5 minutes or 15 minutes, then **Apply light preferences**.
The default duration is 1 minute. Enabling requires password confirmation; saving
preferences does not switch the light. The saved duration applies to both Halo
and Apple Home. Ordinary light actions do not require another password prompt.

**Return to automatic** releases Ring's manual On override. Apple Home's Off
request has this same meaning: motion rules, schedules or another controller may
keep or turn the light on. Halo shows the actual reported On/Off state separately
and does not invent an Off value or a shutoff countdown. Confirmation requires a
fresh matching state report; a return-to-automatic request can remain uncertain
while Ring still reports On. The On duration is a bounded request to Ring, not a
guaranteed physical shutoff time.

Controls require a known physical Beams model, an unambiguous bridge match,
explicit owner role, current state and the saved opt-in. Unknown or shared roles
remain read-only in this implementation. This is Halo's current qualification
boundary; Ring itself supports some shared-user lighting controls. An uncertain
command is never automatically resent. **Check outcome** retrieves the existing
operation; use newer observed state to resolve an old receipt only when Halo
offers that action. Disabling controls preserves monitoring and HomeKit identity.

Brightness is unavailable for individual lights. Camera-integrated lights keep
their own controls. Commands for separate Beams lights can run together.
Halo blocks conflicting commands for the same light or overlapping groups.
If Halo cannot establish which Beams lights belong to a group, it treats lights
at that location as possible members and requests fresh reports after a change.

## Lighting groups

Groups appear separately from individual lights. **Allow light controls** uses
the same finite On duration preferences, but **Turn off group** sends Ring's group
Off request. It does not disable future motion, schedules or linked behavior.
The displayed state is Ring's group aggregate, not a claim that every member
agrees. Halo obtains a fresh group report to confirm a command and never copies a
group result into camera or individual-light observations.

Every member needs an exact current ownership match before group control is
available. Missing or mixed ownership remains read-only. Groups need explicit
individual inclusion in Halo Bridge even when auto-import is enabled, avoiding
automatic duplicate physical-light and group tiles. Import and control permission
are independent. Changed membership or authority invalidates an older command.

## Chimes

Open a qualified legacy Chime in Devices and enable **Allow Chime controls** after
password confirmation. Volume, snooze/clear and automatic nightlight preferences
apply only when submitted. Missing source values remain unknown. Automatic
nightlight enables Ring's ambient-light behavior; it is not a report of lamp power.
These settings are managed in Halo, with no fabricated HomeKit accessory control.

Sound tests require their own permission, a deliberate confirmation and recent
password authentication. An accepted request means Ring accepted the HTTP request,
not that playback finished. After listening, acknowledge that the sound stopped
to release Halo's session-scoped sound latch. This acknowledgement is local and
does not send another sound request. A restart cannot prove playback completion.

Saving permissions, discovery and pairing never play a sound. Submitted commands
are not automatically replayed after connection loss; use the existing operation
and current observed state to inspect an uncertain outcome. Tone changes and
newer Chime models require additional qualification.

See the [deployment and acceptance guide](noncamera-acceptance.md) for the first
server/device pilot and remaining qualification boundaries.

## Interface recovery

The HTML entry point always serves the current release with `Cache-Control:
no-store`; content-addressed scripts remain cacheable. This prevents an old
HTML page from referencing scripts removed during an upgrade. If a script fails
to load, the page retains a reload link. If a page fails while rendering, an
error panel offers retry/reload while the server continues running.

A missing daemon observation is labeled unavailable, not an empty device list.
Refresh controls show when a read is in progress. Older reads and responses from
a retired account or page cannot replace newer observations. See the
[November 14 web UI audit](engineering/web-ui-audit-2026-11-14.md) for the
confirmed defects, regression coverage and remaining acceptance boundaries.

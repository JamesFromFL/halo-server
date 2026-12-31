# Direct HomeKit implementation status

## Current source and verification

Halo uses **`2.3.0-halo.2`** of `@homebridge/hap-nodejs` for both the camera
and device adapters. Python owns the Ring session, push events, shared camera
capture, audio and talkback. The Node adapters publish accessories and handle
the Apple protocols. Direct HomeKit works independently of the optional plugin
and RTSP service. A fresh source checkout defaults to `homekit`. Existing saved
modes take precedence.

The source pins `ring-doorbell==0.11.2`, `aiortc==1.15.0`, `aioice==0.10.2`
and `av==17.1.0`.
Before changing HAP, run the [vendor upgrade gate](../homekit-adapter/vendor/README.md#reproduce-and-maintain)
from the repository root on the qualified toolchain.

```sh
python tools/build_hap_dependency.py --fetch --verify
```

For `2.3.0-halo.2`, two clean builds matched the committed archive. The
complete upstream suite passed 1,043 tests across 34 files, including IPv6
loopback. All 378 guarded adapter tests passed after a fresh installation,
including pairing continuity, event scheduling and cancellation. No external
network attempts were recorded by the adapter tests.

**Hardware acceptance remains pending.** Check the actual release on the
target server before using the [camera checklist](homekit-acceptance.md) or
[Halo Bridge checklist](noncamera-acceptance.md). The local test run used
synthetic identities. It cannot establish playback quality, speaker behavior,
timeline clips or phone notification delivery.

## Ring live stream startup

Halo gathers ICE candidates before sending the offer to Ring. On hosts with
multiple interfaces, one unanswered STUN request could delay both tracks by
five seconds even after other paths responded. Halo keeps all local addresses
that bind successfully. Each transport waits up to five seconds for its first
STUN mapping, then allows up to 100 ms for other replies within the same deadline.
It finishes immediately if every request settles. A mapping that arrives after
the window closes is omitted from that offer. TURN and host-only configurations
use the library's normal gathering behavior.

The [loopback regression](../tests/test_ring_ice_integration.py) checks the
actual audio and video offer sent to a simulated Ring device. The
[gathering tests](../tests/test_ring_ice.py) cover slow paths, cancellation,
cleanup and compatibility with the pinned libraries.

## Doorbell Pro 2 live picture

The Doorbell Pro 2 (`lpd_v4`) supplies a square live image. Both HomeKit
stream services offer 320 × 320 at 15 fps and square sizes of 480, 640,
720, 960 and 1080 at 30 fps. They retain 320 × 240 at 15 fps for watch
compatibility. Other camera models keep their existing live formats.
The Pro 2 stream characteristics include the supported sizes in their
descriptions so HomeKit signals a configuration change to paired controllers
when the list changes. Rebuilding the same list keeps the configuration
number stable.

Home selects width, height and frame rate, with the aspect ratio implicit
in the dimensions. Halo uses the selected size for every advertised format.
Some paired controllers still select an older landscape size outside the
Pro 2 list, even after a configuration update. For those four sizes only,
Halo uses the largest advertised square within the requested pixel count
and H.264 macroblock budget.

| Home live request | Pro 2 encoded picture |
| --- | --- |
| 640 × 360 or 640 × 480 | 480 × 480 |
| 1280 × 720 | 960 × 960 |
| 1920 × 1080 | 1080 × 1080 |

This compatibility fallback can produce a taller frame than Home requested.
It keeps the bitrate, frame rate limit, profile, level and transport settings.
The live diagnostics retain Home's request in `video_format` and report
the observed H.264 dimensions in `actual_source_format` and
`actual_output_format`. The controller determines the player layout.

At 480 × 480 and 960 × 960 with a live limit of 299 kbps or less,
Halo reserves about 30% of the one-second bitrate budget for bursts
and gives full reference frames more bits relative to predicted frames.
This leaves less sustained bitrate for complex motion. The
[picture quality tests](../tests/test_video_square_quality.py) compare
on-demand and periodic refreshes, and the
[wire tests](../tests/test_video_wire_encoder.py) check timing and packet sizes.

Snapshots follow the requested JPEG dimensions. Secure Video recording
separately offers 1280 × 720 and 1920 × 1080 at 15, 24 and 30 fps. Fitting
the full square source into these frames leaves 720 × 720 or 1080 × 1080
pixels for the picture, respectively, with padding on both sides.
The [adapter tests](../homekit-adapter/test/accessories.test.ts) read both
stream characteristics. The [live tests](../tests/test_homekit_live.py)
decode the transmitted video across a resolution change, and the
[video tests](../tests/test_media_transcode.py) verify all four edges.

## Current recording policy

Each distinct fresh authorized trigger permits one recording attempt when
Apple Home requests a matching recording for that camera. Startup, preferences,
status reads and Ring events alone open no recording streams. There is no idle
recording source or guaranteed pre-event history. See the
[one-camera recording check](homekit-acceptance.md#hksv-event-recording).

## Historical implementation records

The following milestones record their original dependency versions, deployment
observations and test boundaries. For the installed version use the server's
release receipt and [activation procedure](managed-release-activation.md).

The 2026-10-28 engineering record identified the foundation as
`798b7173ad9e8fbcbe655eb692a709b17cafcc87`. S05 was recorded as
`16c5aeda589d8d59886450b74018104b49ee616d`. S06 is committed locally as
`7b735aaf13638decb1ad839bc3c5099658e72748`. S07 is committed locally as
`d89ad9436a0e3cd354cb8b9870e867ff81071559`. S08 is committed locally as
`90c8832f8ef317117e9dc633f51f194b1df7ae76`. S09 is committed locally as
`17077c7182e863b1dd0881f526fb92e433ccf136`. S10 is committed locally as
`e115f11344edf1ea08fce474163f5410c37b3da1`. S11 is committed as `1b70c1ea67c01b9fe9a103ed0d87f644f78ba361`; S12 builds on those commits.

The 2026-11-02 source candidate used HAP `2.3.0-halo.1`. The S12 and S14
sections below name the original dependencies at those milestones.

The 2026-11-02 media pilot was installed with pairing preserved and HKSV off. It
contained the comparative receiver/lifecycle fixes while deliberately retaining
HAP 2.2.3-halo.2 for the first playback experiment. Its exact hybrid source,
target-runtime qualification and deployment identity are recorded in the
[comparative repair notes](engineering/comparative-repairs-2026-11-02.md).
Smooth physical Apple playback was not established for this pilot.

## Implemented foundation

- S01: transactional SDK inventory refresh preserves surviving wrappers, retires
  confirmed replacements, and keeps the last good inventory on partial failure.
  Credential restoration is fenced before disk reads. Account publication has a
  runtime authority scope. Old observations and replay cursors are retired on
  account changes; an event cannot be relabeled into a replacement account.
- S02: pending acquisitions retain admission until worker-thread completion and
  compensating release. Retiring receivers remain owned after a stop timeout.
  Speaker and live consumer budgets apply at the shared lease coordinator.
  Per-attempt media reset/fencing and useful-video startup/stall detection prevent
  audio, signaling success, or nondecodable video from masking a failed feed.
- S03: plugin revocation reaches the actual queued operation admission and each
  private delivery. Requests and connection retirement are tracked and bounded.
  Snapshot limits apply during authenticated HTTP reads, not after an eager SDK
  download. Administration uses bounded request/response framing and joined
  connection cleanup. External TUI text is literal; invalid timestamps, stale
  account rows and transient revealed bearer tokens are handled safely.
- S04 groundwork: compatible security dependency refresh, exact native media
  pins and explicit SRTP dependency; pinned released HAP/Node/TypeScript graph.
  Runtime and tooling advisory applicability are recorded separately in CI.
  The selected pair is aiortc 1.15.0 / PyAV 17.1.0, with exact guarded contracts
  revalidated in an isolated variant before adoption. PyAV 19 is outside aiortc's
  supported range and drops the project's Python 3.11 floor.
- S05: validated operating modes and revision-checked private configuration;
  bounded immutable inventory, source format, capability evidence and privacy
  inputs; and one native service facade over the existing account/capture/speaker
  owners. Native live, snapshot, talkback and control admission are scoped by
  account, source wrapper, adapter boot and privacy generation. Capture consumers,
  timestamp math, the Ring receiver and direct imports remain GI-free. Private
  control v1 defines strict scoped requests/replies and separate typed binary
  headers; public plugin v2/v3 schemas and fixtures remain unchanged.
- S06: service-owned adapter startup with visible missing-resource health;
  inherited private control and bulk channels; bounded scoped request maps,
  heartbeat, crash budgets, boot retirement and joined TERM/KILL cleanup. The
  compiled Node session now drives native inventory, policy and synthetic camera
  delegates. Typed binary transfers enforce authorization, exact lengths,
  sequencing, two-chunk credit and owned consumer/producer cleanup. The adapter
  does not yet publish accessories.

Initial Ring restoration runs in an owned background task so local administration
is available while the network is slow. Pending authentication is retired during
shutdown. OS-level filesystem operations and cancellation-suppressing native work
cannot be force-killed as Python threads; ownership is retained and incomplete
cleanup is reported rather than admitting another upstream.

## S05 service contract and operating modes

New source installations default to `homekit` when the configuration is missing.
Saved modes survive upgrades. Choose `compatibility` explicitly for plugin and
RTSP listeners, `dual` for both paths, or `ring-only` to disable both media
integrations. The CLI accepts `daemon --mode`
as an override for that launch. Overrides do not silently save settings. The
private version-1 `configuration.json` store uses revision compare-and-swap,
owner-only regular files, no-follow directory traversal, atomic replacement,
file/directory fsync and visible corruption/conflict/uncertain-durability errors.
The future settings interface will use this store; no TUI editor is added here.
`homekit` and `dual` report `control_ready` with
`recording_transport_unavailable` once control and native sample qualifications
are ready (`recording_output_unavailable` if the native recording probe fails); missing compiled
resources remain visibly degraded. Selected accessories can publish only after native output qualification. The
complete owner pairing/settings interface is still S13.

The facade starts with no selected cameras and unsynchronized, deny-all policy.
A current adapter boot explicitly selects current source scopes, then applies
policy. Every policy change advances privacy generation and retires existing
claims. Logout/replacement detaches the boot. Inventory refresh reconciles old
wrappers, while metadata-only changes preserve their generation. Account display
names, Ring credentials and SDK objects never appear in native inventory.
Observed media format and audio capability stay unknown until measured; capability
labels distinguish SDK reports from Halo's exact-kind compatibility overrides.
Both native HomeKit and the device list report reachability only when Ring
explicitly reports `online` or `offline`. Push enrollment diagnostics count
literal `subscribed` and `subscribed_motions` flags in the current camera
inventory. Missing and non-boolean values count as unknown. These are
read-only hints. They cannot establish a paid plan, successful notification
delivery or a requirement to change camera settings.

Initial native limits are two live handles per camera, eight total, two snapshots,
two controls, and one speaker globally. The speaker also shares the existing
per-camera exclusion against plugin talkback. Native and legacy live claims share
one capture registry. Admission is checked after locks, when queued Ring work
starts, before snapshot HTTP retries/fallback, and before read/renew/write results
are delivered. Audio filtering advances the encoded cursor even when audio is
withheld. Cancelling an acquisition joins late mutation and compensating release;
cancelling a task before its first instruction also releases its reservation.
A cleanup failure remains reserved and visible instead of reopening its source.
Logout still attempts credential removal when resource cleanup fails. A command
already handed to Ring cannot be undone; uncertain accepted controls are reported
conservatively and are never retried automatically.

Private control JSON is capped at 64 KiB and carries metadata only. The binary
contract has a fixed 32-byte versioned header and typed snapshot/init/fragment/PCM
transfers, with 64 KiB chunks and a two-chunk/128 KiB credit window. S06 implements
these transfer limits on inherited sockets, including exact end counts, scoped
ownership, credit after consumer completion and whole-operation deadlines. A
32-camera page can exceed the control-byte limit with valid Unicode metadata;
pagination checks encoded bytes as well as count. The child supports private
native delegates, with no HomeKit publication or live RTP transport.

## S06 ownership and health

The daemon starts the native adapter in an owned background task, so missing Node,
compiled files, wrong runtime versions or child failures do not block Ring/local
administration. A source checkout resolves an already-built adapter and the exact
supported Node runtime; startup never runs npm, downloads files or builds source.
Wheels without bundled adapter artifacts report degraded state. Release runtime
selection and manifest verification remain S14 work.

Every RPC belongs to one boot and full source/privacy scope. Incoming callbacks,
active requests, recent wire IDs, cursor pages and media claims are bounded. An
inventory notice invalidates changed state; exact duplicate complete notices keep
live sessions intact. Policy ACKs echo the submitted scope, then the Node delegate
fetches the Python-assigned privacy generation before admitting more work. Source
metadata does not authorize camera selection. S07 resolves explicit owner selection
from a private durable registry; discovery alone never selects a camera.

Python owns lease TTL expiry even if the peer disappears. Duplicate pending
acquisitions cannot share and accidentally close a handle. Stopped session IDs
have a finite 60-second replay window (longer than control deadlines), bounded to
512 recent/active identities. Runtime wire IDs use bounded recent caches; accepted
control operation IDs are retained for the whole boot, with a visible 4096-write
limit and no actuator retry. These bounds are not an infinite replay history.

Bulk reads allocate only registered typed chunks. At most two unacknowledged
chunks are staged globally, credit follows completed consumption, and transfer
bytes/sequences must match their declaration. Cancellation and deadlines retain
ownership of callbacks/iterators that have not finished. Failed retirement closes
admission and preserves its boot/source barrier; a new runtime cannot overwrite
it. This proves private IPC flow control, not released HAP's internal HDS bounds.

The compiled synthetic delegates are tested against the real Python broker for
policy, shared capture leases, renew/stop, controls and PCM transfer. Image requests
return `not-ready` until S10 can meet decode/resize/pixel/CPU requirements. Neither
control readiness nor a private live lease means an Apple camera stream is ready.

## S07 identities, selection, storage and event delivery

The event listener tracks session registration, Firebase transport, message
receipt, header and payload rejection, callback delivery and parsing separately.
Connected means the transport reported a successful login. A quiet receiver
is not evidence of a broken camera. The listener never opens media as a probe.

One SDK-owned task renews the Ring session and push registration every 12 hours.
The first wait accounts for session age. Each renewal has at most three
30-second attempts with 5- and 10-second retry delays. Diagnostics retain
the age of the last successful renewal through a failed attempt.

The receiver limits each connection sequence to three attempts, stops after
three consecutive SDK errors and bounds internal resets to three per five
minutes. The supervisor allows three replacements with 1-, 2- and 4-second
delays. Five minutes of observed connected transport restores that budget.
After confirmed receiver cleanup, transient failures trigger slower probes
with randomized delays starting near one minute and capped at five minutes.
`retry_exhausted` tracks the fast retry budget. Check `retry_state` and
`next_retry_in_seconds` to distinguish a scheduled probe from an
`account-required` or `cleanup-failed` halt. A halt needs an explicit listener
restart after the issue is resolved. Diagnostics include the ages of the last
successful registration and last parsed event.

The private registry retains opaque profile/camera identities across rename,
outage and ordinary restart. UUIDs, locally administered HomeKit usernames and
camera/doorbell birth class are durable; runtime account/device/privacy generations
are not. Complete inventory can enroll identities, but selection is always explicit.
Missing cameras retain tombstones. The current bound is 256 retained identities;
exhaustion is visible instead of deleting pairings. HAP chooses listener ports.

Owner-only administration adds bounded `homekit_list` pages and `homekit_select`
with current profile/account generation and revision compare-and-swap. These are
local admin RPCs; the full CLI/TUI selection and pairing workflow remains S13.
Cancelling a save joins its durable write, cache update and immediate authority
fence. An uncertain post-replace write fences authority, reloads and requests
reconciliation before any retry. A selection save does not mean a camera is live.

The Node adapter constructs released public CameraController/DoorbellController
and motion/fault services, preserves stable identity, and retires asynchronous
publication without deleting pairing data. Production publication requires the qualified S08 output catalogue and streaming
transport. Selecting native mode alone never selects cameras.
Neither a peer configuration flag nor control readiness can bypass that gate.
Selecting can publish a qualified development accessory; PREPARE still does not
wake Ring, and only START acquires a shared live capture. Secrets stay in Node
pairing storage, never registry/status. Owner pairing display remains S13.

Pairing storage preflight rejects unsafe files, symlinks, hard links, malformed or
duplicate-key JSON, invalid known filenames, inconsistent accessory/controller
records and mismatched Ed25519 keys. Corrupt records are preserved. Python pins
the owner-only directory and a separate exclusive lock; both descriptors are
inherited by Node and retained through child retirement. Tests cover a child
retaining ownership after the parent descriptor closes. This path is qualified
for Linux `/proc/self/fd`; native support elsewhere remains unqualified. These
checks do not add crash durability to HAP's own persistence.

Motion is published independently of media capture, with a separate
finite deadline. A doorbell does not invent motion, and unseen SDK press updates
do not become fresh edges. Event synchronization restores state and cursor without
replaying button presses. Full source/privacy scope, boot, source health and expiry
are rechecked at transport admission. Original receipt time survives daemon queue
delay. Absolute monotonic expiry prevents a stalled Node reader from reviving a
press or emitting even a transient expired-motion alert. The shared clock domain
was measured on the pinned Linux Python/Node pair; this is not a cross-OS claim.

## S08 direct video and managed compatibility

Public HAP PREPARE/START/RECONFIGURE/STOP delegates now control a Python-owned
UDP/SRTP sender over the same shared Ring capture handles. PREPARE binds and
retains an actual port-zero socket and crypto reservation, with no Ring wake.
START acquires a scoped lease; shutdown, selection/privacy/source changes and
failed acquisition join late work and retain failed cleanup claims. SSRC, crypto
state and sequence survive reconfiguration. Ephemeral track keys stay on private
control channels and are excluded from status and persistent registry.

The general live formats are 320x240@15, 640x360@30, 640x480@30,
1280x720@30 and 1920x1080@30. The Doorbell Pro 2 uses the square formats and
watch fallback above. Both support Baseline, Main and High up to level 4.0.
Halo checks the combined level, macroblock and rate constraints after
negotiation. For example, 1080p30 exceeds level 3.1. The tests encode,
inspect the SPS and decode all 90 valid catalogue combinations.
An account-free startup probe checks real native encoder/decoder behavior before
publication. Failed/missing output capability leaves local administration and the
control adapter available with visible degraded video health.

A bounded SPS parser checks actual profile, level, cropped geometry, pixel/chroma
format, timing and reorder evidence. Compatible source pictures retain their
compressed NAL bytes. Ring can negotiate High Profile level5.0; that does not fit
classic level4.0 merely because the picture is1080p. A managed isolated PyAV/libx264
worker performs real conversion when required. It uses no shell, executable swap
or user FFmpeg arguments. Upscaling/letterboxing adds no original camera detail.
Unqualified interlacing or output that cannot satisfy finite limits fails clearly.

Video sources carry an explicit capture epoch even when buffer sequence remains
contiguous across receiver retries. Decoder, timestamp/pacing reference and pending
output reset on epoch/config changes. Epoch and current privacy/source authority
are checked immediately before each datagram and cached retransmission. Reordered
source PTS is decoded without inventing DTS; copy requires qualified no-reorder
evidence. RTP NAL fragmentation honors negotiated final SRTP MTU, including tag
and header overhead. A finite byte clock paces entire access units; excessive copy
frames request real adaptation instead of bursting or relabeling source metadata.

Pinned native SRTP supplies AES128-CM/HMAC-SHA1-80 and replay protection. Literal
unicast address/family/interface checks avoid arbitrary DNS or multicast output.
HAP's sourceAddress is a local interface hint, not proof of the authenticated
remote TCP peer; no peer-equality claim is made. RTCP is authenticated before
receiver liveness, SR/RR, PLI, FIR, NACK or BYE handling. Sender reports have independent
timers and actual counters; bounded NACK history retransmits exact protected bytes.

Live transcoding sends an independently decodable H.264 keyframe (IDR)
on startup, a new source or output reference chain, and decoder recovery.
Normal playback has no periodic output IDR timer. Compressed copy keeps
the source keyframes. Secure Video recording has its own encoder and cadence.
For a new live encoder, a source frame rate near the selected limit seeds rate
control. Actual source timestamps still govern frame admission. A sustained
rate change can restart the encoder, while a 25 fps declaration with 24 fps
timestamps can run without a second startup keyframe.

An authenticated picture loss indication (PLI), a new full intra request
(FIR) for this stream, or an increase in reported packet loss requests a
refresh. Requests share a 500 ms limit per viewer. Requests during the
wait coalesce into one retry. If a receiver loses video and provides no
usable feedback, it may remain frozen until another refresh or a reopen.
Verify recovery through a home hub before relying on it remotely.

For compatibility with a receiver that fails to recover, set
`HALO_LIVE_PERIODIC_IDR=1` in the Halo daemon environment. Only the
value `1` enables the previous two-second cadence and startup calibration.
For a temporary managed-service trial, use
`systemctl --user set-environment HALO_LIVE_PERIODIC_IDR=1` and restart
`halo-server.service` when idle. This sets a user-manager environment
variable for subsequently started services. To restore the default, use
`systemctl --user unset-environment HALO_LIVE_PERIODIC_IDR` and restart
the daemon again. Keep the installed units unchanged. Managed activation
and rollback reject drop-ins. No pairing changes are needed.

### Live video smoothing

In the web console, open **Settings → Live video**, choose **Smooth live
video** and save. The default is on. If the saved choice differs from the
running value, Settings shows both. Use **Restart Halo** and confirm when
ready. Saving alone leaves current and future views unchanged until the
daemon restarts. The computer can stay on.

Halo reads the setting once per daemon startup. It stores the choice and
its own revision in the private state file `live-smoothing.json` (0600).
A missing file means on. If the setting is unreadable, Halo logs a warning,
leaves the file untouched and starts with smoothing on. Settings reports
the read error. The operating mode file and reader version are unchanged.
A rollback to batch 5b ignores this file and defaults to off.

The first picture goes straight to the encoder. Each view learns from its
own delivery pauses and gradually adds up to 500 ms of live playout delay.
Steady delivery lets the delay fall back to zero. Incoming sound follows
the same presentation clock. Talkback, recording, snapshots and events
bypass the hold. Longer pauses can still be visible.

Compare `video.timings.source_receipt_step` and `video.timings.sent_frame_gap`
in each recent live view. The second histogram counts the first packet of
each completed picture. The `playout` fields report the switch and the
current and peak delay in microseconds.

Limits include eight prepared/active video sessions, two per camera, four managed
encoders, one access unit in flight per worker, finite source/output/receiver
watchdogs,8MiB source AUs and2MiB output AUs. Workers use one codec thread and a
768MiB address-space limit plus deadlines and joined kill/reap; these are not an
RSS ceiling claim. Prepared streams expire without waking a camera. Global
retiring-worker ownership also covers a failed account-free startup probe.

A composed test drives the real public HAP delegate through the compiled Node
child and private IPC, sends actual UDP/SRTP, independently unprotects/reassembles
and decodes the picture, and verifies exact copy NAL bytes. Shutdown admits only
owned correlated cleanup replies, closes new acquisition admission, and permits
acknowledged natural child exit. Actual Home/Home hub, live Ring and IPv6 delivery
are not inferred from these tests; this host denied the IPv6 loopback probe.

## Account continuity and migration

Credential format v3 adds a durable, private UUID for one authenticated profile.
Existing v1/v2 records migrate transactionally; token refresh and ordinary restore
preserve the UUID. The current SDK adapter has no verified canonical Ring account
principal. A successful interactive login therefore creates a fresh profile even
when the email matches. An email or camera API ID alone never authorizes reuse of
future HomeKit identity. Explicit reassociation belongs in the pairing/settings
work before accessories can be published.

Older binaries cannot read v3 credentials. Source changes and test migrations do
not migrate the user's actual account file. A future installer must check state
compatibility before rollback. It must not restore an old secret-state snapshot
that could revive revoked pairings/controllers.

## S09 audio and talkback

Original validated Ring Opus has a separate bounded two-second packet lane. It
preserves the source encoded payload independently of the legacy normalized Opus
lane. Compatible mono packets copy or repacketize; other supported combinations
use a killable native PyAV/libopus worker. The selected output is 8/16/24 kHz
capture bandwidth, 20/30/40/60 ms packet time and CBR/VBR, with the classic HAP RTP
clock equal to the selected sample rate. Internal source/decoder timing stays
48 kHz. Thirty-millisecond output uses valid repacketized 10 ms frames. No system
FFmpeg executable or manual arguments are needed.

Each common live session owns separate video/audio UDP sockets, keys, SSRCs and
SRTP/SRTCP contexts with one shared capture lease and STOP lifecycle. Source RTP
sender reports are observed per pinned aiortc receiver and mapped into its encoded
callback timestamp domain. Missing/invalid source reports use an explicit receipt
time estimate; synchronized source clocks are not claimed in that case. Live
microphone output checks permission and capture epoch before reading, after native
conversion, after pacing and before every datagram.

Authenticated, selected-payload Opus must decode successfully before a lazy Ring
speaker claim starts. The shared speaker owner excludes competing native/plugin
talkers. Jitter, input/output queues, readiness, frame age, inactivity, native
workers and total speaker lifetime are bounded. Pending starts retain ownership
through cancellation and compensate late success. The final Ring PCM consumer
checks frame age and privacy admission, preventing an already queued frame from
playing after a settings fence.

Within one talkback burst, a forward jump beyond the 64-packet reorder
window requires three consecutive fresh packets with advancing timestamps.
Halo plays those packets in order. Rejected arrivals cannot keep an idle
speaker open. A real pause or a new capture epoch starts a new sequence.

`homekit/audio-settings.json` stores immutable microphone/speaker graph birth and
four mute/volume preferences, keyed by profile, camera and durable accessory UUID.
It uses the existing private CAS, no-follow, atomic-replace and fsync store. A
durable companion enrollment marker makes loss of an initialized settings file a
visible failure instead of silently recreating unmuted defaults. Birth
and saved mutes survive outages and capability drift. Public HAP characteristic
writes wait for durable acknowledgement; Python fences only the affected camera
before the disk await. A failed/uncertain write reloads durable truth and keeps the
old scope fenced. Setting changes conservatively stop that camera's active streams;
a new Home view uses the saved settings and new privacy scope.

Graph support and observed source audio are separate facts. A cold source may
have no measured audio format yet; validated source packets establish what can be
delivered. No Ring model name invents a measured format. Native fixtures cover
independent SRTP decrypt/decode, the negotiated clock matrix, waveform boundaries,
source-clock mapping, queue expiry, persistence races and late cleanup. Actual
Apple playback, source-device audio and talkback remain S15 hardware qualification.

## S10 snapshots and isolated binary cancellation

Public HAP snapshot requests now reach Python's shared reason/dimension service.
Caches and coalesced jobs are keyed by full boot/account/device/privacy scope,
geometry and reason. Each caller has its own cancellation token. Policy is checked
before lookup, after download/conversion and at final HAP delivery. Periodic and
unknown HAP reasons use Ring's cached-image GET path; event and explicit requests
may request a fresh image. The SDK can fall back to a cached image, so capture time
stays unknown. Retrieval TTL is never described as camera capture freshness. No
new streaming lease is needed for tiles. Optional
recent-video frame extraction is deferred.

A strict finite JPEG marker/table/scan inspector checks bytes, dimensions, scans,
components and orientation before native allocation. Two killable PyAV workers
have512MiB address-space limits, one codec/scaler thread, two-second conversion
budgets and finite terminate/kill/reap ownership. Source and output bytes are
limited to8MiB, source pixels to8Mi and requested pixels to8,000,000 with sides
at most4096. Exact odd geometry is honored with aspect-preserving letterbox.
An exact-size baseline JPEG preserves its bytes only after isolated native
entropy/corruption/geometry verification. Progressive or different-sized accepted
images are converted and independently decoded inside the worker. CMYK and
nonidentity EXIF orientation are explicitly unsupported; malformed/truncated and
dimension-bomb inputs fail. These are per-process/operation budgets, not a claim
of a whole-daemon RSS ceiling. No Pillow runtime dependency or FFmpeg executable
was added.

The matched private protocol adds `bulk-cancel-v1`. Cancellation fences delivery
before awaiting, then drains only already credited frames to a producer-owned
sequence/byte frontier. Its exact correlated ACK releases charged slots once.
An uncooperative native callback retains its cleanup reservation independently
of drained wire state. Other transfers continue. Unknown remote cancel never
creates authority. A canceled trusted pre-OPEN authorization sends zero credits
when exact OPEN arrives. Malformed framing or an undrained frontier remains a
real shared-transport failure. Terminal records retain minimal metadata only,
at most4096 for60seconds, enough for the existing50Hz PCM cadence plus other
traffic; a3000-transfer test covers that workload.

Outgoing ownership is reserved before READY. OPEN starts only after that scoped
reply is flushed. This prevents media from racing its operation authorization and
rejects capacity before acceptance. Image/client/private-RPC/Node-job budgets are
12/14/16/20seconds; Node's READY budget is17seconds, within the pinned HAP25second
callback limit. Ordinary RPC deadlines are unchanged. Motion/event publication
never waits for a snapshot. Native/synthetic/composed tests cover actual image
content, independent decode, public HAP callbacks, real IPC/bulk, cancellation,
partial frames, privacy retirement and source/native cleanup failure. Real Apple
and Ring device qualification remains S15.

## Remaining acceptance

S01–S14 core software slices are implemented. Current software includes direct
H.264/Opus live delivery, shared talkback, bounded snapshots, AAC/fMP4 recording,
bounded HDS transport, scoped events, owner administration and verified installed
releases. S15 requires actual Ring capture, Apple pairing, local/remote playback,
Home hub HKSV, privacy/restart/unattended checks and latency/quality measurements.
Software fixtures and local native probes do not replace that acceptance.

Conditional HEVC/modern HomeKit slices S16–S19 remain separately gated. TLS for
remote compatibility-plugin access is outside direct HomeKit core delivery.

## Historical decisions before recording release (resolved in S12–S14)

Released HAP 2.2.3 does not expose a bounded HDS send/drain/cancel API. IPC credits
cannot make its internal socket writes strictly bounded. A reviewed upstream API
extension or maintained narrow fork is required before strict HDS backpressure
can be claimed. No private-socket monkeypatch or library fork has been adopted.

S07 validates HAP private paths, corruption and key consistency before library
reads. Verified power-loss durability still requires S14 work: released HAP writes
use rename without fsync. Native muxing must prove real timestamps, keyframe fragments and
cancellation before choosing an alternative backend. A cold source cannot
provide footage from before it opened. Test whether Apple Home accepts the
available post-trigger media without inventing earlier timestamps. Conditional
HEVC/modern HomeKit slices S16–S19 remain separately gated.

## Verification boundary

Tests use fake Ring clients, real pinned SDK wrappers, isolated HTTPS fixtures,
synthetic native media, and a real compiled Node control child. They do not prove
live Ring connectivity, Home pairing, Home hub delivery, HKSV, Apple interoperability,
camera performance, or deployment on an unattended machine. The adapter is
development source at this stage; the daemon does not download/build it on startup.

Raw dependency audits retain two known OAuthlib provider-side advisory IDs (one
also has a duplicate scanner record). RingSDK requires OAuthlib below 4 and uses
its client password/refresh flow. CI exceptions are limited to those reviewed
provider paths and the exact locked version; raw reports remain visible and new
findings fail the gate. This is not a zero-advisory package claim. Tooling findings
are audited separately, with no exceptions.

## S11 recording capture and native fragmented MP4

Recording has its own scoped handle and recording/audio permissions, separate
from live viewing. Recording jobs have a finite lifetime and failed cleanup
stays charged against capacity.
Public plugin v2/v3 TTL objects retain their original five fields. Ring notifications never acquire a compatibility
lease, including in dual mode. A compatibility client must request its own
stream. HomeKit recording has separate permission and event checks.

During an authorized recording, the job retains bounded video/Opus history and
frozen SPS/PPS independently of rolling packet eviction. Actual capture/config
epochs, receipt and source timestamps, pressure and gaps fence old history.
Recording permission changes establish receipt floors so earlier live footage
cannot be replayed under newly enabled recording authority. Audio-off recordings
have no audio track.

The original S11 strict mode checked for four seconds of real history at the
event boundary. A cold start cannot supply those seconds by waiting longer.
The event-only path uses available decodable media and records any coverage
shortfall. The live Opus lane remains independent.

The fixed PyAV worker copies compatible, proven no-reorder H.264 or performs
bounded native adaptation, and converts original Opus to AAC-LC when recording
audio is authorized. Recording AAC uses an explicitly supported VBR target;
strict CBR is rejected rather than inferred from an average encoder bitrate.
Source sender-report clocks share a frozen A/V origin;
missing valid anchors are labeled receipt estimates. PTS is not blindly treated
as DTS for arbitrary input. A bounded MP4 inspector verifies init tracks and
complete keyframe-starting fragments, offsets, sample sizes, sequence and every
track's duration against the 4000ms container maximum. Two-second encoder GOPs
leave room for AAC frame boundaries; hard cuts never manufacture decodable IDRs.
When copying H.264, Halo skips a short keyframe gap only if the next full
group of pictures and the final video or AAC samples can still fit in the
fragment. The same bound determines when the worker commits to copying.

The worker can queue up to five seconds of continuous Opus while deciding
whether to copy video. This covers one four-second fragment and one second
of track skew. The 512 KiB byte limit applies independently.
Short packets can fill the same time window as 20 ms packets.

One input request at a time and at most two staged output packets preserve pull
backpressure. Two killable native recording workers, finite bytes/deadlines and
owned TERM/KILL/reap bound conversion. Every feed, queued result and final
dequeue checks full authority and actual capture/config epoch. EOS freezes and
drains an admitted source cursor; later footage cannot extend it indefinitely.

A common worker bootstrap also constrains each isolated Linux child to one of
the service's allowed CPUs before importing PyAV. Parent affinity is unchanged
and CPUs are selected round-robin. This constrains automatic resampler graph
threads as well as explicit codec threads. Codec thread_count alone did not
bound the automatic graph in the pinned PyAV version.

These are recording sample/ownership capabilities. HKSV publication remains
disabled: released HAP2.2.3 lacks awaited bounded HDS output, pre-allocation
physical connection admission and proven hard-close ownership. A separate
review-only transport proposal exists; no HAP fork, beta upgrade, cryptography
replacement or FFmpeg executable backend is adopted. Owner administration,
release/service packaging and real Apple/Ring qualification remain later gates.


## S12: scoped HKSV delivery and approved transport extension

The user approved the narrow HAP transport extension. The dependency is now an
immutable vendored2.2.3-halo.1 package rebuilt from exact official2.2.3 source
plus a reviewable transport patch. No crypto, mDNS or pairing storage replacement
is included. License, source pin, patch and package hashes accompany the package.
The public API verifier rejects a different library version or missing transport
methods; startup never runs npm.

Recording delegates now consume bounded Python init/fragment output over scoped
private RPC/bulk IPC. Frozen codec choices survive ordinary quality changes;
active/audio-off/source/privacy changes fence delivery. HDS cancellation uses its
unique AbortSignal, and numeric stream IDs alone never authorize local cleanup.
The muxer marks its last drained fragment so complete fragments can leave
immediately. Older senders without that field still need one fragment of
lookahead. The adapter reports a final acknowledgment or close reason under the
private job identity. Wrong or early ACKs are ignored. Missing ACKs retire the physical connection as well as
the logical stream. Full-queue CLOSE and failed initial OPEN still run their
synchronous cancellation fences. Multi-chunk initialization retains its data type.

Every encrypted send reserves two-frame/532480byte capacity before finite
serialization; recording writes await callback and drain. Aborting a write closes
the physical connection, preventing encrypted counter gaps. Global16/per-camera4
physical owners release only on actual close, including failed-close retries.
Node server admission bounds connections before HDS object creation. Generic
legacy HAP messages retain their format under the same writer/serializer bounds.

Recording permission defaults off. Each selected camera needs video capability,
owner permission, active Apple Home recording, a selected format and current
privacy authorization. A new eligible trigger can create one permission for at
most 12 seconds, including time already spent in transit. A distinct trigger
can replace an unused one even while motion remains asserted. Replays, older
observations, recovered state and configuration changes cannot rearm it.
Only a matching Apple Home request can consume it. Halo checks scope, incident,
format and permissions again and spends the grant before source acquisition.
A failed or canceled acquisition cannot reuse the same grant. A change in power
source or an unrecognized camera model alone does not exclude a camera.

The administration fields `owner_warm` and `warm_state` retain their names for
compatibility. They expose event permission and readiness. The old warm budget
reports zero capacity and zero reservations. See the [status labels](web-interface.md#event-recording).
One recording job can run per camera. Pending cleanup stays owned. Shared bulk
transport stays bounded and waits briefly for capacity.

The accepted trigger anchors the first-media delays. Additional signals in
that incident extend its 30-second quiet period without changing the anchor
or reserving a second stream. A new incident can be admitted after the
previous one releases its source, within the new trigger's original window.
Quiet completion includes two seconds of tail. A 150-second finish request
precedes the 180-second hard lifetime. This is independent of any clip
duration configured in Ring. Halo cannot supply footage it never captured.
Native finish freezes admitted input and drains the
final MP4 fragment. Selected keyframe intervals are honored by both eligible copy
and native adaptation. AAC-LC is mono VBR16/24/48kHz; audio-off init omits audio.

Private protocolv1 negotiates hksv-recording-v1; public pluginv2/v3 schemas and
fixtures are unchanged. Default settings perform no automatic camera wake. These
are tested software/transport capabilities; actual Ring capture, Apple pairing,
Home timeline playback and performance remain S15 acceptance work. S13 closes
owner CLI/TUI/diagnostics and controls; S14 closes installed resources, service
packaging and pairing/revocation durability before real acceptance.

## S14: installed releases, durable pairing and actual publication readiness

The exact-host Linux release bundles locked Python wheels, production adapter
resources and official signed-upstream-verified Node. A complete immutable
manifest is checked before imports. Offline assembly does not build or download
at startup. Stable launchers and a separately authorized user unit bind the exact
canonical state directory. Activation holds a whole-operation canonical lock,
stops the old service, verifies actual retirement, writes a monotonic reader
floor, atomically selects compatible code and checks local software health.
Rollback never restores older mutable state or lowers that floor.

Every source/installed service and its adapter/native/helper children retain a
shared lifetime lock, including failed cleanup. Managed TUI/client processes also
hold it and must close before an upgrade. Legacy migration checks an authenticated
owner socket and actual pidfd exit without killing unmanaged processes; already
orphaned pre-guard children cannot be inferred from a parent's exit.

The original S14 dependency was HAP2.2.3-halo.2. HAPFileStorage and existing
cryptography/discovery remain. Private exclusive writes fsync file and directory;
a durable generic write-intent marker precedes target mutation. I/O failure
latches fatal state, synchronously fences session/camera admission and terminates
the adapter. Incomplete intent is preserved and blocks subsequent startup.
It contains no target key, so generic automatic target repair is unavailable.
Fault-injection tests do not establish actual physical power-cut behavior.

HomeKit camera readiness requires complete current-generation configuration and
actual public LISTENING and ADVERTISED events, with final configuration ACK fencing.
Transport HELLO alone is insufficient. Real Ring/Apple qualification remains false
until S15. The acceptance runbook lists the required device tests and measurements.

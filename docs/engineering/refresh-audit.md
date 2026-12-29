# Halo Server · Refresh audit

> **Historical audit, December 2026.** The findings below describe the pre-repair checkout at `fcf44f9` with local media changes. See the [current checkpoint](refresh-checkpoint.md) for completed work, test coverage and remaining validation. Source line numbers refer to the audited versions.

**62 findings** · 6 blockers · 32 high · 24 medium · 18 reproduced offline

The review covers the current Halo Server working tree at fcf44f9 plus local changes, the separate one-camera TypeScript prototype, the bundled web app, and the associated tests, release tools and prior hardware reports. The review combined a source inventory, targeted code-path tracing, fault injection, synthetic media and local browser exercises. It is a product engineering audit. It does not certify every line, hardware model or platform. Halo GTK was used only for a push-parser comparison.

Source inventory counted 172 Python application files (67,662 lines), 26 adapter TypeScript files (7,215), 40 Svelte, TypeScript and CSS files (8,730) and 43 prototype TypeScript files (7,615). Counts exclude dependencies, compiled assets and test sources. File references use this working snapshot and can move after edits.

## Release decision

Four blockers affect safe camera operation. Two more prevent a reliable event-driven Secure Video release. High findings need attention before relying on their affected feature. Medium findings cover performance, usability and gaps in coverage.

- **S01** Saved recording settings can keep an entire house streaming
- **S02** A failed acquisition can immediately rearm itself
- **S03** Ring-only mode opens media on motion
- **S04** One camera failure can stop expiry and interrupt shutdown
- **R01** The server requires the very prebuffer it needs to stop creating
- **R08** Apple Home recording remains unproven

## Verified on hardware in earlier runs

**Live View has useful proof**

The saved single-camera run recorded two 720p mono Opus openings. The owner reported steady picture and natural sound, including 25 seconds after reopening. Normal closes released the sources in approximately 26 and 25 ms. Final ownership was zero. Event monitoring was off in that run.

**A quality change worked once**

A different run changed 720p to 360p on one source. It measured 3.115 s acquisition, 2.691 s media initialization and 5.807 s to the HomeKit START callback. That is not first picture on the phone. The source was higher resolution than the receiver selection.

**Recording stalled before delivery**

The saved recording switches arrived, but the hub did not send a selected format in the measured run. The next attempt ended before publication. Halo Bridge is for other devices. Its absence does not mean an Apple home hub is missing. Neither attempt established a motion-triggered clip.

## Recommended sequence

Keep the Python device, account, pairing, web and administration work that already has coverage. Keep the TypeScript and supervised FFmpeg prototype as the camera reference. Its raw packet input, one-camera grant and standalone accessory cannot directly replace the server’s assembled media and persistent control plane. Give one owner authority for each physical source and route Live View and eligible recordings through bounded consumers. Prove that interface before retiring either implementation. Keep optional RTSP isolated. There is no new evidence to justify another engine change.

### 01 · Prevent unintended access · S01–S06, R01

At zero demand, seven simulated cameras, ten hours, reboot, restored settings, old events and provider failures must produce zero opens. With one legitimate demand, verify one owner, bounded total time, revocation, no cross-camera action and a proved return to zero. Keep release activation blocked until this passes.

### 02 · Prove cold recording end to end · R02–R09, M01–M10

Resolve the format and startup failures independently. First pass offline delayed acquisition, production-shaped fragments, final acknowledgment, closure and fault injection. Later, with separate approval, use one camera for one controlled motion. Require a playable Apple Home timeline item with audible sound. Measure missing footage and close all owners. Stop at the first missing stage.

### 03 · Protect controls and observations · C01–C10, D01–D05

Prove that delayed reads, a full completed-action history and an interrupted write cannot strand Stop. Prove that short sensor edges arrive in order, removed devices go unavailable, and stale input cannot actuate. Use synthetic devices.

### 04 · Qualify the release and experience · B01–B12, V01–V03, M11–M14

Tie all artifacts to one revision. Run the full offline suite, browser matrix, interrupted upgrade, host change and rollback checks. Verify active and stopped unit combinations independently. Compare media on one authorized model before any wider rollout.

## Offline results

| Check | Outcome | Details |
|---|---|---|
| Python server | 4,653 collected | 4,616 passed, 36 failed and 1 skipped on the first full run. A focused group covering every failure and skip passed 95/95 in a corrected environment. A complete second run was not performed. |
| HomeKit adapter | 360/360 passed | TypeScript checks, fresh compile and the adapter suite passed. These tests exercise the adapter and generated peers. |
| Web frontend | 80/80 passed | Format and type checks passed. The rebuilt files matched the bundled static UI exactly. |
| Browser smoke | 120 combinations passed | 60 combinations each in Chromium and Firefox. Local HTTPS and synthetic devices. No camera media requests. Pairing, logout, shell recovery and cached upgrades also passed in both engines. |
| Specialized browser checks | 3 initial failures in 26 runs | Thirteen additional scenarios per engine, including the shell and pairing tests above. Both noncamera tests failed on a stale count. A count-only scratch correction passed. Firefox Chime timed out once and passed unchanged on rerun. |
| Isolated prototype | 421/428 passed initially | Strict TypeScript passed. Three permission cases, one diagnostic capture case, one copy-start clock case and two Opus comparisons failed. The first five affected files ran 34/37, then 37/37. The remaining analyzer file passed 14/14. No second full pass was run. |
| Code quality | 5 format failures | Python lint and git diff whitespace checks passed. Five Python files require formatting in the CI scope. No files were reformatted. |
| Hardware | Historical results only | No services or account settings changed. No production connection, camera media access, physical command, alarm test, Apple Home action, or external upload occurred during this audit. |

Offline copies used Python 3.14.10, the locked environment, cached GI/RTSP libraries, Node 26.12.1 for Halo Server, the prototype’s Node 24.22.3 and local FFmpeg 9.1. Tests used private network namespaces without external routes. The corrected Python subset used owned temporary paths and interpreter copy, a private runtime directory, a disconnected test interface, the bundled pip wheel, normal fixture permissions and explicit source paths. One 50 ms adapter setup deadline was also sensitive to load. The result supports an environment or timing explanation for the first run. No application code changes were needed.

The prototype reruns used ordinary fixture permissions. One rerun produced three different startup-expired cases, followed by a clean focused run. This is variable behavior. There was no relaxation of the media budgets or correlation thresholds. The browser follow-up that changed an expected count used a disposable test file only. All other project tests ran from copies of the reviewed source. Test results do not establish Apple Home timeline acceptance, natural audio on every model, Ring subscription independence or superiority over Scrypted.

## Evidence key

- **Reproduced** — A specific result observed with fake devices, generated media or local tests in this review.
- **Code path** — Behavior traced in source. The production impact has not been observed in this audit.
- **Prior evidence** — A saved report or owner observation, with the limits of that run.
- **Offline signal** — A timing-sensitive result or anomaly that needs isolation.
- **Scope gap** — An incomplete capability or missing comparison.
- **Unverified** — A product assumption that still needs device evidence.
- **Visual review** — A usability judgment grounded in a synthetic screen.

## Camera access and shutdown

Stop unrequested media at the point where an actual Ring connection can be opened.

### S01 · Saved recording settings can keep an entire house streaming

**Blocker** · Reproduced

When the owner permission, Apple recording flag, a selected format and video support are all present, startup opens every eligible source. A 570-second timer replaces each session while permission persists. The policy reports no capacity limit. In a fake seven-camera run with no viewers or motion, opens progressed from 7 to 14 to 21 at simulated 0, 571 and 1,142 seconds. There were seven reservations throughout. Explicit shutdown released all of them. This mechanism explains prolonged access without a leaked process.

**Recommended change and verification**

Retire automatic warm ownership. Migrate the saved flag into permission for future events only. Fence old readers on rollback. Require zero opens over ten simulated idle hours with seven enabled cameras, including reboot and preference restoration. Reverse the current tests that expect idle warming.

[src/halo_server/media/recording_policy.py:16-18,65-71,113-124,151-238](../../src/halo_server/media/recording_policy.py) · [src/halo_server/homekit/bridge.py:366-374,440-441,1253](../../src/halo_server/homekit/bridge.py) · [tests/test_recording_policy.py:47-114](../../tests/test_recording_policy.py)

### S02 · A failed acquisition can immediately rearm itself

**Blocker** · Reproduced

When an open fails and retirement succeeds, the next refresh can reserve the same camera again. Six forced failures produced six attempts at 0.5-second intervals over 2.5 seconds of simulated time. This measures calls into capture management. Lower layers may reject a call before it reaches Ring.

**Recommended change and verification**

Enforce a finite budget before signaling, per camera and across all cameras. Include failed attempts, retries, aggregate active time and cleanup debt. Require a new eligible request after exhaustion. Test startup, repeated errors and uncertain shutdown.

[src/halo_server/media/recording_policy.py:171-267](../../src/halo_server/media/recording_policy.py) · [src/halo_server/media/leases.py:131-185](../../src/halo_server/media/leases.py)

### S03 · Ring-only mode opens media on motion

**Blocker** · Reproduced

With both output integrations disabled, one synthetic motion still requested an event capture. The same fixture produced one request in compatibility mode, one in dual mode and zero in direct HomeKit mode. The branch excludes HomeKit-only and leaves Ring-only eligible.

**Recommended change and verification**

Require an enabled consumer with explicit demand. Keep event observation independent of video. Test all four modes with no viewer, disabled recording, stale events and policy changes. No phantom opens on startup or motion.

[src/halo_server/configuration.py:74-79](../../src/halo_server/configuration.py) · [src/halo_server/service.py:1392-1437,1662-1692](../../src/halo_server/service.py) · [docs/server-guide.md:372](../../docs/server-guide.md)

### S04 · One camera failure can stop expiry and interrupt shutdown

**Blocker** · Reproduced

A simulated exception during the first capture’s expiry killed the shared timer. The second capture missed its expiry check. Shutdown awaited the failed task and returned its exception before listener, session and account cleanup. Both fake sessions remained registered until explicit test cleanup. This is a separate failure scenario from the historical incident.

**Recommended change and verification**

Supervise the timer and isolate bounded expiry work per camera. Always attempt every teardown, then report all failures. Retain the block on reopening until cleanup is proved. Inject a fault and a hang at each teardown step and verify the other cameras still expire.

[src/halo_server/service.py:423-427,450-510,1440-1453](../../src/halo_server/service.py)

### S05 · Expired events can still authorize activity

**High** · Reproduced

A motion timestamped 600 seconds in the past with a 180-second lifetime entered incident handling in all four modes. The code deducts local queue delay but overlooks elapsed time at the source. In three modes it requested media. Delayed delivery can also give the user a false impression of current motion.

**Recommended change and verification**

Normalize source time with a documented skew tolerance. Reject expired triggers before notification and media admission, retain a reason counter and use monotonic time for subsequent deadlines. Test missing, future, delayed and duplicate events.

[src/halo_server/ring/events.py:90-116](../../src/halo_server/ring/events.py) · [src/halo_server/service.py:1408-1434](../../src/halo_server/service.py) · [src/halo_server/incidents/coordinator.py:119-139](../../src/halo_server/incidents/coordinator.py)

### S06 · Privacy refresh can cut off an allowed Live View

**High** · Reproduced

With HomeKit-managed privacy and a synthetic live lease, changing only Ring’s motion-detection flag removed that lease even though live access was still permitted. A common revision covers more inputs than the effective playback policy needs.

**Recommended change and verification**

Compare authorization separately for live video, audio, snapshots and recording. Preserve unchanged grants. Retire revoked media immediately and retain full invalidation on account or device replacement. Test all directions of these changes.

[src/halo_server/camera_privacy.py:246-264,334-353](../../src/halo_server/camera_privacy.py) · [src/halo_server/service.py:1765-1771,1797-1819](../../src/halo_server/service.py)

### S07 · Healthy notification-only incidents report media failure

**Medium** · Reproduced

In HomeKit-only mode a synthetic notification intentionally started no capture, yet the incident emitted readiness_timeout by the three-second tick. The coordinator starts a two-second media timer for every incident. The readiness check can also observe an unrelated session for the same camera.

**Recommended change and verification**

Track delivery and media ownership independently. Start readiness timing only after actual media demand. Match success to the owning generation. A notification-only incident should finish without any media status.

[src/halo_server/incidents/coordinator.py:73,318-339](../../src/halo_server/incidents/coordinator.py) · [src/halo_server/service.py:1575-1616,1666-1670,1941-1961](../../src/halo_server/service.py)


## Events and Secure Video

Separate account connectivity, trigger delivery, camera access, recording transport and Apple Home playback.

### R01 · The server requires the very prebuffer it needs to stop creating

**Blocker** · Code path

The recording broker requires warm authorization before evaluating the event. The lower recording manager supports reduced real history but the broker calls its strict default. Simply disabling warming leaves no first cold recording. The stored owner_warm field also binds permission to a capture strategy.

**Recommended change and verification**

Split permission from source ownership. A fresh, authorized event may create one short, budgeted preparation. Let one matching HomeKit request adopt it. End it on missed demand, completion, revocation or deadline. Never manufacture history or retain a source between events.

[src/halo_server/homekit/broker.py:660-701](../../src/halo_server/homekit/broker.py) · [src/halo_server/media/homekit_recording.py:188-253](../../src/halo_server/media/homekit_recording.py) · [src/halo_server/media/recording_policy.py:283-288](../../src/halo_server/media/recording_policy.py) · [src/halo_server/homekit/bridge.py:365-374](../../src/halo_server/homekit/bridge.py)

### R02 · Fresh activity inside a longer incident can miss the recording window

**High** · Prior evidence

An incident retains its first start as later signals extend its quiet deadline. The broker rejects opens more than 12 seconds after that start. Prior offline probes rejected active incidents at 13 and 31 seconds. At +5 seconds a moving audio window retained only three seconds of required history. A 700 ms receipt pause also produced a temporary refusal.

**Recommended change and verification**

Give each distinct eligible trigger a stable identity, timestamp and bounded adoption window. Deduplicate by event as well as job ID. Keep only actually received data tied to that trigger. Exercise repeated motion, delayed opens, quiet extensions and lost packets.

[src/halo_server/homekit/bridge.py:376-383](../../src/halo_server/homekit/bridge.py) · [src/halo_server/homekit/broker.py:601-613,661-699](../../src/halo_server/homekit/broker.py) · [src/halo_server/incidents/coordinator.py:246-274](../../src/halo_server/incidents/coordinator.py) · [docs/engineering/media-first-reassessment-2026-11-16.md:69-83](../../docs/engineering/media-first-reassessment-2026-11-16.md)

### R03 · Recording length is independent of Ring’s configured clip duration

**High** · Code path

The server follows a 30-second incident quiet period with a two-second tail and a 150-second job bound. The prototype has separate shorter clocks. Neither establishes the configured Ring event length, and the receiving controller can terminate delivery earlier.

**Recommended change and verification**

Describe the actual duration rules and expose the reason each clip ended. Test a short event, retrigger, long activity and controller cancellation. Only use model-specific duration evidence if available, and retain an absolute safety limit.

[src/halo_server/incidents/coordinator.py:64-82](../../src/halo_server/incidents/coordinator.py) · [src/halo_server/homekit/broker.py:30-32,285-302](../../src/halo_server/homekit/broker.py) · [Prototype / src/events.ts:112-115](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/events.ts) · [Prototype / src/ring-media-worker.ts:237](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-media-worker.ts)

### R04 · Some push notifications disappear before reaching the event handler

**High** · Reproduced

In the pinned Firebase path, ordinary synthetic messages arrived. Adding an extra keyid field or record-size field yielded zero deliveries for those variants even though the messages were acknowledged. The server treats the rest of a header as one encoded value. This is a failure mechanism. No surviving receipt identifies the header shape used during the driveway incident.

**Recommended change and verification**

Parse named parameters using the already-tested GTK approach. Keep the version check and strict rejection of ambiguous input. Verify the valid variants and recovery after a malformed push. Log only category counters and timings.

[src/halo_server/ring/push.py:25-68](../../src/halo_server/ring/push.py) · [tests/test_ring_push.py:167-205](../../tests/test_ring_push.py) · `GTK / src/halo_gtk/fcm_compat.py:11-65`

### R05 · A connected listener gives little evidence of event delivery

**High** · Code path

The Python server reports transport state, allows a very large connection retry count and disables the sequential-error cutoff. Camera notification enrollment is not reconciled explicitly here. The earlier 28,829-second incident snapshot had no accepted camera events. The prototype uses a separate enrollment path. No evidence isolates enrollment as the cause.

**Recommended change and verification**

Track registration status and age, transport, callback, parsing, deduplication, policy, HomeKit dispatch and rejection counts independently. Reconcile only confirmed enrollment requirements for authorized cameras. Use bounded recovery with backoff. Never use video as a health probe.

[src/halo_server/ring/events.py:260-322](../../src/halo_server/ring/events.py) · [src/halo_server/ring/devices.py:71](../../src/halo_server/ring/devices.py) · [src/halo_server/homekit/service_backend.py:466](../../src/halo_server/homekit/service_backend.py) · [docs/engineering/media-first-reassessment-2026-11-16.md:29-67](../../docs/engineering/media-first-reassessment-2026-11-16.md) · [Prototype / src/ring-account.ts:117-158](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-account.ts)

### R06 · The SDK listener’s periodic renewal ends after one refresh

**High** · Code path

The locked Ring listener uses a 12-hour threshold. Its timer sleeps for elapsed time plus a second, then breaks out of the loop after refreshing the session and re-registering. A transport that stays up no longer has that periodic task. This cannot explain the earlier eight-hour sample on its own.

**Recommended change and verification**

Test several days of virtual time and transient failures. Assign exactly one renewal owner, watch its last success and preserve account-generation fencing. Confirm the SDK or a newer supported version handles repeat registration.

[src/halo_server/ring/events.py:267-321](../../src/halo_server/ring/events.py) · [uv.lock](../../uv.lock) · [docs/engineering/media-first-reassessment-2026-11-16.md:65-68](../../docs/engineering/media-first-reassessment-2026-11-16.md)

### R07 · Recording status hides the last successful step

**High** · Code path

The server’s aggregate readiness accepts history from any selected camera. The UI’s Supported label reflects video capability. The adapter’s acknowledgment and close callbacks discard the stream ID and reason. A user cannot distinguish missing motion, a missing format, refused acquisition, partial delivery and a saved clip.

**Recommended change and verification**

Show a per-camera sequence with last timestamp and outcome at each step. Keep transport acknowledgment separate from owner-confirmed playback. Include the source owner, open reason, elapsed time, deadline and reason for stopping. Persist no recording data in this trace.

[src/halo_server/homekit/bridge.py:1103-1126](../../src/halo_server/homekit/bridge.py) · [homekit-adapter/src/recording.ts:242-272](../../homekit-adapter/src/recording.ts) · [web-ui/src/lib/recording.ts:17-35](../../web-ui/src/lib/recording.ts) · [src/halo_server/owner_state.py:69-83](../../src/halo_server/owner_state.py)

### R08 · Apple Home recording remains unproven

**Blocker** · Prior evidence

Apple Home sent recording and audio switches for the paired standalone camera. The retained run shows zero selected-format writes and zero format rejections. A later attempt with four-second fragments stopped in the account worker before accessory publication, roughly 3.45 seconds into startup, with zero sources. The two attempts failed at different stages. There is no basis for blaming a missing Apple home hub or requiring the separate Halo Bridge.

**Recommended change and verification**

Verify reliable publication with media disarmed. Record advertised capabilities, restored state, actual format writes and rejection reasons. Only after valid selection should a separately authorized event test measure motion, request, fragments, acknowledgment, timeline visibility and playback with sound.

Private qualification notes

### R09 · Cold recording cannot provide footage from before a sleeping source opened

**High** · Unverified

The prototype advertises 4,000 ms of prebuffer and 4,000 ms fragments. An on-demand source has no video from before it started unless another legitimate source supplied it. The four-second advertisement does not establish acceptance of a shorter beginning, and the previous controller behavior does not prove a required Apple timeout.

**Recommended change and verification**

Keep continuous capture disabled. Document the missing interval and measure trigger to first decodable picture and sound. If the controller consistently rejects the cold path, report that combination as unsupported until another permitted source is demonstrated.

[Prototype / src/recording-capabilities.ts:4-17](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/recording-capabilities.ts) · [Prototype / src/events.ts:85-151](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/events.ts) · Private qualification notes


## Video, audio and workers

Keep the successful one-camera path as a reference. Test realistic negotiated formats, delayed startup and failed workers.

### M01 · Slower acquisition can cut off the final recording fragment

**High** · Reproduced

A generated 1080p15/AAC 24 kHz run with four-second keyframes and fragments and 6.1 seconds of injected startup delay reached source-ready at +7.279 s, initialization at +11.137 s and media at +15.171, 19.126, 23.155 and 27.203 s. All four fragments were nonfinal. At +30.035 s the source stopped and the HomeKit Data Stream closed with reason 7. The matching no-delay control delivered a final marker, decoded and returned idle. The coordinator counts 30 seconds from demand while a later worker starts a 25-second timer.

**Recommended change and verification**

Pass one absolute deadline through acquisition, encoding, final flush and acknowledgment. Reserve end-of-stream time inside that limit. Add a delayed-source test using natural termination, with no early fixture finish. Never extend a safety cap to get a passing result.

[Prototype / src/events.ts:112-115,147-151](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/events.ts) · [Prototype / src/ring-media-worker.ts:237](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-media-worker.ts) · [Prototype / src/media/received-media.ts:310-340,380-393](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/media/received-media.ts) · [Prototype / test/guarded-pipeline.test.ts:104-146](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/guarded-pipeline.test.ts)

### M02 · A complete fragment waits for the next one

**High** · Reproduced

Both implementations look ahead to identify the true last chunk. With four-second keyframes and fragments, one generated prototype run queued initialization around +4.95 s and first media around +8.99 s. The stock synthetic peer’s three-second wait expired in this experiment. Extending only the test peer’s wait allowed decoding. This delay belongs to recording, not ordinary Live View.

**Recommended change and verification**

Instrument encoded, queued, written and acknowledged times. Test whether earlier delivery is possible with a correct terminal marker and real media. Exercise production-shaped intervals and timeouts. The synthetic peer does not establish Apple’s timeout.

[homekit-adapter/src/recording.ts:249-263](../../homekit-adapter/src/recording.ts) · [Prototype / src/media/received-media.ts:327-340](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/media/received-media.ts) · [Prototype / src/hds-test-peer.ts:192,236](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/hds-test-peer.ts) · [Prototype / src/homekit.ts:83-95](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/homekit.ts)

### M03 · A burst of discarded camera events can stop the accessory

**High** · Reproduced

In an in-memory worker test, 16 ignored notifications left the account ready. At 17, 16 diagnostics were accepted and the worker exited with code 1. Ignored traffic consumes the same 16 outstanding calls as critical control traffic. This differs from the historical exit code 20.

**Recommended change and verification**

Coalesce harmless counters and reserve capacity for control and closure. Test sustained unrelated-event bursts with zero nonselected opens. Preserve immediate shutdown on actual parent loss.

[Prototype / src/ring-account.ts:117-125](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-account.ts) · [Prototype / src/worker-rpc.ts:4-5,31-36](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/worker-rpc.ts) · [Prototype / src/ring-account-worker.ts:50-57](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-account-worker.ts) · [Prototype / src/run-one-camera.ts:178-179](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/run-one-camera.ts)

### M04 · Optional monitoring can terminate a healthy stream

**High** · Code path

The launcher samples resources every second. A status timeout is caught as a missing sample, yet the worker interface closes the shared channel on timeout. Losing that channel causes capture teardown. A slow diagnostic response can thus take down playback.

**Recommended change and verification**

Treat samples as droppable and allow safe late responses for optional requests. Keep owner loss and mandatory command deadlines fatal. Delay only the status response while feeding video and verify uninterrupted delivery and immediate Stop.

[Prototype / src/run-one-camera.ts:264-276](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/run-one-camera.ts) · [Prototype / src/guarded-ring.ts:186-188](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/guarded-ring.ts) · [Prototype / src/worker-rpc.ts:31-40,88-89](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/worker-rpc.ts) · [Prototype / src/capture-process.ts:55](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/capture-process.ts)

### M05 · Events are dropped during startup and older ones can spend a fresh grant

**High** · Code path

The account marks events seen before the destination exists. The callback can discard early events and later duplicates. Conversely, the event age allowance can include motion from before arming. There is no comparison to the current arm timestamp at media admission.

**Recommended change and verification**

Queue a bounded, fresh notification for publication readiness. Never grant media from a pre-arm event or replay. Relate the event’s epoch to the active grant and device and test both sides of the arming boundary.

[Prototype / src/ring-account.ts:117-125,155-158](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-account.ts) · [Prototype / src/run-one-camera.ts:123,178-220](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/run-one-camera.ts) · [Prototype / src/qualification-control.ts:62](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/qualification-control.ts) · [Prototype / src/ring-events.ts:28-33](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-events.ts)

### M06 · Physical Ring video cannot currently qualify for direct copy

**High** · Code path

Copy eligibility requires measured source dimensions, profile, level, cadence, bitrate and keyframe interval. Fixtures can supply those bounds. The real peer provides payload and codec metadata without the required source descriptor. The prototype currently encodes real output even where copy might be possible. The saved 1440p to 720p example did require resizing.

**Recommended change and verification**

Build defensible bounds from observed stream parameters and cadence. Use an undecorated physical-shaped fixture for both compatible and incompatible receivers. Verify unchanged compressed payload when copying and record an explicit reason whenever adaptation is needed.

[Prototype / src/ring-peer.ts:6-8,47-48](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-peer.ts) · [Prototype / src/ring-media-worker.ts:199-209](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-media-worker.ts) · [Prototype / src/media/received-media.ts:131-136,712,739](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/media/received-media.ts) · [src/halo_server/media/transcode.py:582-627](../../src/halo_server/media/transcode.py)

### M07 · Some output selections can spend a camera open before failing validation

**High** · Code path

The prototype Live View front end accepts up to 1,500-byte MTU and 512 kbit/s audio. The media stage caps them at 1,378 and 128. A 1080p selection at level 3.1 can also pass the first stage. For recording, a permitted 20 Mbit/s × 4 s represents 10 MB before overhead, above an 8 MiB message limit.

**Recommended change and verification**

Use one capability validator before reserving media. Check combinations, burst and serialization overhead against hard limits. Test exact boundaries. Reject unsupported choices early or use bounded chunking where permitted. Keep valid high-quality modes.

[Prototype / src/homekit-live.ts:189-215](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/homekit-live.ts) · [Prototype / src/media/received-media.ts:98-106,235-245](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/media/received-media.ts) · [Prototype / src/homekit.ts:295-303](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/homekit.ts) · [Prototype / src/media/fmp4.ts:124-135](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/media/fmp4.ts) · [Prototype / src/worker-rpc.ts:4,45](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/worker-rpc.ts)

### M08 · Delayed audio or missing sender clocks can block all video

**High** · Code path

Live startup waits for observed sound and the media path waits for both source clocks with a one-second clock deadline. Late audio or a camera that sends no usable audio may prevent any picture. The test accessory offers a narrower set of choices than the general server.

**Recommended change and verification**

Test microphone-disabled, delayed audio, PCMU, Opus and delayed reports. Define a truthful video-only outcome when supported. Keep requested sound explicit and surface failures without a silent substitute or a new source open.

[Prototype / src/ring-media-worker.ts:306-318](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-media-worker.ts) · [Prototype / src/media/received-media.ts:653-660,732](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/media/received-media.ts) · [Prototype / src/run-one-camera.ts:185-194](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/run-one-camera.ts)

### M09 · Audio fidelity and direct-copy startup checks are still timing-sensitive

**High** · Offline signal

The full prototype run failed two generated 24 kHz Opus comparisons at 20 and 40 ms. Correlations were 0.141 and 0.161 against a required value above 0.98. Both passed on focused rerun. Different copy-clock cases exceeded the 250 ms startup snapshot deadline on separate runs. This shows run-to-run variation, with no evidence yet of sound corruption in Apple Home.

**Recommended change and verification**

Record aligned source and output sample positions, scheduler delay and encoder readiness for each run. Repeat at idle and under controlled load. Preserve the libopus decoder, natural audio, clock tests and strict thresholds. Refresh stale startup data from a new keyframe within the same grant.

[Prototype / test/media-live-opus.test.ts:19-45,125-146](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/media-live-opus.test.ts) · [Prototype / test/media-clock.test.ts:41-78](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/media-clock.test.ts) · [Prototype / src/media/received-media.ts:687-699](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/media/received-media.ts)

### M10 · Current tests can miss missing pictures at the start of a clip

**Medium** · Offline signal

A generated full-duration recording reported first video at 1.061 s and first audio at 0. A shorter fixture reported 0.068 s and 0. This is a leading gap in a test, with no proof of persistent drift. Some 1080p tests upscale 320 × 180 input, which cannot establish detail retention.

**Recommended change and verification**

Measure first decodable video against first audible samples, then track synchronized flashes and sound markers through the entire clip. Use native-resolution detail, motion and low-amplitude ambient fixtures. Compare reference and output at matched frame times.

[Prototype / test/guarded-pipeline.test.ts:107-146](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/guarded-pipeline.test.ts) · [Prototype / test/media-fixture.ts:17-29](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/media-fixture.ts) · [Prototype / test/media-clock.test.ts:41-78](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/media-clock.test.ts)

### M11 · Two serial inventory checks sit on the opening path

**Medium** · Code path

The prototype checks the chosen camera and re-fetches metadata before signaling. Earlier hardware timing attributed about 422 ms to a metadata refresh in one run. The potential saving from consolidation has not been measured.

**Recommended change and verification**

Eliminate duplicate lookup work within a single bounded opening while retaining the last authoritative identity, access and privacy check. Time account, signaling, first usable packets, encoder and first phone presentation separately.

[Prototype / src/guarded-ring.ts:145-149](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/guarded-ring.ts) · [Prototype / src/ring-account.ts:179-211](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-account.ts) · Private qualification notes

### M12 · Worker exits obscure the source of failure

**Medium** · Code path

The media worker exits with status zero for certain uncaught exceptions and rejected promises. Recording errors can collapse into a generic outcome. The account worker uses a separate failure code, but the last startup receipt lacks the cause. Cleanup success is easy to confuse with media success.

**Recommended change and verification**

Keep separate stage, reason, exit status and cleanup proof. Exercise each worker failure. Report fixed categories without private payloads, credentials or footage.

[Prototype / src/ring-media-worker.ts:76-93,252-255](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-media-worker.ts) · [Prototype / src/ring-account-worker.ts:131-136](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/ring-account-worker.ts) · [Prototype / src/run-one-camera.ts:130-150](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/run-one-camera.ts)

### M13 · The server’s copy-to-encode transition can discard useful frames

**Medium** · Code path

In the Python path, once a non-keyframe cannot fit the copy budget or cadence, output may wait for a new independent frame. Adaptation can then persist until a reset or reconfiguration. This creates a plausible interruption at a bitrate boundary. There is no evidence that it caused the prior phone stutter.

**Recommended change and verification**

Replay bounded bitrate bursts and long keyframe intervals. Measure missed frames and time to a clean switch. Reuse the prototype’s successful staged handoff where appropriate while enforcing per-output limits and a single shared source.

[src/halo_server/media/transcode.py:466-501,582-631](../../src/halo_server/media/transcode.py) · [src/halo_server/media/homekit_live.py:902-980,1027-1086](../../src/halo_server/media/homekit_live.py) · Private qualification notes

### M14 · There is no controlled fidelity comparison against Ring and Scrypted

**Medium** · Scope gap

The strongest isolated evidence is a successful playback and reopen on one model. One earlier excerpt measured 2560 × 1440 input around 3.01 Mbit/s and 1280 × 720 output around 0.30 Mbit/s. The receiver later requested 640 × 360. Continuous sound and clean packet spacing cannot establish how much fine detail or quiet ambience survived, what Ring removed upstream, or comparative startup reliability.

**Recommended change and verification**

Use the same model, scene, network and receiver. Separate first phone picture from server acknowledgment. Gather median and p95 across repeated authorized openings, keyframe gaps, active drops, audio alignment, gain, clipping, weak-signal preservation and cost per session. Start with repeatable synthetic material. Keep any later private comparison opt-in, local and short.

Private qualification notes · [Prototype / test/media-live-opus.test.ts:19-45](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/media-live-opus.test.ts)


## Sensors, alarms and lights

Preserve individual state changes, correct freshness and explicit authority for every action.

### D01 · Short sensor transitions can disappear while publishing

**High** · Code path

The bridge preserves ordered security-system transitions, but other services can be reduced to the latest catalog while a write is pending. An open then closed contact or a brief pulse can disappear before HomeKit sees the active edge. This could affect automations even when the final tile is correct.

**Recommended change and verification**

Buffer bounded, ordered changes for discrete sensor states. Coalesce only replaceable telemetry. Force a blocked writer, toggle each service twice and assert both transitions or an explicit overflow notice and resynchronization.

[src/halo_server/devices/bridge.py:128-132](../../src/halo_server/devices/bridge.py) · [src/halo_server/devices/publication.py:90-95,124-126,277-291,351-408](../../src/halo_server/devices/publication.py)

### D02 · An older motion value can be presented with a fresh timestamp

**High** · Reproduced

When a hub sends only faulted, a previous motionStatus can still win the value selection. A clear state at time 100 remained clear when faulted became true at 500 and appeared freshly observed at 500. Reversing the values reproduced the opposite error.

**Recommended change and verification**

Bind each chosen value to the timestamp and semantics of that exact field. Test partial and reordered updates, both aliases, conflicts and expiry. Keep incompatible observations unknown.

[src/halo_server/ring/hub/store.py:713-721,1151-1152](../../src/halo_server/ring/hub/store.py) · [src/halo_server/devices/provider.py:826-839,1021-1055,1250](../../src/halo_server/devices/provider.py)

### D03 · An authoritative removal can leave a child looking available

**High** · Code path

A full hub inventory replaces that hub’s list. When some other source is incomplete, missing child identities may remain in the aggregate catalog. The missing-key handling is selective. Existing observations can continue to look current until expiry, up to 360 seconds on the reviewed path.

**Recommended change and verification**

Track completeness per provider and location. Retire a missing child immediately when its own inventory is authoritative. Keep pairing identity separate from availability. Simulate a partial cloud refresh concurrent with hub removal.

[src/halo_server/ring/hub/store.py:1109-1122](../../src/halo_server/ring/hub/store.py) · [src/halo_server/devices/provider.py:888-899,925-948](../../src/halo_server/devices/provider.py) · [src/halo_server/devices/catalog.py:111-125](../../src/halo_server/devices/catalog.py) · [src/halo_server/devices/publication.py:458-477](../../src/halo_server/devices/publication.py)

### D04 · Removed devices consume the catalog indefinitely

**Medium** · Reproduced

A complete list of 1,024 synthetic devices followed by a complete empty list left zero present and 1,024 stale entries. Adding a single replacement then failed with device catalog capacity reached. Stale entries also keep the inventory looking incomplete. This is a churn boundary, not an estimate of typical home size.

**Recommended change and verification**

Age out obsolete observations independently from durable HomeKit identities. Preserve selected accessories, exclusions and active operations. Exercise repeated add/remove cycles and report live, retained and available counts separately.

[src/halo_server/devices/catalog.py:111-125,145-151](../../src/halo_server/devices/catalog.py) · [src/halo_server/devices/monitor.py:304](../../src/halo_server/devices/monitor.py) · [src/halo_server/devices/bridge_registry.py:26-28](../../src/halo_server/devices/bridge_registry.py)

### D05 · A single Chime accelerates broad inventory polling

**Medium** · Code path

The provider switches the shared REST interval from 300 seconds to 20 when a Chime is present. That is up to 15 times the polling frequency. A service with many cameras pays a cost for a single fast-changing field. Actual account traffic was not measured.

**Recommended change and verification**

Use narrower Chime refreshes if the provider supports them. Otherwise adapt refresh to visible or pending controls, share in-flight work and retain bounded background updates. Compare hourly requests and stale-state time on a mixed fixture.

[src/halo_server/devices/provider.py:124,356-386,414](../../src/halo_server/devices/provider.py)

### D06 · The device catalog is broader than Apple Home exposure

**Medium** · Scope gap

The registry maps contacts, motion, leaks, smoke, CO, security, lights and selected keypad behavior. Provider data can include more health or environmental fields. Newer Chimes, generic outlets, locks, valves, thermostats and access products lack a general supported workflow. A discovered device is not necessarily controllable.

**Recommended change and verification**

Publish a capability matrix by model and field with observed, readable, controllable and exposed states. Prioritize verified battery, tamper and temperature where supported. Keep panic, dispatch, bypass and alarm cancellation outside ordinary automations. Respect the 149-child bridge limit.

[src/halo_server/devices/bridge_registry.py:26-61](../../src/halo_server/devices/bridge_registry.py) · [src/halo_server/devices/provider.py:978-1003](../../src/halo_server/devices/provider.py) · [docs/server-guide.md:312-339](../../docs/server-guide.md)

### D07 · The physical-switch floodlight use case has no proven hold

**Medium** · Unverified

Camera lights use Ring’s native on/off behavior. The projection cannot reliably identify the activation source, and the manual timer remains unverified. Motion duration is a different setting. A Kasa automation could switch a light on yet still encounter a firmware shutoff.

**Recommended change and verification**

Document per-model observations for manual versus motion commands. Verify off precedence, overlapping motion and reconnection before promising a hold. Do not continually resend On to force the result.

[src/halo_server/camera_lighting.py:90-125,175-182](../../src/halo_server/camera_lighting.py) · [docs/server-guide.md:339-352](../../docs/server-guide.md)


## Web controls and administration

Prioritize the reliability of stopping, saving and knowing what happened.

### C01 · The web control journal eventually fills permanently

**High** · Reproduced

With 4,095 simulated terminal records, one more control completed. Two fresh instances using the same journal then rejected new work with HTTP 429 capacity. The whole journal is rewritten for state changes. Its separate 4 MiB storage limit can bind sooner. Restart history has its own 256-entry limit.

**Recommended change and verification**

Keep pending and uncertain outcomes. Bound completed history with restart-safe deduplication and an explicit retention window. Add capacity warnings, export and recovery. Verify repeated restarts and more than 10,000 simulated actions without duplicate commands.

[src/halo_server/web/operations.py:16-17,82-90,134-147,165-172,212-215,280-300](../../src/halo_server/web/operations.py) · [src/halo_server/web_restart.py:215-218](../../src/halo_server/web_restart.py)

### C02 · Siren Stop competes with routine settings work

**High** · Reproduced

While a synthetic camera-selection operation was pending, a simulated Stop returned HTTP 429 busy. The screen clears controls and waits for five requests, each with a 45-second timeout. Stop is disabled while loading or busy. The siren itself is limited to 30 seconds, so a slow unrelated request can consume the useful Stop window.

**Recommended change and verification**

Give Stop an independent, prioritized command path. Preserve authentication, camera identity, fresh authority, ordering against On and the hardware duration limit. Test Stop during pending saves, slow reads and uncertain results. No physical siren test was conducted.

[web-ui/src/pages/Devices.svelte:141-206,266-275,645-655](../../web-ui/src/pages/Devices.svelte) · [web-ui/src/lib/api.ts:92](../../web-ui/src/lib/api.ts) · [src/halo_server/web/routes.py:493-518](../../src/halo_server/web/routes.py) · [src/halo_server/web/operations.py:181-215](../../src/halo_server/web/operations.py)

### C03 · HomeKit camera controls have a separate lifetime ceiling

**High** · Code path

The broker keeps every control operation ID in a set, including rejected attempts. Once it holds 4,096 unique IDs in a boot, further camera control requests return busy. Only retiring the boot clears this set. This limit is independent of the web journal.

**Recommended change and verification**

Define bounded replay protection with an explicit validity horizon and safe expiry. Reserve capacity for urgent Off. Run a long-lived broker with accepted, rejected and duplicate IDs and verify that legitimate requests continue.

[src/halo_server/homekit/broker.py:27,140,232,366-384](../../src/halo_server/homekit/broker.py)

### C04 · Client clock drift can enable stale controls or hide fresh ones

**High** · Reproduced

The page compares a browser wall clock with the server timestamp. In the real isFresh function, a browser 16 seconds ahead rejected a fresh observation. A browser 60 seconds behind accepted a minute-old observation. Backend checks still apply.

**Recommended change and verification**

Use the server’s stale decision plus monotonic elapsed time since receipt in the browser. Invalidate after suspension or loss of connectivity. Test drift in both directions, resume and reconnect.

[web-ui/src/lib/model.ts:27-37](../../web-ui/src/lib/model.ts) · [src/halo_server/web/state.py:66-92](../../src/halo_server/web/state.py)

### C05 · Camera controls can go stale while the rest of the page updates

**High** · Code path

The authority key includes registry revision but omits recording revision. An Apple Home change or a second browser tab can update adjacent summary flags while the detail view retains its previous toggle and revision. A later save can be rejected. Global Refresh reads the summary, leaving several detail panels untouched.

**Recommended change and verification**

Load panels independently. Refresh affected details on revision change, reconnect and explicit refresh. Preserve in-progress edits, show conflicts locally and keep current controls usable when an unrelated panel fails.

[web-ui/src/lib/model.ts:18-26](../../web-ui/src/lib/model.ts) · [web-ui/src/pages/Devices.svelte:93-160,295-312,593-633](../../web-ui/src/pages/Devices.svelte) · [web-ui/src/App.svelte:119-128,424-429](../../web-ui/src/App.svelte) · [src/halo_server/homekit/bridge.py:935-942](../../src/halo_server/homekit/bridge.py)

### C06 · Restart can ask for confirmation without offering a way to provide it

**Medium** · Code path

The restart route requires recent authentication within 300 seconds. The signed-in session can last 1,800 idle seconds. The settings handler posts after a confirmation dialog without invoking the existing password step. Success refreshes the global summary but can leave saved and running settings out of sync.

**Recommended change and verification**

Use the existing reauthentication flow before restart, reconcile the result once, then reload both running and saved settings. Test an active session older than five minutes and an interrupted restart. Never replay an uncertain restart.

[web-ui/src/pages/Settings.svelte:354-381,684-696](../../web-ui/src/pages/Settings.svelte) · [src/halo_server/web/routes.py:1012-1015](../../src/halo_server/web/routes.py) · [src/halo_server/web/auth.py:26-28,297-301](../../src/halo_server/web/auth.py)

### C07 · Switching to an authenticator can cancel Ring sign-in

**Medium** · Code path

When Settings becomes hidden, it can delete the pending Ring challenge. Retrieving a code on the same phone can therefore undo the step the user needs to complete.

**Recommended change and verification**

Clear typed credentials immediately and retain only the server-bound challenge until its short expiry or explicit cancellation. Verify app switching, expiry, account replacement and sign-out. Continue hiding pairing codes on blur.

[web-ui/src/pages/Settings.svelte:104-114,219-236,277-289](../../web-ui/src/pages/Settings.svelte)

### C08 · Late settings saves can overwrite newer edits

**Medium** · Code path

Host and port controls remain editable while the earlier save is pending. Its eventual response repopulates fields and can replace edits made after submission.

**Recommended change and verification**

Disable only the submitted fields or compare a draft revision before applying a result. Separate changes saved from changes currently running. Test edits during a delayed response.

[web-ui/src/pages/Settings.svelte:186-209,558-595](../../web-ui/src/pages/Settings.svelte)

### C09 · Activity cannot reliably explain what happened to a device

**Medium** · Code path

Camera identifiers have a dedicated path, whereas actions involving a panel, keypad, Chime or light can appear under Server. The recent receipt projection drops time and target. A generic rejected entry does not tell an owner which device needs attention.

**Recommended change and verification**

Add a safe device reference, human-readable action, source, local time, outcome, explanation and link to the affected control. Separate requested, sent, observed and uncertain outcomes. Never include command secrets or event bodies.

[src/halo_server/service.py:630-636,672-677](../../src/halo_server/service.py) · [src/halo_server/owner_activity.py:57-80](../../src/halo_server/owner_activity.py) · [src/halo_server/web/routes.py:1032-1042](../../src/halo_server/web/routes.py) · [web-ui/src/pages/Activity.svelte:30-54](../../web-ui/src/pages/Activity.svelte)

### C10 · Large homes can lose visible rows while retaining excessive history

**Medium** · Code path

The summary trims activity and device rows to a 128 KiB wire budget, without a paginated remainder. The state service holds up to 256 full snapshots, even though replay above 16 updates falls back to fresh state. Deep copies and serialization grow with every result.

**Recommended change and verification**

Separate compact live status from paged inventory and history. Retain only useful replay depth or changes. Profile allocation, response bytes and time with 7, 149 and 1,024 device fixtures. Keep truncation explicit.

[src/halo_server/owner_state.py:12-14,121-141](../../src/halo_server/owner_state.py) · [src/halo_server/web/state.py:30-49,85-138](../../src/halo_server/web/state.py) · [web-ui/src/pages/Overview.svelte:87-97](../../web-ui/src/pages/Overview.svelte)


## Installation, tests and maintenance

Make installation, upgrades and the reviewed source reproducible before shipping.

### B01 · Upgrade can forget that the previous services were running

**High** · Code path

Activation records desired service state in memory, then stops the units before taking the nonblocking lifetime lock. A busy lock or another error before selection can exit before rollback. A retry can now see two stopped units and verify them as correctly stopped. A selected release may appear active while the service is down.

**Recommended change and verification**

Preserve original running and enabled states durably through every potentially interruptible step. Recover or explicitly report an interrupted stop before accepting a new selection. Test a held lock, interruption on both sides of selection and all four web/daemon starting combinations. Keep the exclusive ownership lock.

[src/halo_server/release_activation.py:452-532](../../src/halo_server/release_activation.py) · [src/halo_server/release_services.py:236-249,359-393](../../src/halo_server/release_services.py) · [tests/test_release_activation.py:173-200](../../tests/test_release_activation.py)

### B02 · A host update can strand the managed installation

**High** · Prior evidence

The previous recovery report records a Python, glibc and zlib mismatch after an OS update. Managed startup checks exact interpreter and library bytes. Restart preflight can approve the currently running unit without proving that the next launch will pass. Existing launchers embed the interpreter path and activation installs them only for an empty selection.

**Recommended change and verification**

Verify the full next launch before stopping. Offer a clear host-drift report and controlled, reversible launcher migration. Qualify a changed interpreter path and changed library bytes in a disposable prefix. Preserve host verification and the reader floor.

[docs/engineering/recording-activation-recovery-2026-11-16.md:8](../../docs/engineering/recording-activation-recovery-2026-11-16.md) · [src/halo_server/web_restart.py:166-218](../../src/halo_server/web_restart.py) · [src/halo_server/release.py:333-350](../../src/halo_server/release.py) · [src/halo_server/release_launcher.py:125-135,168-191](../../src/halo_server/release_launcher.py) · [src/halo_server/release_activation.py:473-475](../../src/halo_server/release_activation.py)

### B03 · Web readiness can claim controls work when writes are blocked

**High** · Code path

A journal save failure can latch operations off. Web health primarily checks readiness and drain state. During an interrupted update, the console can also stay in maintenance if drain starts but the upgrade cannot proceed.

**Recommended change and verification**

Reflect the operation store’s acceptance state, remaining capacity and drain owner in health checks. Offer an explicit recovery path after confirming pending writes. Never resend an uncertain physical action.

[src/halo_server/web/server.py:102-109](../../src/halo_server/web/server.py) · [src/halo_server/web/operations.py:210-215,280-300](../../src/halo_server/web/operations.py) · [src/halo_server/web/routes.py:159-175,1091-1092](../../src/halo_server/web/routes.py) · [src/halo_server/release_services.py:301-315](../../src/halo_server/release_services.py)

### B04 · The packaged revision can misrepresent the running code

**High** · Code path

The builder accepts a caller-supplied revision, reads the minimum reader from its working tree, hardcodes a package version and accepts separately produced Python and compiled adapter inputs. CI validates the wheel and browser paths. It does not complete the managed archive installation, upgrade and rollback on an independent host.

**Recommended change and verification**

Derive version and revision from verified build inputs. Match the wheel, adapter, frontend and reader policy to a single source manifest. Test a real managed archive, mixed artifact refusal and rollback with a retained pairing fixture.

[tools/build_release.py:181-183,234-243,271-276,315-331,446-448,526-546](../../tools/build_release.py) · [.github/workflows/ci.yml:219-253](../../.github/workflows/ci.yml) · [src/halo_server/release_execution.py:11](../../src/halo_server/release_execution.py)

### B05 · Startup performs repeated whole-release reads

**Medium** · Code path

The selected-release entry verifies the file tree before execution. The fresh bootstrap process verifies again. The file reader accumulates chunks then joins them, potentially duplicating a large file in memory. Cold-start time and resident memory cost are unmeasured.

**Recommended change and verification**

Stream file hashes while retaining metadata and identity checks. Benchmark cold and warm starts on a realistic archive. Preserve verification at each required process boundary unless an equally strong handoff is proven.

[src/halo_server/release.py:130-163,291-294,358-368,397-402,449-493](../../src/halo_server/release.py) · [tools/build_release.py:38-45](../../tools/build_release.py)

### B06 · The working tree fails a required formatting check

**High** · Reproduced

Ruff lint passed. Formatting flagged homekit/runtime.py, media/buffer.py, test_homekit_live_join.py, test_homekit_runtime_bursts.py and test_homekit_runtime_diagnostics.py. They are covered by the CI formatting step. This is a local result for the working tree, independent of the status of any remote run.

**Recommended change and verification**

Apply formatting in a separate reviewable change, then run the exact workflow commands. Retain all existing uncommitted media work.

[.github/workflows/ci.yml:63-65](../../.github/workflows/ci.yml) · [src/halo_server/homekit/runtime.py](../../src/halo_server/homekit/runtime.py) · [src/halo_server/media/buffer.py](../../src/halo_server/media/buffer.py) · [tests/test_homekit_live_join.py](../../tests/test_homekit_live_join.py) · [tests/test_homekit_runtime_bursts.py](../../tests/test_homekit_runtime_bursts.py) · [tests/test_homekit_runtime_diagnostics.py](../../tests/test_homekit_runtime_diagnostics.py)

### B07 · Browser coverage misses a failure in both engines

**Medium** · Reproduced

The noncamera fixture expects four camera detail reads. The UI now requests five, including privacy. Both engines failed at line 472. Changing only the counts in a temporary fixture let both finish. Firefox also timed out once waiting for Use reported volume before passing unchanged. CI runs the general and pairing checks in Chromium.

**Recommended change and verification**

Assert the expected request names, not just their count. Verify no cross-device requests. Replace the Chime count-then-click timing race with observed-state assertions. Run the specialized checks, upgrade path and Firefox on releases.

[web-ui/scripts/noncamera-smoke.mjs:472-482,497,567](../../web-ui/scripts/noncamera-smoke.mjs) · [web-ui/scripts/chime-smoke.mjs:469-471](../../web-ui/scripts/chime-smoke.mjs) · [web-ui/src/pages/Devices.svelte:141-158](../../web-ui/src/pages/Devices.svelte) · [.github/workflows/ci.yml:235-242](../../.github/workflows/ci.yml)

### B08 · Environment and timing assumptions obscure genuine regressions

**Medium** · Offline signal

The Python late-reply test applies a 50 ms timeout before the adapter even starts. It can fail during startup before exercising the intended delayed reply. Prototype permissions fixtures depend on process umask. A capture test relies on ten-millisecond waits for fake diagnostic writes. The main suites also rely on native media packages and isolated network fixtures.

**Recommended change and verification**

Separate startup and request deadlines, use deterministic file modes and write completion signals, and document an isolated test environment. Record load-sensitive timing results separately from contract results. Keep real media deadlines enforced.

[tests/test_homekit_runtime_dispatch.py:169-192](../../tests/test_homekit_runtime_dispatch.py) · [Prototype / test/authorization.test.ts:36-48](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/authorization.test.ts) · [Prototype / test/physical-run-claim.test.ts:85-95](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/physical-run-claim.test.ts) · [Prototype / test/delivery-probe.test.ts:78-100](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/delivery-probe.test.ts)

### B09 · Two active media paths lack a single recoverable release baseline

**High** · Code path

The review found 17 modified files and 10 untracked paths in the server checkout. Its tracked delta is +712/−96. The separate prototype is outside that repository. A regular prototype test run writes dated evidence. A future checkout of the server revision alone will not recover the exact reviewed system.

**Recommended change and verification**

Preserve a reviewed, credential-free snapshot of intended source and dependency versions. Separate disposable test outputs from immutable hardware receipts. Keep real account data, pairings and private media out of version control. Select one future camera acquisition owner before integration.

[docs/engineering/recording-activation-recovery-2026-11-16.md:27](../../docs/engineering/recording-activation-recovery-2026-11-16.md) · [Prototype / package.json:11](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/package.json) · [Prototype / test/media-normal-reopen.test.ts:268](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/media-normal-reopen.test.ts) · [Prototype / test/homekit-normal-reopen.test.ts:136](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/test/homekit-normal-reopen.test.ts)

### B10 · Media compatibility depends on private library details

**Medium** · Code path

The Python receiver patches aiortc internals and a specific Ring close path at import time. Checks for receiver fields, code shape and approved versions reduce risk, but even a small upgrade can change behavior. The Python run also reported deprecations in Ring authentication and the GI event-loop integration.

**Recommended change and verification**

Keep the known-good pins for now. Consolidate compatibility hooks behind tested boundaries and qualify each dependency change against packet reassembly, audio decoding, termination and optional RTSP. Track removal of each patch when upstream behavior is verified.

[src/halo_server/media/ring_media.py:1-9,287-305,378-423,521-610](../../src/halo_server/media/ring_media.py) · [src/halo_server/media/rtsp.py:38-106](../../src/halo_server/media/rtsp.py) · [pyproject.toml](../../pyproject.toml) · [uv.lock](../../uv.lock)

### B11 · A few large files own too many lifecycle decisions

**Medium** · Code path

The daemon service spans 2,933 lines. Ring media reception alone is a 609-line function. The live manager is 1,998 lines. The adapter session spans 1,001. Timers, ownership, diagnostics, callbacks and policy are intertwined. The cleanup failure in this audit is a concrete example of the coupling.

**Recommended change and verification**

Extract session ownership and cleanup first, then split receiving, output adaptation and diagnostics behind their existing tested behavior. Keep authorization decisions centralized. Avoid a wholesale rewrite of device discovery, pairing and administration.

[src/halo_server/service.py:1,693,1440](../../src/halo_server/service.py) · [src/halo_server/media/ring_media.py:1514-2122](../../src/halo_server/media/ring_media.py) · [src/halo_server/media/homekit_live.py:401](../../src/halo_server/media/homekit_live.py) · [homekit-adapter/src/session.ts:105](../../homekit-adapter/src/session.ts)

### B12 · Documentation and support tiers need to follow the evidence

**Medium** · Scope gap

The README presents per-camera Secure Video support. The guide and terminal UI warn about warm capture, but the product does not yet have a proved post-trigger timeline recording. The prototype is a guarded one-camera runner. It lacks general snapshots, talkback, bridge administration and unattended operation. Arch and Ubuntu are the main native targets. Other Linux versions and hardware remain separate qualification work.

**Recommended change and verification**

Set distinct labels for tested Live View, experimental recording, supported accessory models and platform qualification. Align CLI, terminal and browser wording with the same policy. Keep the optional compatibility interface isolated. Remove obsolete promises before a public release.

[README.md:48-50,86-90](../../README.md) · [docs/server-guide.md:18-44,270-310](../../docs/server-guide.md) · [src/halo_server/tui/homekit.py:66-78](../../src/halo_server/tui/homekit.py) · [Prototype / src/homekit-live.ts:132-136](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/homekit-live.ts) · [Prototype / src/run-one-camera.ts:180-200](https://github.com/JamesFromFL/halo-server/blob/one-camera-prototype/src/run-one-camera.ts)


## Interface review

Keep the GNOME-inspired visual language. Improve what people can tell at a glance.

### V01 · The overview gives a healthy first impression during an outage

**Medium** · Visual review

The synthetic desktop screen leads with Halo is responding and a green account badge while Ring events are offline, HomeKit is stopped and published accessories are unknown. Each row describes a separate component, but the headline does not communicate service impact.

**Recommended change and verification**

Lead with the most important unavailable function and its consequence. Separate account, Ring events, HomeKit, active sources and last recording outcome. Give each warning one next action. Include a visible stop-media action that latches and confirms zero owners.

[web-ui/src/pages/Overview.svelte:17-106](../../web-ui/src/pages/Overview.svelte) · [src/halo_server/owner_state.py:69-118](../../src/halo_server/owner_state.py)

### V02 · Mobile device cards prioritize configuration over availability

**Medium** · Visual review

The seven-camera fixture produced a long scrolling page at 390 px. Selection badges wrap. Repeated Unknown values lack useful context. A selected camera can still be unreachable, unpublished or unpaired. Search and filters are local component state and are vulnerable to being lost on navigation.

**Recommended change and verification**

Make name and actual availability the first line. Use a short second line for publication and last update. Add Needs attention, Active now and location filters. Preserve list position, focus and filters when returning from details. Test at phone width, 200% zoom and keyboard-only.

[web-ui/src/pages/Devices.svelte:56-81,347-388](../../web-ui/src/pages/Devices.svelte) · [web-ui/src/App.svelte:446](../../web-ui/src/App.svelte) · [src/halo_server/owner_state.py:69-83](../../src/halo_server/owner_state.py)

### V03 · Recording and privacy are difficult to assess together

**Medium** · Visual review

The mobile detail page stacks extensive explanatory text, separate source and Apple settings, and distant controls. The user has to infer whether the camera is asleep, live, available to record, waiting for a format or blocked by privacy. The navigation also splits the general bridge and per-camera workflows.

**Recommended change and verification**

Keep the existing GTK-style groups and themes. Put a concise current-state summary and last event first. Group privacy, Apple permission, format and last delivery into a single readable sequence. Collapse secondary explanations. Label the standalone camera, Halo device bridge and Apple home hub distinctly.

[web-ui/src/pages/Devices.svelte:465-655](../../web-ui/src/pages/Devices.svelte) · [web-ui/src/pages/Integrations.svelte](../../web-ui/src/pages/Integrations.svelte) · [web-ui/src/lib/recording.ts:1-39](../../web-ui/src/lib/recording.ts)

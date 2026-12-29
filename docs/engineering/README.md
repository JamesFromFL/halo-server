# Halo Server engineering

Start with the [development checkpoint](refresh-checkpoint.md) and [refresh audit](refresh-audit.md) for the media work, verification limits and follow-up issues.

[Camera lighting and manual switch controls](camera-light-controls-2026-11-15.md)
records the native-motion/manual-switch goal, post-command confirmation repair,
read-only lighting observations, and remaining owner-operated hold test.

[Non-camera implementation wave 3](noncamera-wave3-2026-11-14.md) records the
separate read-only HomeKit bridge, explicit publication, sensor freshness, pairing
and resumable reset, owner interface and local qualification. Live deployment and
physical acceptance remain pending.

[Non-camera implementation wave 2](noncamera-wave2-2026-11-14.md) records durable
account-bound bridge identities, import preferences, capacity handling, private
storage isolation and failure/recovery tests. Publication and pairing follow in wave 3.

[Non-camera implementation wave 1](noncamera-wave1-2026-11-14.md) records the opt-in
read-only discovery/catalog, shared-auth ownership, backend command denial, owner
interface and qualification boundaries. Bridge publication follows in wave 3.

[Non-camera Halo Bridge research and implementation plan](noncamera-bridge-plan-2026-11-14.md)
records the pair-once bridge topology, standalone camera preservation, device
capability matrix, Python provider reuse, isolated feasibility results, and eight
implementation slices. It is a researched plan, not deployed device support.

[Cross-project Ring comparison](ring-project-comparison-2026-11-14.md) records the
Scrypted, Homebridge, Home Assistant and ring-mqtt implementation/configuration
review and the resulting acceptance requirements.
[Subscription-free Alarm feasibility](ring-alarm-subscription-feasibility-2026-11-14.md)
separates current US restrictions, regional/legacy eligibility and an independent
local Z-Wave alarm alternative.

## Media-first server reassessment

[Media-first reassessment and repair plan](media-first-reassessment-2026-11-16.md)
reviews the former continuous prebuffer, reproduced admission failures and
regression criteria. See the [current recording policy](../server-guide.md#recording-and-privacy)
for event-only recording and its limits.

## Recording activation recovery

[Recording activation and host update recovery](recording-activation-recovery-2026-11-16.md)
documents the historical inventory race, recording configuration comparison,
live join, host update recovery and performance checks.

## HomeKit stream engineering

The [repair plan](halo-server-live-stream-repair-plan-2026-10-28.md) records the
research baseline and seven-slice implementation proposal approved by the owner
on October 28, 2026. The [real-device audit](halo-server-live-stream-audit-2026-10-28.md)
records the failing camera session; it remains a baseline rather than proof
that an installed release is reliable.

`stream-repair-research-2026-10-28/` contains focused plans and metadata-only
synthetic receipts. Reproductions become maintained regressions in their
implementation slice; machine-specific scratch programs are not runtime tools.
The original research changed no application source. Existing device-test fixes
were already committed through `6677086`. No real camera media, credentials or
paired state are included.

Implementation progress and verification are tracked in `stream-repair-progress.md`.

[Bounded stream diagnostics](bounded-stream-diagnostics.md) describes the opt-in
packet/media recorder and offline audio replay added for the next controlled test.

[Post-capture research and proposed repairs](postcapture-research-2026-11-07.md)
records the November 7 full-session analysis, decoder-preserving native experiment,
audio-retention model, receive-boundary measurement plan, and implementation gates.
It is research evidence, not a deployed fix or Apple playback acceptance.

[Fluid stream repair progress](fluid-stream-repairs-2026-11-07.md) records the
subsequent implementation, local qualification and remaining physical test gates.

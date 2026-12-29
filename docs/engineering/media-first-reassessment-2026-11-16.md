# Media-first reassessment of Halo Server

**Historical engineering review, November 2026.** The incident and reproductions
below concern the former continuous prebuffer design. See the
[current recording policy](../server-guide.md#recording-and-privacy) for the
event-only behavior and limits in the current release.

## Incident evidence

Multiple cameras kept Ring Live View sessions open for hours without an active viewer. A saved snapshot after approximately eight hours of service uptime showed multiple active sources, no accepted camera motion or doorbell events, no incident records and only two event-connection startup transitions in the untruncated activity journal. Ring itself was reported to have delivered motion normally.

A single sample cannot reconstruct the duration of each source. It also cannot distinguish a missing subscription from a dropped, unreadable or unrecognized notification. The available telemetry did not establish whether a controller requested a recording. The investigation used local source, saved metadata, synthetic fixtures and public upstream code.

## What kept the cameras running

The earlier `media/recording_policy.py` opened a warm source for every eligible recording configuration. After 570 seconds it retired the current lease and opened a replacement. The lease limit in `media/leases.py` was 600 seconds. Each lease respected its own deadline, but the replacement chain could continue indefinitely.

Removing the timer alone would have prevented cold recording. Direct HomeKit mode skipped the compatibility event-capture owner in `service.py`, and `homekit/broker.py` depended on the warm policy for recording authorization. Ownership and recording admission had to change together.

The current path treats **Allow HomeKit event recording** as permission. Ring events can reach HomeKit without a video stream. A fresh event and matching HomeKit recording request are both required before Halo opens a source for recording. Live View can independently request a bounded source. Either use of Ring live streaming may appear in Ring's history.

## Notification reception

The reference Ring clients used camera-specific `subscribe` and `motions_subscribe` operations during registration. Halo had an account-level Ring/FCM listener. The pinned Python SDK exposed registration flags but the listener code examined at the time did not automatically perform the same per-camera operations.

These registrations concern notification delivery and are separate from paid Ring plans. The review did not establish the per-camera registration state during the incident. A subscription flag also cannot establish whether a camera is reachable. Halo uses the camera's reported connection state for availability.

Eight offline synthetic cases exercised the Firebase handler, pinned SDK parser and Halo normalizer. They covered legacy and current motion and doorbell payloads, unknown categories, malformed envelopes or JSON, and recovery after a failure. They showed that a receiver can remain connected while processing fails. Only a real event can demonstrate end-to-end delivery.

A separate periodic refresh coroutine in the pinned SDK returned after its first 12-hour refresh. That behavior warranted a simulated multi-day renewal test but did not explain the earlier eight-hour interval.

## Recording admission under the former policy

The following cases used the original implementation in an isolated test environment.

| Scenario | Result |
|---|---|
| Incident still active, policy ready, original start 5 seconds ago | Recording request accepted |
| Same conditions, original start 13 or 31 seconds ago | Rejected as `not-ready` before opening a recording worker |
| Continuous A/V, HomeKit requests at event time plus 4 seconds | Event-boundary history ready |
| Same continuous source, request at event time plus 5 seconds | Rejected because only 3 seconds of event-boundary audio remain, despite current history being ready |
| 4.2 seconds of retained A/V, temporary 700 ms arrival pause | Policy rejects as `prebuffer_unavailable`. Unchanged history becomes admissible after the next continuous packet |

The old policy measured opening age from the original start of a combined incident and required complete pre-event history. The moving history could lose media needed by an otherwise valid request. The event-driven design needs distinct fresh triggers, one-use authorization, bounded cold startup and a decodable keyframe. It must reject replay without discarding a new event during an existing incident.

## Fragment timing, audio and pre-event limits

The former TypeScript delegate held each fragment until the following fragment arrived so it could determine `isLast`. This cost roughly one fragment of latency. The pinned HAP transport requires a nonempty final fragment with `isLast`. An empty terminal packet or generator completion alone cannot substitute for that marker. Tests must include cancellation, controller closure, final acknowledgment and cleanup.

An idle on-demand camera cannot supply earlier footage retroactively. The bundled HAP API requires at least 4,000 ms in its advertised prebuffer capability. The capability alone cannot establish that those four seconds exist. Halo sends available media without creating artificial pre-event frames. A cold event can lose the beginning of the action. A later Ring cloud clip has different timing, availability and subscription requirements.

The incident coordinator's quiet window, the controller's recording choice and bounded source lifetime can all affect the result. Ring notification `expires_in` describes a signal lifetime. Its value has not been verified as the duration of a cloud recording.

Live View can copy or repacketize compatible Opus. Recording can require AAC conversion. Neither operation requires voice gating or denoising. A compatible H.264 source can be copied when the receiver's actual profile, timing, frame dimensions and bitrate allow it. Each output needs an independent decision. The [recovery report](recording-activation-recovery-2026-11-16.md) covers live join, decoder freshness, parser cost and receive-queue loss.

## Reference projects

Scrypted cautioned against persistent Ring prebuffering and provided an example of opening a stream on a recording request. Homebridge Ring provided useful examples of notification registration, on-demand startup, forwarding, audio conversion and cleanup. Its Ring plugin did not establish HKSV playback. The reference implementations informed the design without establishing the cause of the missing events.

- [Scrypted Ring guidance](https://github.com/koush/scrypted/blob/45e4fc120e7c14a18df43d3ac99c233883cca3fd/plugins/ring/README.md).
- [Scrypted conventional recording delegate](https://github.com/koush/scrypted/blob/45e4fc120e7c14a18df43d3ac99c233883cca3fd/plugins/homekit/src/types/camera/camera-recording.ts).
- [Scrypted prebuffer lifecycle](https://github.com/koush/scrypted/blob/45e4fc120e7c14a18df43d3ac99c233883cca3fd/plugins/prebuffer-mixin/src/main.ts).
- [Ring client camera registration](https://github.com/dgreif/ring/blob/152ea689e3bdc14632dd0e98dd14358cb376f8cc/packages/ring-client-api/ring-camera.ts).
- [Homebridge Ring camera source](https://github.com/dgreif/ring/blob/152ea689e3bdc14632dd0e98dd14358cb376f8cc/packages/homebridge-ring/camera-source.ts).
- [HAP recording delegate contract](https://developers.homebridge.io/hap-nodejs/interfaces/CameraRecordingDelegate.html).

## Regression and acceptance criteria

1. **Event reception.** Test the SDK/FCM parser with synthetic fixtures, bounded registration and renewal, account changes and malformed pushes. Track intake, parsing, policy admission and HomeKit publication separately. Keep payloads and credentials out of diagnostics.
2. **Source ownership.** Seven recording-enabled synthetic cameras must open zero idle sources over ten simulated hours, including startup, settings changes and recovery. Exercise expiry, revocation, logout, cancellation, source budgets and failed cleanup. A restart must never recreate expired demand.
3. **Cold recording.** Check zero-history startup, fresh and stale triggers, actual timestamp discontinuities, audio disabled, controller disconnect, valid terminal fragments, encrypted transport and acknowledgment. Decode the generated media independently. Never substitute fabricated history for missing footage.
4. **Quality and capacity.** Measure source acquisition, first frame, first fragment, video copy or adaptation, audio continuity, worker deadlines and simultaneous load. Verify that a failing camera does not initiate work on another camera.
5. **Operations.** Preserve the distinction between saved recording permission and media activity. Migrate old recording preferences only under a compatible reader floor. A rollback must never reinterpret event permission as continuous capture. Verify service health, transport health and event delivery independently.
6. **Apple Home acceptance.** Correlate a real Ring event with the HomeKit notification, recording request, first playable media, selected audio, stream closure and a visible, playable clip in the Apple Home timeline. Measure any missing opening footage. An HDS acknowledgment alone cannot establish that Apple saved the clip.

# Recording activation and host update recovery

**Historical engineering report, November 2026.** These observations describe
the earlier continuous prebuffer implementation and the repairs that preceded
its retirement. The current [event recording policy](../server-guide.md#recording-and-privacy)
requires a fresh Ring event and a matching HomeKit request before opening a
recording source. A Live View request can open a source independently.

## Two causes of an unavailable camera inventory

Changing recording or audio for one camera could withdraw every camera. A
subsequent host update exposed a separate startup failure.

1. A normal camera inventory refresh could overlap a HomeKit operating-mode, recording, or audio write. `CameraAccessory` treated every asynchronous policy synchronization error as fatal cleanup failure. `AccessoryManager` could also create a delegate from a stale inventory snapshot after awaiting another camera's policy or retirement. These source transitions could terminate the shared HomeKit adapter and withdraw unrelated accessories.
2. An OS update changed Python, glibc and zlib. The previous immutable release refused to start with `host_file_mismatch`. Rebuilding for the updated host restored the daemon and web console. Selecting a release and starting its services are separate operations.

The adapter session, accessory manager and seven HAP camera graphs reproduced the first failure with a simulated parent. The earlier logs could not establish the exact exception in the original incident. Fixed-field diagnostics now record failure stage and class without exception messages, credentials, URLs or pairing data.

## Inventory and policy repair

- Join in-flight inventory refreshes before acquiring current camera authority. Bound refresh waits to five seconds.
- Retry only an explicitly rejected stale policy scope, at most three times, obtaining fresh authority each time. Do not replay uncertain physical device commands.
- Reconcile ordinary source and permission changes on the affected camera while preserving other accessories.
- Recheck current inventory after asynchronous graph retirement and between camera enrollments. Never recreate a removed or replaced source from a stale snapshot.
- Preserve per-camera durable revisions for recording and audio settings. A HomeKit acknowledgment follows the durable parent write.
- Retain fatal handling for genuine media cleanup failures, transport/protocol violations and uncertain resource ownership.

## Control reader overload

The Python control reader admitted 16 handler tasks for a burst of 17 passive status frames. The seventeenth failed before any handler had run. Buffered `StreamReader` reads need not yield, so a short burst could exhaust capacity shared with resource requests and terminate the adapter.

The fix uses a single consumer and retains at most the latest pending status, error and accessory-status observation of each kind. Resource requests retain their 16-task ceiling and ownership barriers. The reader yields after admission. Replies and heartbeats stay independent of slow callbacks. Duplicate IDs and retired boots still fail validation.

Independent stress checks used 900 mixed notices with a held consumer, confirming bounded storage, delivery of each kind's latest state, duplicate rejection across history eviction, genuine resource-capacity rejection, and joined cleanup. Additional composed HAP tests cover simultaneous seven-camera recording/audio writes and stored-controller restoration.

## Recording configuration equality

A recording audio change could be saved and acknowledged successfully, then fail during accessory reconciliation. Python serialized nested configuration fields in alphabetical order. The adapter built the same values in a different insertion order. Comparing JSON strings treated those identical values at the same revision as a conflict. Earlier TypeScript fixtures echoed field order and missed this case.

The adapter now compares active and audio booleans exactly and checks nested recording configuration with Node's `isDeepStrictEqual`. Regressions exercise Python field order at controller restoration and after audio acknowledgment. Actual bitrate changes at the same revision still fail validation.

## Joining an active stream

A new `NativeLiveHandle` originally read the oldest decodable boundary in the shared encoded buffer. On a source already serving a recording this could replay nearly twelve seconds of history into the live converter. The converter spent its recovery deadline on stale footage.

Live handles now ask the shared buffer for its newest sufficiently fresh decodable boundary. Recording and snapshot readers retain the original history interface. Continuing live reads accept fresh dependent frames without demanding a keyframe every batch. When input ages during processing or an adapter-lock wait, the sender skips it before conversion, resets only its live cursor, and requests a fresh source IDR even in adaptation mode. Skipped dependent frames cannot seed the decoder. Output provenance, epoch, policy, packet deadlines and the 500 ms freshness ceiling remain enforced. A bounded counter records stale input batches.

Controller, codec and SRTP loopback tests covered video copy and adaptation. Both paths previously processed fifteen frames where only three fresh frames were needed. The repair reduced both cases to three. Tests also covered revocation, source epochs and recovery after slow conversion.

The historical recording reader also needed to choose the newest retained IDR with sufficient measured receipt and RTP span. Walking the bounded lanes backwards once allowed it to retain a partial window when no complete candidate existed. Ninety-five related tests passed, including coverage for audio lag, drift, missing tracks, stale lanes and genuine discontinuities.

## Performance under concurrent load

Four of five observed sessions still ended with `video_send / media_saturated` after the join repair. First-frame delay reached 9.8 seconds. Fresh input age averaged 237–335 ms, but reads requesting 250 ms took 559–791 ms on average. Initial conversions took 600–988 ms, exceeding the 500 ms freshness ceiling. The controller also requested 640×360 at 132 kbps, independently limiting detail.

Synthetic profiling attributed about 88 percent of inventory processing time to repeated `importlib.metadata.version("ring-doorbell")` reads. Halo now caches only the immutable dependency version. Each use still checks capability, stream contract, authority, privacy and permissions. An unsupported version still fails closed.

H.264 RBSP unescaping also scanned every byte in Python. The optimized path uses C-backed byte search, complete payload validation and nonrecursive replacement. Equivalence tests covered 335,923 exhaustive short inputs, all 256 escape continuations, larger seeded inputs, overlapping escapes and malformed bytes at the end of an 8 MiB payload.

| Offline benchmark | Before | After |
| --- | ---: | ---: |
| Seven-camera inventory | 5.236 ms | 0.473 ms |
| Maintenance refresh with seven recording sources and one viewer | 112 ms | 9 ms |
| CPU time for the same fixture | 1.85 s | 0.71 s |

These synthetic measurements retained all generated frames. Results depended on the workload and do not predict live playback.

A separate receive-queue check recorded 2,159 drops across continuously observed Halo sockets. IPv6 receive-buffer errors rose by 2,336 while IPv4 counters stayed at zero. Coverage was incomplete during the first interval, and these counters cannot attribute every lost datagram to a camera. Two short samples after the performance changes showed zero additional drops. Media conditions were uncontrolled, so a causal attribution remains uncertain.

## Burst delivery and recording history

Two streams each showed 32 receipt gaps over 500 ms despite continuous media timestamps. All 1,101 audio steps in one stream remained 60 ms apart. The other retained 3,256 exact 20 ms audio steps and 976 video steps of at most 67 ms. The measurements did not locate the source of the bursts.

`RecordingHistory.append` previously cleared both histories on a positive receipt gap over 500 ms. Starting with 5.2 seconds of valid history, a 600 ms delivery pause correctly made the source temporarily unready. The first fresh, chronologically continuous packets then incorrectly erased the history.

The repair removed only that positive-gap reset. Backwards receipt time, Opus duration, video timestamp continuity, source and configuration epochs, privacy floors, decodable boundaries, memory caps and snapshot freshness remain enforced. A stalled source stays unready until fresh packets arrive on the required tracks.

Four of eight new cases failed against the previous implementation. The repair passed all eight and 103 related capture, policy, manager and broker tests.

## Verification limits

The final historical build passed 941 installed tests and 357 adapter tests. A viewer confirmed continuous picture and sound through a close and reopen. A 307-second session delivered 7,016 video access units and 5,058 audio packets, with eight cumulative lost video packets reported by the receiver. A subsequent 142-second session reported zero lost video packets. Both ended on a stop request with no stale media reported.

This established Live View playback in that test. A playable event in the Apple Home timeline still requires separate verification. The [recording incident review](media-first-reassessment-2026-11-16.md) explains why the old continuous prebuffer was removed.

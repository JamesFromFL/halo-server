# Cold recording qualification

Offline evidence only. This test uses a generated camera event, generated RTP,
the guarded worker, FFmpeg, HAP and an isolated HomeKit Data Stream peer. It
does not access Ring, a Home hub, iCloud or Apple Home.

Run the following with the isolated Node 24 runtime and local FFmpeg with
libopus and libx264. Generated media stays in a temporary directory. The test
removes that directory and stores timing and codec metadata in
`evidence/guarded-pipeline-delayed-1080p15-aac24k.json`.

```sh
bash scripts/offline.sh node --test --test-isolation=none --test-concurrency=1 test/recording-fixture.test.ts test/guarded-pipeline.test.ts
```

## What the trace means

The delayed case injects 6.1 seconds of setup time. Its source generates native
1080p15 H.264 with a keyframe every four seconds and mono-coded Opus under a
stereo contract. The controller selects four-second fragments, H.264 and
mono AAC-LC at 24 kHz. Each complete fragment can leave as soon as FFmpeg
commits it. The last real fragment is reserved only during normal drain.

One representative offline run measured the following from the synthetic
trigger, with one source open and a 30-second hard cap.

| Observation | Elapsed |
| --- | ---: |
| Source audio packet | 6.536 s |
| First complete source picture | 6.541 s |
| First independently decodable fragment received by the peer | 10.772 s |
| Fifth fragment marked final | 26.316 s |
| Peer acknowledgment observed by HAP | 26.321 s |
| Source released | 26.345 s |

Independent decode found 295 pictures. The first picture had a timestamp
of 63.7 ms and the first sample exceeding the quiet reference threshold
of 40 PCM units arrived at 1.5 ms on the output timeline. Transcoding skipped
one initial source image (66.7 ms) with uncertain timestamp. Across five
flash and sound pairs, the maximum change in marker offset was 2.1 ms.
The quiet 173 Hz tone changed by less than 0.013 dB. The source-aligned
256 × 128 native crop measured 47.1 dB PSNR. These values characterize this
fixture. They do not measure real-world camera fidelity or the Home app.

An earlier accelerated generator run lost an entire leading set of pictures
despite retaining all five sound markers. The original zero initial burst
option generated four seconds of RTP in roughly 3.6 seconds and saturated
the 256-packet startup limit. This observation does not isolate the cause of
the loss. The native test now requests a 1 ms initial burst and checks
wall-clock cadence. A separate negative case rejects four seconds of missing
pictures even when every sound survives. Resilience to atypically large
real camera bursts remains unproved. No queue or session limit was raised.

## What cannot be recovered

A sleeping source has no prior footage. The 4,000 ms prebuffer field in
the advertisement is a protocol setting. This test supplied **zero**
pre-event media. There is no picture of the event during the source startup
interval. The source arrival times above include transport and do not
establish a camera's exact exposure timestamp. The peer's first fragment
arrival includes additional encoding time and is a different measurement.

The peer's bounded message wait is an offline test parameter. It gives no
evidence of an Apple timeout or willingness to accept post-trigger media.
A separately authorized single-camera trial must first show the actual
recording selection with media disarmed. Record notification, source open,
HDS request, fragment arrival, acknowledgment and return to idle separately.
Require visible and audible playback of the matching item in the Home timeline.
If Apple consistently rejects this cold path, classify that combination as
unsupported and keep continuous streaming disabled.

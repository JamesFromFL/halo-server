import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, writeFile, rm, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import type { CameraData } from 'ring-client-api';
import { Characteristic } from '@homebridge/hap-nodejs';
import { SafetyGate, systemClock } from '../src/safety.ts';
import { SessionDirector } from '../src/sessions.ts';
import { GuardedRingSourceFactory, GuardedRingHandle } from '../src/guarded-ring.ts';
import { RunMetrics } from '../src/metrics.ts';
import { HomeKitCamera } from '../src/homekit.ts';
import { qualificationRecordingCapabilities } from '../src/recording-capabilities.ts';
import { FragmentedMp4Parser } from '../src/media/fmp4.ts';
import { EventCoordinator } from '../src/events.ts';
import { HdsTestPeer } from '../src/hds-test-peer.ts';
import { attachRingEvents } from '../src/ring-events.ts';
import { compareColdRecording } from './recording-markers.ts';
import { syntheticRtpSource } from './media-fixture.ts';
import { sdkFixture, notification, WALL } from './fixtures.ts';
import { selection } from './controller-selection.ts';

for (const variant of ['720p30-aac48k', '1080p15-aac24k', 'delayed-1080p15-aac24k', 'delayed-1080p30-aac16k'] as const) {
const hubSelection = variant === 'delayed-1080p30-aac16k';
const delayed = variant === 'delayed-1080p15-aac24k' || hubSelection, fullHD = variant !== '720p30-aac48k';
// Replay the paired hub's ceiling against the same native 15 fps delayed source.
const fpsCeiling = hubSelection ? 30 : 15, sampleRate = hubSelection ? 16000 : 24000;
test(`Ring SDK event fixture → guarded RTP worker → negotiated FFmpeg fragments → encrypted HDS independently decodes and closes: ${variant}`, { timeout: delayed ? 45_000 : 25_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-guarded-pipeline-'));
  const metrics = new RunMetrics(); const sdk = sdkFixture();
  const sourceBudgetMs = delayed ? 30_000 : 15_000;
  const gate = new SafetyGate({ permit: { runId: 'guarded_pipeline', cameraId: '101', expiresAtMs: performance.now() + sourceBudgetMs + 5000,
    hardMaxSessionMs: sourceBudgetMs, maxOpens: 1, totalCaptureMs: sourceBudgetMs } });
  const provider = new GuardedRingSourceFactory({ gate, metrics, kind: 'synthetic', account: {
    selectedData: { id: 101, kind: 'stickup_cam', settings: {}, description: 'Synthetic only' } as unknown as CameraData,
    ...(delayed ? { async refreshSelectedData() { await delay(6100); return {id: 101, kind: 'stickup_cam', settings: {}} as unknown as CameraData; } } : {}),
    isDoorbot: false, requestSignallingTicket: async () => { throw new Error('no-physical-signalling'); },
  } });
  let firstAudioAt: number | undefined, firstImageAt: number | undefined;
  let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined;
  let handle: GuardedRingHandle | undefined; let opens = 0; let feedFailure = false;
  let draining = false; const feedQueue: { kind: string; data: Buffer }[] = [];
  const tasks = new Set<Promise<unknown>>();
  const acquire = provider.acquire.bind(provider);
  provider.acquire = async request => {
    opens++; handle = await acquire(request);
    const feed = (kind: string, bytes: Buffer) => {
      if (handle!.process.rpc.closed) return;
      if (feedQueue.length >= 256) { feedFailure = true; return; }
      const data = Buffer.from(bytes); if (kind === 'audio') data[1] = (data[1] & 128) | 97;
      feedQueue.push({ kind, data });
      if (draining) return;
      draining = true;
      const task = (async () => {
        while (feedQueue.length && !handle!.process.rpc.closed) await handle!.process.rpc.call('feed', feedQueue.shift());
      })(); tasks.add(task);
      void task.catch(() => { if (!handle?.process.rpc.closed) feedFailure = true; }).finally(() => { draining = false; tasks.delete(task); });
    };
    producer = await syntheticRtpSource({
      pushVideo(bytes) { if (bytes[1] & 128) firstImageAt ??= performance.now(); feed('video', bytes); },
      pushAudio(bytes) { firstAudioAt ??= performance.now(); feed('audio', bytes); },
      pushVideoRtcp: bytes => feed('videoRtcp', bytes), pushAudioRtcp: bytes => feed('audioRtcp', bytes) }, 'opus', false, false, false, 'baseline', delayed);
    return handle;
  };
  const audit: unknown[] = [];
  const director = new SessionDirector({ gate, provider, maxAttempts: 1, audit: row => audit.push(row) });
  let events!: EventCoordinator;
  const camera = new HomeKitCamera({
    ...(fullHD ? { capabilities: {
      streaming: { supportedCryptoSuites: [0], video: { codec: { profiles: [0], levels: [2] }, resolutions: [[1920, 1080, fpsCeiling] as [number, number, number]] } },
      recording: qualificationRecordingCapabilities(),
    } } : {}),
    source: request => events.record(request, (source, bounded) => {
    assert.ok(source instanceof GuardedRingHandle); return source.record(bounded);
  }) });
  events = new EventCoordinator({ cameraId: '101', director, clock: systemClock, destination: camera, metrics,
    recordingAllowed: () => camera.recordingEnabled, mediaAllowed: () => true, requireRecentEvent: true,
    prepareRecording: async source => {
      assert.ok(source instanceof GuardedRingHandle); const selection = camera.recordingSelection!;
      await source.prepareRecording(selection); return () => source.cancelPreparedRecording(selection);
    } });
  const subscription = attachRingEvents(sdk.camera, { cameraId: '101', now: () => performance.now(), wallNow: () => WALL,
    accepted: event => events.accept(event), rejected() {} });
  let peer: HdsTestPeer | undefined;
  try {
    if (fullHD) {
      const requested = selection({
        profile: 0, level: 2, fps: fpsCeiling, videoBitrate: 2000, keyframeInterval: delayed ? 4000 : 1000,
        audioSampleRateId: hubSelection ? 1 : 2, audioBitrate: hubSelection ? 16 : 64,
      });
      const service = camera.controller.recordingManagement!.recordingManagementService;
      await service.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration).handleSetRequest(requested);
      await service.getCharacteristic(Characteristic.RecordingAudioActive).handleSetRequest(true);
      await service.getCharacteristic(Characteristic.Active).handleSetRequest(true);
      assert.deepEqual(camera.recordingSelection?.configuration, {
        prebufferLength: 4000, eventTriggerTypes: [1], mediaContainerConfiguration: {type: 0, fragmentLength: 4000},
        videoCodec: {type: 0, parameters: {profile: 0, level: 2, bitRate: 2000, iFrameInterval: delayed ? 4000 : 1000},
          resolution: [1920, 1080, fpsCeiling]},
        audioCodec: {audioChannels: 1, type: 0, samplerate: hubSelection ? 1 : 2, bitrateMode: 0, bitrate: hubSelection ? 16 : 64},
      });
    } else await camera.configureRecording({ active: true, audioActive: true });
    assert.equal(opens, 0);
    const trace: {atMs: number; type: string; isLast?: boolean}[] = [];
    const startedAt = performance.now();
    camera.on('trace', row => trace.push({atMs: performance.now() - startedAt, ...row}));
    sdk.push(notification({ id: 'guarded-pipeline-motion' }));
    peer = await HdsTestPeer.connect(camera); assert.equal((await peer.openRecording(31)).header.status, 0);
    const receiving = peer.receiveRecording(31, delayed ? 16_000 : 3000); void receiving.catch(() => {});
    const until = performance.now() + (delayed ? 12_000 : 5000);
    while (!handle && performance.now() < until) await delay(5);
    assert.ok(handle, JSON.stringify({ opens, audit, metrics: metrics.report() })); await delay(delayed ? 9000 : 4000);
    const beforeFinish = await handle.process.rpc.call<{recording: {firstFragmentMs: number; firstFragmentQueuedMs: number}}>('status');
    const {firstFragmentMs, firstFragmentQueuedMs} = beforeFinish.recording;
    assert.ok(firstFragmentQueuedMs - firstFragmentMs < 100, 'completed media must not wait for another keyframe');
    if (!delayed) await handle.process.rpc.call('fixtureFinishRecording', undefined, 4000);
    const recording = await receiving; peer.acknowledge(31);
    assert.ok(producer && firstAudioAt && firstImageAt);
    const sourcePackets = producer.packets;
    await producer.close(); producer = undefined;
    const closedBy = performance.now() + 2000;
    while ((!trace.some(row => row.type === 'ack') || !provider.proveIdle()) && performance.now() < closedBy) await delay(5);
    assert.ok(trace.some(row => row.type === 'ack' && row.atMs < sourceBudgetMs), JSON.stringify(trace));
    assert.equal(provider.proveIdle(), true, 'natural completion must release before test shutdown');
    if (delayed) {
      assert.equal(camera.recordingSelection?.configuration.videoCodec.parameters.iFrameInterval, 4000);
      assert.ok(metrics.samples.get('source_acquisition')![0] >= 6100);
      assert.ok(trace.some(row => row.type === 'fragment' && row.isLast && row.atMs >= 25_000));
    }
    const peerReceiptsMs = recording.chunks.map(chunk => chunk.receivedAtMs - startedAt);
    const handoff = metrics.samples.get('event_to_first_fragment_handoff');
    assert.ok(handoff?.length === 1 && handoff[0] <= peerReceiptsMs[1]);
    assert.ok(peerReceiptsMs[1] - peerReceiptsMs[0] < 1000, 'first picture reaches the peer within one second of initialization');
    assert.ok(peerReceiptsMs.at(-1)! <= trace.find(row => row.type === 'ack')!.atMs);
    assert.equal(recording.endOfStreamCount, 1); assert.ok(recording.chunks.length >= 3); assert.equal(feedFailure, false);
    const path = join(directory, 'received.mp4'); await writeFile(path, recording.bytes);
    await promisify(execFile)('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', path, '-f', 'null', '-'], { timeout: 5000 });
    const { stdout } = await promisify(execFile)('/usr/bin/ffprobe', ['-v', 'error', '-count_frames', '-show_streams', '-of', 'json', path]);
    const streams = JSON.parse(stdout).streams;
    assert.equal(streams.length, 2);
    assert.equal(streams[0].width, fullHD ? 1920 : 1280);
    assert.equal(streams[0].height, fullHD ? 1080 : 720);
    assert.equal(streams[1].codec_name, 'aac'); assert.ok(Number(streams[0].nb_read_frames) >= 30);
    if (fullHD) {
      assert.equal(streams[0].codec_name, 'h264'); assert.equal(streams[1].profile, 'LC');
      assert.equal(Number(streams[1].sample_rate), sampleRate); assert.equal(streams[1].channels, 1);
      const selected = camera.recordingSelection!.configuration;
      const parser = new FragmentedMp4Parser({ audioActive: true, expected: {
        video: { width: 1920, height: 1080, profile: 0, level: 2, fps: 15, fragmentLengthMs: 4000 },
        audio: { sampleRate, channels: 1 },
      } });
      const parsed = parser.feed(recording.bytes); parser.end();
      assert.equal(parsed[0].kind, 'init');
      const ends = new Map<number, number>(); let pictures = 0;
      for (const fragment of parsed) {
        if (fragment.kind === 'init') continue;
        for (const track of fragment.tracks) {
          assert.ok(track.keyframe, 'every delivered fragment starts on independently decodable media');
          assert.ok(track.duration > 0 && track.samples > 0);
          if (ends.has(track.id)) assert.equal(track.decodeTime, ends.get(track.id), 'track timestamps remain continuous');
          ends.set(track.id, track.decodeTime + track.duration);
          if (track.kind === 'video') {
            pictures += track.samples;
            assert.ok(track.samples / (track.duration / track.timescale) <= 15.01, 'the native 15 fps source must not be upsampled');
          }
        }
      }
      assert.equal(pictures, Number(streams[0].nb_read_frames));
      assert.equal(selected.videoCodec.parameters.level, 2);
      assert.equal(recording.chunks.at(-1)?.isLast, true);
    }
    const comparison = delayed ? await compareColdRecording(directory, path, sourcePackets) : undefined;
    const cold = comparison && {
      advertisedPrebufferMs: camera.recordingSelection!.configuration.prebufferLength,
      actualPreEventMs: 0,
      triggerToSourceImageMs: firstImageAt - startedAt, triggerToSourceAudioPacketMs: firstAudioAt - startedAt,
      sourceVideoSkippedMs: comparison.startsAt * 1000 / 15,
      triggerToDecodableFragmentAtPeerMs: peerReceiptsMs[1],
      firstDecodedPicturePtsMs: comparison.firstPictureMs,
      firstAudibleSamplePtsMs: comparison.firstSoundMs,
      appleTimelineOrPlaybackVerified: false,
    };
    await events.close(); assert.equal(handle.proveClosed(), true); assert.equal(provider.proveIdle(), true); assert.equal(opens, 1);
    assert.equal(director.status().consumers, 0); assert.equal(sdk.mediaCalls, 0);
    await mkdir(new URL('../evidence/', import.meta.url), { recursive: true });
    await writeFile(new URL(`../evidence/${fullHD ? `guarded-pipeline-${variant}` : 'guarded-pipeline'}.json`, import.meta.url), JSON.stringify({
      scope: 'Synthetic Ring SDK event fixture and generated RTP; actual capture guard, FFmpeg conversion, encrypted HDS and independent decode; no Ring or Apple device access',
      physicalCameraOpens: 0, opens, hdsChunks: recording.chunks.length, finalPackets: recording.endOfStreamCount, streams,
      recordingConfiguration: camera.recordingSelection!.configuration, beforeFinish, trace, peerReceiptsMs, comparison, cold,
      closed: handle.proveClosed(), idle: provider.proveIdle(), gate: gate.status(), audit, metrics: metrics.report(),
    }, null, 2));
  } finally {
    subscription.unsubscribe(); sdk.close(); await producer?.close(); await Promise.allSettled(tasks);
    await peer?.close(); await events.close(); await camera.close(); await rm(directory, { recursive: true, force: true });
  }
});
}

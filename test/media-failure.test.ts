import test from 'node:test';
import assert from 'node:assert/strict';
import type { CameraData } from 'ring-client-api';
import type { CameraRecordingConfiguration } from '@homebridge/hap-nodejs';
import { mediaFailureReason, isMediaFailureReason, isMediaCancellationReason } from '../src/media-failure.ts';
import { SafetyGate } from '../src/safety.ts';
import { SessionDirector } from '../src/sessions.ts';
import { GuardedRingSourceFactory, GuardedRingHandle } from '../src/guarded-ring.ts';
import { RunMetrics } from '../src/metrics.ts';

test('media diagnostics admit fixed reasons and never forward arbitrary SDK/decoder exception text', () => {
  assert.equal(mediaFailureReason(new Error('source-sender-clock-not-ready')), 'source-sender-clock-not-ready');
  for (const error of [new Error('private-token-or-srtp-key'), 'source-sender-clock-not-ready', {message: 'private-token'}])
    assert.equal(mediaFailureReason(error), 'other-media-failure');
  assert.equal(isMediaFailureReason('private-token-or-srtp-key'), false);
  assert.equal(isMediaFailureReason(undefined), false);
  for (const reason of ['relay-generation-keyframe-clock-timeout', 'relay-generation-closed', 'relay-bind-failed',
    'relay-output-exceeds-mtu', 'media-input-port-unavailable', 'live-worker-ended', 'selected-h264-level-exceeded'])
    assert.equal(mediaFailureReason(new Error(reason)), reason, 'known internal failures retain a fixed cause');
  assert.equal(isMediaCancellationReason(new Error('relay-generation-closed')), true);
  for (const reason of ['source-sender-clock-not-ready', 'relay-generation-keyframe-clock-timeout', 'relay-output-exceeds-mtu', 'private-error'])
    assert.equal(isMediaCancellationReason(new Error(reason)), false, 'late owner intent cannot disguise a known genuine failure');
});

test('a supervised audio-recording startup clock failure reaches the parent report before source retirement', {timeout: 8000}, async () => {
  const metrics = new RunMetrics();
  const gate = new SafetyGate({permit: {runId: 'clock_failure_fixture', cameraId: '123', expiresAtMs: performance.now() + 7000,
    hardMaxSessionMs: 6000, maxOpens: 1, totalCaptureMs: 6000}});
  const provider = new GuardedRingSourceFactory({gate, metrics, kind: 'synthetic', account: {
    selectedData: {id: 123, kind: 'stickup_cam', settings: {}} as unknown as CameraData, isDoorbot: false,
    async requestSignallingTicket() {throw new Error('no-physical-signalling');},
  }});
  const director = new SessionDirector({gate, provider, maxAttempts: 1});
  const owner = director.request({id: 'clock-failure-owner', cameraId: '123', purpose: 'viewer', expiresAtMs: performance.now() + 6000, policyAllowed: true});
  try {
    const source = await owner.ready; assert.ok(source instanceof GuardedRingHandle);
    const video = Buffer.from([0x80, 96, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0x65]);
    const audio = Buffer.from(video); audio[1] = 97; audio.writeUInt32BE(3, 8);
    await source.process.rpc.call('feed', {kind: 'video', data: video});
    await source.process.rpc.call('feed', {kind: 'audio', data: audio});
    const configuration: CameraRecordingConfiguration = {prebufferLength: 4000, eventTriggerTypes: [1],
      mediaContainerConfiguration: {type: 0, fragmentLength: 1000},
      videoCodec: {type: 0, parameters: {profile: 0, level: 0, bitRate: 500, iFrameInterval: 1000}, resolution: [320, 180, 15]},
      audioCodec: {type: 0, audioChannels: 1, bitrateMode: 0, samplerate: 5, bitrate: 64}};
    await assert.rejects(source.prepareRecording({configuration, audioActive: true}), /worker-operation-failed/);
    const row = metrics.rows.find(row => row.stage === 'source.recording_failure');
    assert.equal(row?.fields.reason, 'source-sender-clock-not-ready');
    const status = await source.process.rpc.call<{lastMediaFailure: {reason: string}; recording?: unknown}>('status');
    assert.equal(status.lastMediaFailure.reason, 'source-sender-clock-not-ready');
    assert.equal(status.recording, undefined, 'no decoder was started without source clocks');
    await owner.release(); assert.equal(source.proveClosed(), true); assert.equal(provider.proveIdle(), true);
  } finally {await director.shutdown();}
});

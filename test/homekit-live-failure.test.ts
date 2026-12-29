import test from 'node:test';
import assert from 'node:assert/strict';
import {randomBytes} from 'node:crypto';
import type {PrepareStreamRequest, StartStreamRequest} from '@homebridge/hap-nodejs';
import {HomeKitLiveDelegate} from '../src/homekit-live.ts';
import {SessionDirector} from '../src/sessions.ts';
import {SafetyGate} from '../src/safety.ts';
import {ManualClock, flush} from './fixtures.ts';

function fixture() {
  const clock = new ManualClock();
  let opens = 0, sourceCloses = 0, senderCloses = 0;
  const gate = new SafetyGate({clock, permit: {runId: 'generated-live-failure', cameraId: 'only-generated-camera',
    expiresAtMs: 10000, hardMaxSessionMs: 5000, maxOpens: 3, totalCaptureMs: 10000}});
  const director = new SessionDirector({clock, gate, maxAttempts: 1, provider: {kind: 'synthetic', async acquire() {
    opens++; let closed = false; return {async close() {if (!closed) sourceCloses++; closed = true;}, proveClosed: () => closed};
  }, proveIdle: () => true}});
  const failures: ((reason: string) => void)[] = [];
  const live = new HomeKitLiveDelegate({clock, director, cameraId: 'only-generated-camera',
    grant: {mode: 'offline', cameraId: 'only-generated-camera', expiresAtMs: 10000, maximumSessionMs: 4000,
      localAddresses: ['127.0.0.1'], controllerAddresses: ['127.0.0.1']},
    capabilities: {supportedCryptoSuites: [0], video: {codec: {profiles: [0], levels: [0]}, resolutions: [[320, 180, 15]]},
      audio: {codecs: [{type: 'OPUS', samplerate: [16, 24]}]}},
    factory: {async reserve() {return {video: 42000, audio: 42002, async close() {}};}, async start() {
      let fail!: (reason: string) => void, closed = false;
      const failure = new Promise<string>(resolve => {fail = resolve;}); failures.push(fail);
      return {failure, async reconfigure() {}, async close() {if (!closed) senderCloses++; closed = true;}, proveClosed: () => closed};
    }},
  });
  const prepare = (): PrepareStreamRequest => ({sessionID: 'reusable-controller-session', addressVersion: 'ipv4', sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1',
    video: {port: 41000, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)},
    audio: {port: 41002, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)}});
  const start = (): StartStreamRequest => ({sessionID: 'reusable-controller-session', type: 'start' as StartStreamRequest['type'],
    video: {codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99, ssrc: 1, max_bit_rate: 400, rtcp_interval: 0.5, mtu: 1200},
    audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20, pt: 110, ssrc: 2, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}});
  return {clock, live, director, gate, failures, prepare, start, counts: () => ({opens, sourceCloses, senderCloses})};
}

test('steady media failure promptly releases the exact viewer without waiting for its deadline or reopening source', async () => {
  const f = fixture();
  try {
    await f.live.prepare(f.prepare()); await f.live.start(f.start());
    f.failures[0]('media-input-backpressure'); await flush();
    assert.equal(f.clock.now(), 0);
    assert.equal(f.live.status().sessions, 0, 'failed sender must release its HomeKit viewer immediately');
    assert.deepEqual(f.counts(), {opens: 1, sourceCloses: 1, senderCloses: 1});
    assert.equal(f.director.status().consumers, 0); assert.equal(f.gate.status().sourceOwned, false);
  } finally {await f.live.close(); await f.director.shutdown();}
});

test('viewer media failure preserves an independent recording owner on the same source', async () => {
  const f = fixture();
  const recording = f.director.request({id: 'independent-recording', purpose: 'recording', cameraId: 'only-generated-camera', expiresAtMs: 4500, policyAllowed: true});
  try {
    await recording.ready; await f.live.prepare(f.prepare()); await f.live.start(f.start());
    f.failures[0]('relay-send-failed'); await flush();
    assert.equal(f.live.status().sessions, 0); assert.equal(f.director.status().consumers, 1);
    assert.equal(recording.signal.aborted, false); assert.deepEqual(f.counts(), {opens: 1, sourceCloses: 0, senderCloses: 1});
    await recording.release(); assert.equal(f.counts().sourceCloses, 1);
  } finally {await f.live.close(); await recording.release(); await f.director.shutdown();}
});

test('a stale failure from a normally closed sender cannot close a newer viewer with the same controller session ID', async () => {
  const f = fixture();
  try {
    await f.live.prepare(f.prepare()); await f.live.start(f.start()); await f.live.stop(f.start().sessionID);
    await f.live.prepare(f.prepare()); await f.live.start(f.start());
    f.failures[0]('media-input-backpressure'); await flush();
    assert.equal(f.live.status().sessions, 1); assert.equal(f.director.status().consumers, 1);
    assert.deepEqual(f.counts(), {opens: 2, sourceCloses: 1, senderCloses: 1});
    f.failures[1]('live-worker-ended'); await flush();
    assert.equal(f.live.status().sessions, 0); assert.deepEqual(f.counts(), {opens: 2, sourceCloses: 2, senderCloses: 2});
  } finally {await f.live.close(); await f.director.shutdown();}
});

import test from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {randomBytes, randomUUID} from 'node:crypto';
import {mkdir, writeFile} from 'node:fs/promises';
import '@homebridge/hap-nodejs';
import type {CameraStreamingOptions, PrepareStreamRequest, StartStreamRequest, StreamingRequest, StopStreamRequest, PrepareStreamResponse} from '@homebridge/hap-nodejs';
import {RTPStreamManagement} from '@homebridge/hap-nodejs/dist/lib/camera/RTPStreamManagement.js';
import * as tlv from '@homebridge/hap-nodejs/dist/lib/util/tlv.js';
import {HomeKitLiveDelegate} from '../src/homekit-live.ts';
import type {HomeKitLiveFactory, HomeKitLiveLifecycleStage, HomeKitLiveLifecycleReason} from '../src/homekit-live.ts';
import {SafetyGate} from '../src/safety.ts';
import {SessionDirector} from '../src/sessions.ts';
import {ManualClock} from './fixtures.ts';

const caps: CameraStreamingOptions = {supportedCryptoSuites: [0],
  video: {codec: {profiles: [0], levels: [0]}, resolutions: [[1280, 720, 30], [640, 360, 30]]},
  audio: {codecs: [{type: 'OPUS', samplerate: [16, 24]}]}};
function fixture(throwObserver = false) {
  const clock = new ManualClock(), rows: {stage: HomeKitLiveLifecycleStage; reason: HomeKitLiveLifecycleReason}[] = [];
  let allowed = true, opens = 0, reservations = 0, sourceClosed = 0;
  const gate = new SafetyGate({clock, permit: {runId: 'generated-sdk-entry', cameraId: 'generated-only', expiresAtMs: 30000,
    hardMaxSessionMs: 5000, maxOpens: 1, totalCaptureMs: 5000}});
  const director = new SessionDirector({clock, gate, provider: {kind: 'synthetic', async acquire() {
    opens++; let closed = false; return {async close() {if (!closed) sourceClosed++; closed = true;}, proveClosed: () => closed};
  }, proveIdle: () => true}});
  const factory: HomeKitLiveFactory = {async reserve() {
    reservations++; let closed = false; return {video: 42000, audio: 42002, async close() {if (!closed) reservations--; closed = true;}};
  }, async start() {let closed = false; return {async reconfigure() {}, async close() {closed = true;}, proveClosed: () => closed};}};
  const live = new HomeKitLiveDelegate({clock, director, cameraId: 'generated-only', capabilities: caps, factory,
    grant: {mode: 'approved-lan', cameraId: 'generated-only', expiresAtMs: 30000, maximumSessionMs: 5000,
      localAddresses: ['192.168.10.2'], controllerAddresses: ['192.168.10.3']},
    mediaAllowed: () => allowed, observe(stage, reason) {if (throwObserver) throw new Error('observer-private-error'); rows.push({stage, reason});}});
  const id = randomUUID(), key = randomBytes(16), salt = randomBytes(14);
  const prepare: PrepareStreamRequest = {sessionID: id, sourceAddress: '192.168.10.2', targetAddress: '192.168.10.3', addressVersion: 'ipv4',
    video: {port: 41000, srtpCryptoSuite: 0, srtp_key: key, srtp_salt: salt}, audio: {port: 41002, srtpCryptoSuite: 0, srtp_key: key, srtp_salt: salt}};
  const start = (): StartStreamRequest => ({sessionID: id, type: 'start' as StartStreamRequest['type'],
    video: {codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 1280, height: 720, fps: 30,
      pt: 99, ssrc: 12345, max_bit_rate: 1500, rtcp_interval: 0.5, mtu: 1200},
    audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24,
      packet_time: 20, pt: 110, ssrc: 54321, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}});
  const callPrepare = (request = prepare) => new Promise<PrepareStreamResponse>((resolve, reject) => {
    live.prepareStream(request, (error, response) => error ? reject(error) : resolve(response!));
  });
  const callStream = (request: StreamingRequest) => new Promise<void>((resolve, reject) => {
    live.handleStreamRequest(request, error => error ? reject(error) : resolve());
  });
  return {clock, rows, live, factory, prepare, start, callPrepare, callStream, key, salt, id,
    disarm() {allowed = false;}, counts: () => ({opens, reservations, sourceClosed}),
    async close() {await live.close(); await director.shutdown();}};
}

test('SDK delegate lifecycle distinguishes no entry, disarmed prepare, rejected selection and successful live ownership', async () => {
  const f = fixture();
  try {
    assert.equal(f.rows.length, 0); assert.equal(f.counts().opens, 0);
    await assert.rejects(f.callPrepare({...f.prepare, targetAddress: '192.168.10.9'}), /prepare-rejected/);
    assert.deepEqual(f.rows.at(-1), {stage: 'live.prepare.rejected', reason: 'homekit-live-destination-denied'});
    await f.callPrepare();
    const bad = f.start(); bad.audio.packet_time = 30;
    await assert.rejects(f.callStream(bad), /request-rejected/);
    assert.deepEqual(f.rows.at(-1), {stage: 'live.start.rejected', reason: 'homekit-live-selection-unsupported'});
    assert.equal(f.counts().opens, 0);
    await f.callStream(f.start());
    await f.callStream({sessionID: f.id, type: 'reconfigure' as StreamingRequest['type'], video: {
      width: 640, height: 360, fps: 30, max_bit_rate: 512, rtcp_interval: 0.5}} as StreamingRequest);
    await f.callStream({sessionID: f.id, type: 'stop' as StopStreamRequest['type']});
    assert.equal(f.counts().opens, 1); assert.equal(f.counts().sourceClosed, 1); assert.equal(f.live.status().sessions, 0);
    assert.ok(f.rows.some(r => r.stage === 'live.start.accepted'));
    assert.ok(f.rows.some(r => r.stage === 'live.reconfigure.accepted'));
    assert.ok(f.rows.some(r => r.stage === 'live.stop.accepted'));
    f.disarm(); await assert.rejects(f.callPrepare(), /prepare-rejected/);
    assert.deepEqual(f.rows.slice(-2), [{stage: 'live.prepare.received', reason: 'controller-request'},
      {stage: 'live.prepare.rejected', reason: 'homekit-live-denied'}]);
    const logged = JSON.stringify(f.rows);
    for (const secret of [f.id, f.key.toString('hex'), f.salt.toString('hex'), f.prepare.sourceAddress, f.prepare.targetAddress,
      'sessionID', 'srtp_key', 'srtp_salt', '41000', '41002', '42000', '42002']) assert.equal(logged.includes(secret), false);
  } finally {await f.close();}
});

test('expired prepared endpoints and arbitrary media failures have fixed lifecycle reasons', async () => {
  const f = fixture();
  try {
    await f.callPrepare(); await f.clock.advance(10000);
    await assert.rejects(f.callStream(f.start()), /request-rejected/);
    assert.deepEqual(f.rows.at(-1), {stage: 'live.start.rejected', reason: 'homekit-live-not-prepared'});
    assert.equal(f.counts().opens, 0);
    f.factory.reserve = async () => {throw new Error('private-source-address-and-key');};
    await assert.rejects(f.callPrepare(), /prepare-rejected/);
    assert.deepEqual(f.rows.at(-1), {stage: 'live.prepare.rejected', reason: 'operation-failed'});
    assert.equal(JSON.stringify(f.rows).includes('private-source'), false);
  } finally {await f.close();}
});

test('snapshot observation never starts source media and observer exceptions do not alter lifecycle', async () => {
  const f = fixture(true);
  try {
    let snapshotError: Error | undefined;
    f.live.handleSnapshotRequest({width: 320, height: 180}, error => {snapshotError = error as Error;});
    assert.equal(snapshotError?.message, 'snapshot-unavailable'); assert.equal(f.counts().opens, 0);
    await f.callPrepare(); await f.callStream(f.start());
    await f.callStream({sessionID: f.id, type: 'stop' as StopStreamRequest['type']});
    assert.equal(f.counts().opens, 1); assert.equal(f.counts().sourceClosed, 1); assert.equal(f.live.status().sessions, 0);
  } finally {await f.close();}
});

test('stock HAP restored per-stream Active=false rejects endpoints before Halo delegate; an enabled fixture reaches prepare', async () => {
  const checks: object[] = [];
  for (const mode of ['stream-disabled', 'camera-disabled', 'enabled'] as const) {
    const f = fixture(), management = new RTPStreamManagement(0, structuredClone(caps), f.live, undefined, () => mode === 'camera-disabled');
    try {
      management.deserialize({id: 0, active: mode !== 'stream-disabled'});
      const connection = Object.assign(new EventEmitter(), {localAddress: f.prepare.sourceAddress,
        getLocalAddress() {return this.localAddress;}});
      const address = tlv.encode(1, 0, 2, f.prepare.targetAddress, 3, tlv.writeUInt16(41000), 4, tlv.writeUInt16(41002));
      const srtp = tlv.encode(1, 0, 2, f.key, 3, f.salt);
      const request = tlv.encode(1, Buffer.from(f.id.replaceAll('-', ''), 'hex'), 3, address, 4, srtp, 5, srtp).toString('base64');
      const setup = management as unknown as {handleSetupEndpoints(value: string, callback: (error?: unknown) => void, connectionInfo: typeof connection): void};
      const error = await new Promise<unknown>(resolve => setup.handleSetupEndpoints(request, resolve, connection));
      if (mode === 'enabled') {
        assert.equal(error, undefined); assert.deepEqual(f.rows, [{stage: 'live.prepare.received', reason: 'controller-request'},
          {stage: 'live.prepare.accepted', reason: 'completed'}]);
        assert.equal(f.counts().reservations, 1);
      } else {
        assert.equal((error as {hapStatus: number}).hapStatus, -70412);
        assert.deepEqual(f.rows, [], 'SDK privacy rejection happens before Halo delegate entry');
        assert.equal(f.counts().reservations, 0);
      }
      assert.equal(f.counts().opens, 0, 'endpoint preparation never acquires a camera stream');
      checks.push({fixture: mode, streamActive: mode !== 'stream-disabled', homeKitCameraActive: mode !== 'camera-disabled',
        setupStatus: error ? (error as {hapStatus: number}).hapStatus : 0, delegateStages: f.rows.map(row => row.stage),
        reservations: f.counts().reservations, sourceOpens: f.counts().opens});
    } finally {management.forceStop(); await f.close();}
  }
  await mkdir(new URL('../evidence/', import.meta.url), {recursive: true});
  await writeFile(new URL('../evidence/homekit-live-lifecycle.json', import.meta.url), JSON.stringify({synthetic: true,
    scope: 'Stock HAP 2.3 generated endpoint setup only; no camera, account, recording or production access', checks}, null, 2) + '\n');
});

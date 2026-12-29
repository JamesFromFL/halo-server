import test from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {randomBytes, randomUUID} from 'node:crypto';
import {mkdir, writeFile} from 'node:fs/promises';
import {CameraController} from '@homebridge/hap-nodejs';
import type {CameraStreamingOptions, PrepareStreamRequest, StartStreamRequest} from '@homebridge/hap-nodejs';
import * as tlv from '@homebridge/hap-nodejs/dist/lib/util/tlv.js';
import {HomeKitLiveDelegate} from '../src/homekit-live.ts';
import {SessionDirector} from '../src/sessions.ts';
import {SafetyGate} from '../src/safety.ts';
import {liveAvailability} from '../src/live-availability.ts';
import {ManualClock, flush} from './fixtures.ts';

function fixture() {
  const clock = new ManualClock(), caps: CameraStreamingOptions = {supportedCryptoSuites: [0],
    video: {codec: {profiles: [0], levels: [0]}, resolutions: [[320, 180, 15]]}, audio: {codecs: [{type: 'OPUS', samplerate: [16, 24]}]}};
  let opens = 0, sourceCloses = 0, reserves = 0, reservations = 0, senderCloses = 0, prepareAllowed = true;
  const sourceEnded = new AbortController();
  let controllerHook: ((id: string) => void) | undefined;
  const failures: ((reason: string) => void)[] = [], controllerCloses: string[] = [];
  const gate = new SafetyGate({clock, permit: {runId: 'generated-controller-retirement', cameraId: 'generated-only',
    expiresAtMs: 30000, hardMaxSessionMs: 5000, maxOpens: 1, totalCaptureMs: 5000}});
  const director = new SessionDirector({clock, gate, maxAttempts: 1, provider: {kind: 'synthetic', async acquire() {
    opens++; prepareAllowed = false; let closed = false;
    return {ended: sourceEnded.signal, async close() {if (!closed) sourceCloses++; closed = true;}, proveClosed: () => closed};
  }, proveIdle: () => true}});
  let controller: CameraController;
  const options = {clock, director, cameraId: 'generated-only', capabilities: caps,
    grant: {mode: 'offline' as const, cameraId: 'generated-only', expiresAtMs: 30000, maximumSessionMs: 4000,
      localAddresses: ['127.0.0.1'], controllerAddresses: ['127.0.0.1']},
    prepareAllowed: () => prepareAllowed,
    onSessionClosed(id: string) {controllerCloses.push(id); controllerHook?.(id); controller.forceStopStreamingSession(id);},
    factory: {async reserve() {reserves++; reservations++; let closed = false;
      return {video: 42000, audio: 42002, async close() {if (!closed) reservations--; closed = true;}};
    }, async start() {let fail!: (reason: string) => void, closed = false;
      const failure = new Promise<string>(resolve => {fail = resolve;}); failures.push(fail);
      return {failure, async reconfigure() {}, async close() {if (!closed) senderCloses++; closed = true;}, proveClosed: () => closed};
    }}};
  const live = new HomeKitLiveDelegate(options);
  controller = new CameraController({cameraStreamCount: 1, delegate: live, streamingOptions: caps});
  controller.constructServices(); controller.configureServices();
  const id = randomUUID(), key = randomBytes(16), salt = randomBytes(14);
  const prepare = (sessionID = id): PrepareStreamRequest => ({sessionID, addressVersion: 'ipv4', sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1',
    video: {port: 41000, srtpCryptoSuite: 0, srtp_key: key, srtp_salt: salt},
    audio: {port: 41002, srtpCryptoSuite: 0, srtp_key: key, srtp_salt: salt}});
  const start = (): StartStreamRequest => ({sessionID: id, type: 'start' as StartStreamRequest['type'],
    video: {codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99,
      ssrc: 12345, max_bit_rate: 400, rtcp_interval: 0.5, mtu: 1200},
    audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24,
      packet_time: 20, pt: 110, ssrc: 54321, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}});
  const prepareThroughSdk = async () => {
    const connection = Object.assign(new EventEmitter(), {localAddress: '127.0.0.1', getLocalAddress() {return this.localAddress;}});
    const address = tlv.encode(1, 0, 2, '127.0.0.1', 3, tlv.writeUInt16(41000), 4, tlv.writeUInt16(41002));
    const srtp = tlv.encode(1, 0, 2, key, 3, salt);
    const value = tlv.encode(1, Buffer.from(id.replaceAll('-', ''), 'hex'), 3, address, 4, srtp, 5, srtp).toString('base64');
    const management = controller.streamManagements[0] as unknown as {
      handleSetupEndpoints(value: string, callback: (error?: unknown) => void, connectionInfo: typeof connection): void};
    const error = await new Promise<unknown>(resolve => management.handleSetupEndpoints(value, resolve, connection));
    assert.equal(error, undefined);
  };
  return {clock, live, director, gate, controller, failures, controllerCloses, prepare, start, prepareThroughSdk, factory: options.factory,
    setPrepareAllowed(value: boolean) {prepareAllowed = value;}, counts: () => ({opens, sourceCloses, reserves, reservations, senderCloses}),
    onControllerClose(hook: (id: string) => void) {controllerHook = hook;}, endSource() {sourceEnded.abort();},
    async close() {await live.close(); controller.forceStopStreamingSession(id); await director.shutdown();}};
}

test('generated output failure retires the exact stock HomeKit session immediately without changing Active or reopening Ring', async () => {
  const f = fixture();
  try {
    await f.prepareThroughSdk(); await f.live.start(f.start());
    const before = liveAvailability(f.controller);
    assert.deepEqual(before, [{stream: 0, active: true, status: 'in-use'}]);
    f.failures[0]('live-source-clock-drift'); await flush();
    assert.equal(f.live.status().sessions, 0); assert.equal(f.director.status().consumers, 0);
    assert.deepEqual(liveAvailability(f.controller), [{stream: 0, active: true, status: 'available'}]);
    assert.deepEqual(f.controllerCloses, [f.start().sessionID]);
    assert.deepEqual(f.counts(), {opens: 1, sourceCloses: 1, reserves: 1, reservations: 0, senderCloses: 1});
    for (let n = 0; n < 150; n++) await assert.rejects(f.live.prepare(f.prepare(randomUUID())), /prepare-not-admitted/);
    assert.deepEqual(f.counts(), {opens: 1, sourceCloses: 1, reserves: 1, reservations: 0, senderCloses: 1});
    await mkdir(new URL('../evidence/', import.meta.url), {recursive: true});
    await writeFile(new URL('../evidence/homekit-controller-retirement.json', import.meta.url), JSON.stringify({synthetic: true,
      scope: 'Generated stock HAP controller and finite source ownership only; no Ring, Apple hardware, recording or production access',
      before, after: liveAvailability(f.controller), sourceOwnersAfter: f.director.status().consumers,
      liveSessionsAfter: f.live.status().sessions, controllerSessionClosures: f.controllerCloses.length,
      deniedPrepareRequestsAfterConsumedSource: 150, resourcesAfter: f.counts()}, null, 2) + '\n');
  } finally {await f.close();}
});

test('a consumed one-source admission rejects further prepare before allocating UDP resources', async () => {
  const f = fixture();
  try {
    f.setPrepareAllowed(false);
    for (let n = 0; n < 150; n++) await assert.rejects(f.live.prepare(f.prepare(randomUUID())), /prepare-not-admitted/);
    assert.equal(f.counts().reserves, 0); assert.equal(f.counts().opens, 0); assert.equal(f.live.status().sessions, 0);
    assert.deepEqual(liveAvailability(f.controller), [{stream: 0, active: true, status: 'available'}]);
  } finally {await f.close();}
});

test('source-ended and immutable viewer expiry both retire stock HAP without waiting for a controller STOP', async () => {
  for (const mode of ['source-ended', 'deadline'] as const) {
    const f = fixture();
    try {
      await f.prepareThroughSdk(); await f.live.start(f.start());
      if (mode === 'source-ended') {f.endSource(); await flush();} else await f.clock.advance(4000);
      assert.equal(f.live.status().sessions, 0); assert.equal(f.director.status().consumers, 0);
      assert.deepEqual(liveAvailability(f.controller), [{stream: 0, active: true, status: 'available'}]);
      assert.equal(f.counts().sourceCloses, 1); assert.equal(f.counts().opens, 1); assert.equal(f.controllerCloses.length, 1);
    } finally {await f.close();}
  }
});

test('controller retirement may reenter stop synchronously without duplicate cleanup or deadlock', async () => {
  const f = fixture(), reentries: Promise<void>[] = [];
  try {
    await f.prepareThroughSdk(); await f.live.start(f.start());
    f.onControllerClose(id => {reentries.push(f.live.stop(id));});
    await f.live.stop(f.start().sessionID); await Promise.all(reentries);
    assert.equal(reentries.length, 1); assert.equal(f.controllerCloses.length, 1);
    assert.deepEqual(f.counts(), {opens: 1, sourceCloses: 1, reserves: 1, reservations: 0, senderCloses: 1});
    assert.deepEqual(liveAvailability(f.controller), [{stream: 0, active: true, status: 'available'}]);
  } finally {await f.close();}
});

test('a delayed failure from an old normally closed output cannot retire a newly prepared same-ID stock session', async () => {
  const f = fixture();
  try {
    await f.prepareThroughSdk(); await f.live.start(f.start()); await f.live.stop(f.start().sessionID);
    f.setPrepareAllowed(true); await f.prepareThroughSdk();
    assert.deepEqual(liveAvailability(f.controller), [{stream: 0, active: true, status: 'in-use'}]);
    f.failures[0]('live-source-clock-drift'); await flush();
    assert.equal(f.live.status().sessions, 1); assert.equal(f.controllerCloses.length, 1);
    assert.deepEqual(liveAvailability(f.controller), [{stream: 0, active: true, status: 'in-use'}]);
    assert.equal(f.counts().opens, 1, 'no second source is requested by this prepared-session race');
  } finally {await f.close();}
});

test('controller callback failure quarantines new requests while all local resources still retire', async () => {
  const f = fixture();
  try {
    await f.prepareThroughSdk(); await f.live.start(f.start());
    f.onControllerClose(() => {throw new Error('private-controller-error');});
    await assert.rejects(f.live.stop(f.start().sessionID), /homekit-live-controller-stop-unproved/);
    assert.equal(f.live.status().quarantined, true); assert.equal(f.live.status().sessions, 0);
    assert.equal(f.director.status().consumers, 0); assert.equal(f.counts().reservations, 0);
    assert.equal(f.counts().sourceCloses, 1); assert.equal(f.counts().senderCloses, 1);
    f.setPrepareAllowed(true); await assert.rejects(f.live.prepare(f.prepare(randomUUID())), /homekit-live-denied/);
    assert.equal(f.counts().reserves, 1);
  } finally {await f.close();}
});

test('a prepare admission revoked while UDP reserve is pending releases the reservation without opening a source', async () => {
  const f = fixture(); let closed = false;
  try {
    f.factory.reserve = async () => {f.setPrepareAllowed(false); return {video: 42000, audio: 42002, async close() {closed = true;}};};
    await assert.rejects(f.live.prepare(f.prepare()), /homekit-live-prepare-not-admitted/);
    assert.equal(closed, true); assert.equal(f.live.status().sessions, 0); assert.equal(f.counts().opens, 0);
    assert.equal(f.controllerCloses.length, 1);
  } finally {await f.close();}
});

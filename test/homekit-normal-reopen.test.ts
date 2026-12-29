import test from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {randomBytes, randomUUID} from 'node:crypto';
import {mkdir, writeFile} from 'node:fs/promises';
import {CameraController, Characteristic, HAPStatus} from '@homebridge/hap-nodejs';
import type {CameraStreamingOptions} from '@homebridge/hap-nodejs';
import * as tlv from '@homebridge/hap-nodejs/dist/lib/util/tlv.js';
import {HomeKitLiveDelegate} from '../src/homekit-live.ts';
import {SessionDirector} from '../src/sessions.ts';
import {SafetyGate} from '../src/safety.ts';
import {QualificationControl} from '../src/qualification-control.ts';
import {liveAvailability} from '../src/live-availability.ts';
import {ManualClock, flush} from './fixtures.ts';

const float = (value: number) => {const b = Buffer.alloc(4); b.writeFloatLE(value); return b;};
const uint32 = (value: number) => {const b = Buffer.alloc(4); b.writeUInt32LE(value); return b;};
const sessionControl = (id: string, command: number) => tlv.encode(1, tlv.encode(1, Buffer.from(id.replaceAll('-', ''), 'hex'), 2, command));
function selectedStart(id: string): string {
  const video = tlv.encode(1, 0, 2, tlv.encode(1, 0, 2, 0, 3, 0),
    3, tlv.encode(1, tlv.writeUInt16(320), 2, tlv.writeUInt16(180), 3, 15),
    4, tlv.encode(1, 99, 2, uint32(12345), 3, tlv.writeUInt16(400), 4, float(0.5), 5, tlv.writeUInt16(1200)));
  const audio = tlv.encode(1, 3, 2, tlv.encode(1, 1, 2, 0, 3, 2, 4, 20),
    3, tlv.encode(1, 110, 2, uint32(54321), 3, tlv.writeUInt16(24), 4, float(0.5), 6, 13), 4, 0);
  return Buffer.concat([sessionControl(id, 1), tlv.encode(2, video, 3, audio)]).toString('base64');
}

/** Generated lifecycle only: stock HAP parsing/delegation, real safety ownership,
 * fake media/source handles. No account, camera, publication or media decode. */
function fixture() {
  const clock = new ManualClock(), caps: CameraStreamingOptions = {supportedCryptoSuites: [0],
    video: {codec: {profiles: [0], levels: [0]}, resolutions: [[320, 180, 15]]},
    audio: {codecs: [{type: 'OPUS', samplerate: [16, 24]}]}};
  let opens = 0, sourceCloses = 0, senderCloses = 0, reserves = 0, reservations = 0, activeSource = false;
  let delayedClose: Promise<void> | undefined, permitClose: (() => void) | undefined;
  let phaseCleanup = Promise.resolve(), live: HomeKitLiveDelegate | undefined;
  const stages: string[] = [], failureCallbacks: ((reason: string) => void)[] = [];
  const gate = new SafetyGate({clock, beforeOpen: purpose => control.admitSource(purpose), permit: {
    runId: 'generated-normal-close-reopen', cameraId: 'generated-only', expiresAtMs: 30000,
    hardMaxSessionMs: 5000, maxOpens: 2, totalCaptureMs: 8000}});
  const director = new SessionDirector({clock, gate, maxAttempts: 1, provider: {kind: 'synthetic', async acquire() {
    opens++; activeSource = true; let closed = false; const ended = new AbortController();
    return {ended: ended.signal, async close() {
      await delayedClose;
      if (!closed) sourceCloses++;
      closed = true; activeSource = false; ended.abort();
    }, proveClosed: () => closed};
  }, proveIdle: () => !activeSource}});
  const control = new QualificationControl({clock, onRevoked() {
    const pause = gate.pause();
    phaseCleanup = Promise.all([phaseCleanup, pause, live?.policyChanged(), director.pause()]).then(() => {});
  }});
  let controller: CameraController;
  live = new HomeKitLiveDelegate({clock, director, cameraId: 'generated-only', capabilities: caps,
    grant: {mode: 'offline', cameraId: 'generated-only', expiresAtMs: 30000, maximumSessionMs: 4000,
      localAddresses: ['127.0.0.1'], controllerAddresses: ['127.0.0.1']},
    mediaAllowed: () => control.allowed('viewer'),
    prepareAllowed: () => {
      const source = director.status(), safety = gate.status(), phase = control.snapshot();
      return !safety.paused && safety.usedCaptureMs < 8000 && (source.state === 'available' && safety.sourceOwned ||
        source.state === 'idle' && safety.opens < 2 && phase.state === 'armed' && phase.remainingSourceOpens === 1);
    },
    onSessionClosed: id => controller.forceStopStreamingSession(id),
    observe: stage => stages.push(stage),
    factory: {async reserve() {
      reserves++; reservations++; let closed = false;
      return {video: 42000, audio: 42002, async close() {if (!closed) reservations--; closed = true;}};
    }, async start() {
      let fail!: (reason: string) => void, closed = false;
      const failure = new Promise<string>(resolve => {fail = resolve;}); failureCallbacks.push(fail);
      return {failure, async reconfigure() {}, async close() {if (!closed) senderCloses++; closed = true;}, proveClosed: () => closed};
    }}});
  const delegate = live;
  controller = new CameraController({cameraStreamCount: 1, delegate, streamingOptions: caps});
  controller.constructServices(); controller.configureServices();
  const management = controller.streamManagements[0] as unknown as {
    handleSetupEndpoints(value: string, callback: (error?: unknown) => void, connection: EventEmitter): void;
    _handleSelectedStreamConfigurationWrite(value: string, callback: (error?: unknown) => void): void;
  };
  const privacy = () => ({active: controller.streamManagements[0].service.getCharacteristic(Characteristic.Active).value});
  const originalPrivacy = privacy();
  const prepare = async (id = randomUUID()) => {
    const connection = Object.assign(new EventEmitter(), {localAddress: '127.0.0.1', getLocalAddress() {return this.localAddress;}});
    const address = tlv.encode(1, 0, 2, '127.0.0.1', 3, tlv.writeUInt16(41000), 4, tlv.writeUInt16(41002));
    const srtp = tlv.encode(1, 0, 2, randomBytes(16), 3, randomBytes(14));
    const value = tlv.encode(1, Buffer.from(id.replaceAll('-', ''), 'hex'), 3, address, 4, srtp, 5, srtp).toString('base64');
    await new Promise<void>((resolve, reject) => management.handleSetupEndpoints(value, error => error ? reject(error) : resolve(), connection));
    return {id, connection};
  };
  const select = (value: string) => new Promise<void>((resolve, reject) => {
    management._handleSelectedStreamConfigurationWrite(value, error => error ? reject(error) : resolve());
  });
  const start = async (id: string) => {await select(selectedStart(id)); assert.deepEqual(privacy(), originalPrivacy);};
  const stop = async (id: string) => {await select(sessionControl(id, 0).toString('base64')); assert.deepEqual(privacy(), originalPrivacy);};
  const assertIdle = () => {
    assert.equal(delegate.status().sessions, 0); assert.equal(delegate.status().quarantined, false);
    assert.equal(director.status().state, 'idle'); assert.equal(director.status().consumers, 0);
    assert.equal(gate.status().sourceOwned, false); assert.equal(activeSource, false); assert.equal(reservations, 0);
    assert.deepEqual(liveAvailability(controller), [{stream: 0, active: true, status: 'available'}]);
    assert.deepEqual(privacy(), originalPrivacy);
  };
  const arm = async () => {control.disarm(); await phaseCleanup; control.arm('live', 5000); await gate.resume();};
  return {clock, delegate, director, gate, control, stages, prepare, select, start, stop, arm, assertIdle,
    failureCallbacks, availability: () => liveAvailability(controller),
    counts: () => ({opens, sourceCloses, senderCloses, reserves, reservations}),
    delaySourceClosure() {delayedClose = new Promise<void>(resolve => {permitClose = resolve;});},
    releaseSourceClosure() {permitClose?.(); delayedClose = undefined;},
    async close() {permitClose?.(); await delegate.close(); control.stop(); await phaseCleanup; await director.shutdown();}
  };
}

test('stock selected START/END closes the last source before expiry and fully reopens only after a fresh explicit arm', async () => {
  const f = fixture();
  try {
    f.assertIdle(); await f.arm(); const first = await f.prepare(); await f.start(first.id);
    assert.equal(f.counts().opens, 1); await f.clock.advance(200); await f.stop(first.id); f.assertIdle();
    assert.equal(f.clock.now(), 200, 'normal END completed well before the 4000 ms viewer deadline');
    assert.equal(first.connection.listenerCount('closed'), 0);
    assert.deepEqual(f.counts(), {opens: 1, sourceCloses: 1, senderCloses: 1, reserves: 1, reservations: 0});
    await assert.rejects(f.prepare(), /prepare-rejected/, 'spent phase cannot reopen a source or reserve endpoints');
    assert.equal(f.counts().reserves, 1); await f.clock.advance(200); f.assertIdle(); assert.equal(f.counts().opens, 1);
    await f.arm(); const second = await f.prepare(); await f.start(second.id);
    assert.equal(f.counts().opens, 2); assert.equal(f.director.status().consumers, 1);
    first.connection.emit('closed'); f.failureCallbacks[0]('live-worker-ended'); await flush();
    await assert.rejects(f.stop(first.id), error => error === HAPStatus.INVALID_VALUE_IN_REQUEST,
      'stale END has an obsolete identifier and cannot stop the new session');
    assert.equal(f.delegate.status().sessions, 1); assert.equal(f.counts().sourceCloses, 1);
    assert.deepEqual(f.availability(), [{stream: 0, active: true, status: 'in-use'}]);
    await f.clock.advance(200); await f.stop(second.id); f.assertIdle();
    assert.deepEqual(f.counts(), {opens: 2, sourceCloses: 2, senderCloses: 2, reserves: 2, reservations: 0});
    await f.arm(); await assert.rejects(f.prepare(), /prepare-rejected/, 'fresh arm cannot reset the two-source run quota');
    await f.clock.advance(1000); f.assertIdle(); assert.equal(f.counts().opens, 2);
    assert.equal(f.stages.filter(stage => stage === 'live.start.accepted').length, 2);
    assert.equal(f.stages.filter(stage => stage === 'live.stop.accepted').length, 2);
    await mkdir(new URL('../evidence/live-normal-use-2026-11-19/', import.meta.url), {recursive: true});
    await writeFile(new URL('../evidence/live-normal-use-2026-11-19/controller-reopen.json', import.meta.url), JSON.stringify({
      synthetic: true, scope: 'Stock HAP 2.3 SETUP/selected START/END with generated source/sender handles; no Ring, Apple hardware, publication or media decode',
      fullStarts: 2, normalEndAcknowledgments: 2, sourceOpens: f.counts().opens, sourceCloses: f.counts().sourceCloses,
      independentArmRequired: true, twoOpenQuotaPreserved: true, staleConnectionAndFailureIgnored: true,
      activeCharacteristicUnchanged: true, finalDirectorState: f.director.status().state,
      sourceOwnedAtEnd: f.gate.status().sourceOwned, remainingPreparedEndpoints: f.counts().reservations,
      normalCloseBeforeViewerDeadline: true, phonePlaybackVerified: false,
    }, null, 2) + '\n');
  } finally {await f.close();}
});

test('stock HAP connection closure releases the sole source and a separately armed full START succeeds', async () => {
  const f = fixture();
  try {
    await f.arm(); const first = await f.prepare(); await f.start(first.id); await f.clock.advance(100);
    first.connection.emit('closed'); await flush(); f.assertIdle();
    assert.ok(f.stages.includes('live.stop.accepted')); assert.equal(f.counts().sourceCloses, 1);
    await f.arm(); const second = await f.prepare(); await f.start(second.id);
    assert.equal(f.counts().opens, 2); await f.stop(second.id); f.assertIdle();
  } finally {await f.close();}
});

test('normal END remains unacknowledged until source closure is proved; immediate prepare cannot overlap cleanup', async () => {
  const f = fixture();
  try {
    await f.arm(); const first = await f.prepare(); await f.start(first.id); await f.clock.advance(100);
    f.delaySourceClosure(); let acknowledged = false;
    const stopping = f.stop(first.id).then(() => {acknowledged = true;}); await flush();
    assert.equal(acknowledged, false); assert.equal(f.director.status().state, 'closing');
    assert.equal(f.gate.status().sourceOwned, true);
    await assert.rejects(f.prepare(), /prepare-rejected/); assert.equal(f.counts().reserves, 1);
    assert.equal(f.counts().opens, 1); assert.equal(f.delegate.status().sessions, 1);
    f.releaseSourceClosure(); await stopping; f.assertIdle();
    await f.arm(); const second = await f.prepare(); await f.start(second.id);
    await f.stop(second.id); f.assertIdle(); assert.equal(f.counts().opens, 2);
  } finally {await f.close();}
});

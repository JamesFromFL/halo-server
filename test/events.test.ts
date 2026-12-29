import test from 'node:test';
import assert from 'node:assert/strict';
import { EventCoordinator } from '../src/events.ts';
import { SafetyGate } from '../src/safety.ts';
import { SessionDirector } from '../src/sessions.ts';
import type { SourceHandle } from '../src/sessions.ts';
import type { CameraEvent } from '../src/ring-events.ts';
import { RunMetrics } from '../src/metrics.ts';
import { ManualClock, flush } from './fixtures.ts';

function setup(prepareRecording?: (source: SourceHandle) => Promise<(() => Promise<void>) | void>, eventRecordingAllowed?: (event: CameraEvent) => boolean, requireRecentEvent = false) {
  const clock = new ManualClock(), metrics = new RunMetrics(clock.now);
  let opens = 0, closes = 0, active = false, recording = true, privacy = true;
  const order: string[] = [];
  const gate = new SafetyGate({ clock, permit: { runId: 'synthetic', cameraId: '101', expiresAtMs: 1_000_000,
    hardMaxSessionMs: 120_000, maxOpens: 20, totalCaptureMs: 300_000 } });
  const director = new SessionDirector({ gate, provider: { kind: 'synthetic',
    async acquire() { opens++; active = true; order.push('source');
      return { async close() { closes++; active = false; }, proveClosed: () => !active }; }, proveIdle: () => !active } });
  const events = new EventCoordinator({ cameraId: '101', director, clock, metrics, preparationMs: 100,
    motionMs: 20, recordingMs: 200, prepareRecording, eventRecordingAllowed, requireRecentEvent, recordingAllowed: () => recording, mediaAllowed: () => privacy,
    destination: { setMotion(value) { order.push(value ? 'motion' : 'clear'); }, setDoorbell() { order.push('doorbell'); } } });
  const event = (id = 'one') => ({ id, cameraId: '101', kind: 'motion' as const, receivedAtMs: clock.now(), sourceAgeMs: 0 });
  const request = (signal = new AbortController().signal) => ({ streamId: 1, signal, audioActive: true, configuration: {} as any });
  return { clock, metrics, director, gate, events, order, event, request,
    get opens() { return opens; }, get closes() { return closes; }, set recording(v: boolean) { recording = v; }, set privacy(v: boolean) { privacy = v; } };
}
async function* packets() { yield { kind: 'init' as const, data: Buffer.from('test init'), isLast: false };
  yield { kind: 'fragment' as const, data: Buffer.from('test fragment'), isLast: true }; }

test('notification precedes acquisition; duplicate motion does not extend preparation', async () => {
  const f = setup(); f.events.accept(f.event());
  assert.deepEqual(f.order, ['motion']); await flush(); assert.deepEqual(f.order, ['motion', 'source']);
  await f.clock.advance(90); f.events.accept(f.event()); await f.clock.advance(10);
  assert.equal(f.opens, 1); assert.equal(f.closes, 1); await f.events.close();
});
test('settings and 24 hours idle produce zero acquisitions', async () => {
  const f = setup(); f.recording = false; f.recording = true; await f.clock.advance(86_400_000);
  assert.equal(f.opens, 0); await f.events.close();
});
test('controller-selected trigger types gate capture without suppressing immediate notifications', async () => {
  const f = setup(undefined, event => event.kind === 'doorbell');
  f.events.accept(f.event('ineligible-motion')); await flush();
  assert.equal(f.opens, 0); assert.deepEqual(f.order, ['motion']);
  f.events.accept({ ...f.event('eligible-doorbell'), kind: 'doorbell' }); await flush();
  assert.equal(f.opens, 1); assert.deepEqual(f.order, ['motion', 'doorbell', 'source']);
  await f.events.close(); assert.equal(f.closes, 1);
});
test('recording disabled or privacy denied still sends eligible event but never captures', async () => {
  const f = setup(); f.recording = false; f.events.accept(f.event('one'));
  f.recording = true; f.privacy = false; f.events.accept(f.event('two')); await flush();
  assert.equal(f.opens, 0); assert.deepEqual(f.order, ['motion', 'motion']); await f.events.close();
});
test('HDS atomically adopts event preparation and releases it on final media', async () => {
  const f = setup(); f.events.accept(f.event()); await flush();
  const received = []; for await (const packet of f.events.record(f.request(), packets)) received.push(packet);
  assert.equal(received.length, 2); assert.equal(f.opens, 1); assert.equal(f.closes, 1);
  for (const stage of ['event_to_recording_request', 'event_to_recording_source_ready', 'event_to_first_fragment_handoff'])
    assert.deepEqual(f.metrics.samples.get(stage), [0]);
  assert.equal(f.director.status().consumers, 0); await f.events.close();
});
test('actual HDS request without correlation is finite demand; recording settings are not', async () => {
  const f = setup(); assert.equal(f.opens, 0);
  for await (const _ of f.events.record(f.request(), packets)) {}
  assert.equal(f.opens, 1); assert.equal(f.closes, 1); await f.events.close();
});
test('physical HDS gate denies absent, expired, disarmed, consumed and policy-reset event credits', async () => {
  const f = setup(undefined, undefined, true);
  const consume = async () => { for await (const _ of f.events.record(f.request(), packets)) {} };
  await assert.rejects(consume, /fresh-ring-event-required/); assert.equal(f.opens, 0);
  f.recording = false; f.events.accept(f.event('disarmed')); f.recording = true;
  await assert.rejects(consume, /fresh-ring-event-required/); assert.equal(f.opens, 0);
  f.events.accept(f.event('expired')); await f.clock.advance(100); await flush();
  await assert.rejects(consume, /fresh-ring-event-required/); assert.equal(f.opens, 1); assert.equal(f.closes, 1);
  f.events.accept(f.event('fresh')); await consume();
  assert.equal(f.opens, 2); assert.equal(f.closes, 2);
  await assert.rejects(consume, /fresh-ring-event-required/); assert.equal(f.opens, 2);
  f.events.accept(f.event('reset')); await f.events.cancelPreparation();
  await assert.rejects(consume, /fresh-ring-event-required/); await f.events.close();
});
test('physical HDS cannot reopen a failed event preparation within its old credit window', async () => {
  const f = setup(async () => { throw new Error('generated-early-prepare-failure'); }, undefined, true);
  f.events.accept(f.event('failed-preparation')); await flush();
  assert.equal(f.opens, 1); assert.equal(f.closes, 1);
  await assert.rejects(async () => { for await (const _ of f.events.record(f.request(), packets)) {} }, /fresh-ring-event-required/);
  assert.equal(f.opens, 1); await f.events.close();
});
test('viewer plus HDS keep independent ownership; finishing recording cannot close viewer', async () => {
  const f = setup(); const viewer = f.director.request({ id: 'viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 500, policyAllowed: true });
  await viewer.ready; for await (const _ of f.events.record(f.request(), packets)) {}
  assert.equal(f.opens, 1); assert.equal(f.closes, 0); await viewer.release(); assert.equal(f.closes, 1); await f.events.close();
});
test('HDS cancellation releases source immediately even while producer awaits data', async () => {
  const f = setup(); const abort = new AbortController(); let unblock!: () => void;
  async function* stalled() { await new Promise<void>(r => { unblock = r; }); yield { kind: 'init' as const, data: Buffer.from('x'), isLast: false }; }
  const generator = f.events.record(f.request(abort.signal), stalled); const pending = generator.next();
  await flush(); abort.abort(); await flush(); assert.equal(f.closes, 1);
  unblock(); await pending; await generator.return(undefined); await f.events.close();
});

test('privacy revocation cancels a stalled recording and viewer immediately', async () => {
  const f = setup(); let unblock!: () => void;
  const viewer = f.director.request({ id: 'viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 500, policyAllowed: true });
  await viewer.ready;
  async function* stalled() { await new Promise<void>(r => { unblock = r; }); yield { kind: 'init' as const, data: Buffer.from('x'), isLast: false }; }
  const generator = f.events.record(f.request(), stalled); const pending = generator.next();
  await flush(); f.privacy = false; await f.events.policyChanged();
  assert.equal(f.closes, 1); assert.equal(f.gate.status().paused, true);
  unblock(); await pending; await generator.return(undefined); await f.events.close();
});

test('recording revocation cancels a stalled recording while retaining viewer', async () => {
  const f = setup(); let unblock!: () => void;
  const viewer = f.director.request({ id: 'viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 500, policyAllowed: true });
  await viewer.ready;
  async function* stalled() { await new Promise<void>(r => { unblock = r; }); yield { kind: 'init' as const, data: Buffer.from('x'), isLast: false }; }
  const generator = f.events.record(f.request(), stalled); const pending = generator.next();
  await flush(); f.recording = false; await f.events.policyChanged();
  assert.equal(f.closes, 0); assert.equal(f.director.status().consumers, 1);
  unblock(); await pending; await generator.return(undefined); await viewer.release();
  assert.equal(f.closes, 1); await f.events.close();
});


test('configuration reset in source-ready microtask gap cancels preparation without acquisition or reopening', async () => {
  let preparations = 0;
  const f = setup(async () => { preparations++; });
  f.events.accept(f.event());
  await f.events.policyChanged(true); await flush();
  assert.equal(preparations, 0); assert.equal(f.opens, 0); assert.equal(f.director.status().consumers, 0);
  await f.clock.advance(1000); assert.equal(f.opens, 0); await f.events.close();
});

test('audio selection reset closes late prepared branch while independent viewer keeps source', async () => {
  let audioActive = true, cleaned = 0;
  let finish!: (cleanup: () => Promise<void>) => void;
  const observed: boolean[] = [];
  const f = setup(async () => {
    observed.push(audioActive);
    return new Promise<() => Promise<void>>(resolve => { finish = resolve; });
  });
  const viewer = f.director.request({ id: 'viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 500, policyAllowed: true });
  await viewer.ready; f.events.accept(f.event()); await flush();
  assert.deepEqual(observed, [true]);
  audioActive = false;
  const reset = f.events.policyChanged(true); await flush();
  assert.equal(f.director.status().consumers, 1); assert.equal(f.closes, 0);
  finish(async () => { cleaned++; }); await reset; await flush();
  assert.equal(cleaned, 1); assert.equal(f.opens, 1); assert.deepEqual(observed, [true]);
  await f.clock.advance(120); assert.equal(cleaned, 1); assert.equal(f.opens, 1);
  await viewer.release(); assert.equal(f.closes, 1); await f.events.close();
});

test('preparation expiration closes only its scoped branch when viewer remains', async () => {
  let cleaned = 0;
  const f = setup(async () => async () => { cleaned++; });
  const viewer = f.director.request({ id: 'viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 500, policyAllowed: true });
  await viewer.ready; f.events.accept(f.event()); await flush();
  await f.clock.advance(100); await flush();
  assert.equal(cleaned, 1); assert.equal(f.director.status().consumers, 1); assert.equal(f.closes, 0);
  await viewer.release(); await f.events.close();
});

test('forced configuration reset aborts current HDS without disabling an independent viewer', async () => {
  const f = setup();
  const viewer = f.director.request({ id: 'viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 500, policyAllowed: true });
  await viewer.ready; let aborted = false;
  const generator = f.events.record(f.request(), async function* (_source, request) {
    await new Promise<void>(resolve => request.signal.addEventListener('abort', () => { aborted = true; resolve(); }, { once: true }));
  });
  const waiting = generator.next(); await flush(); await f.events.policyChanged(true); await waiting;
  assert.equal(aborted, true); assert.equal(f.director.status().consumers, 1); assert.equal(f.closes, 0);
  assert.equal(f.gate.status().paused, false); await viewer.release(); await f.events.close();
});

test('HDS adopts preparation before source-ready without treating the released event lease as media failure', async () => {
  let preparations = 0;
  const f = setup(async () => { preparations++; });
  f.events.accept(f.event());
  const received = []; for await (const packet of f.events.record(f.request(), packets)) received.push(packet);
  assert.equal(received.length, 2); assert.equal(f.opens, 1); assert.equal(f.closes, 1);
  assert.ok(preparations <= 1); await f.events.close();
});

test('successful HDS adoption transfers preparation cleanup to packet producer', async () => {
  let prepCleanups = 0, producerCleanups = 0;
  const f = setup(async () => async () => { prepCleanups++; });
  f.events.accept(f.event()); await flush();
  for await (const _ of f.events.record(f.request(), async function* () {
    try { yield* packets(); } finally { producerCleanups++; }
  })) {}
  assert.equal(prepCleanups, 0); assert.equal(producerCleanups, 1); assert.equal(f.closes, 1);
  await f.clock.advance(200); assert.equal(prepCleanups, 0); await f.events.close();
});

test('configuration reset before HDS source-ready cancels queued acquisition in the same turn', async () => {
  const f = setup();
  const generator = f.events.record(f.request(), packets);
  const next = generator.next(); const rejected = assert.rejects(next);
  await f.events.policyChanged(true); await rejected; await flush();
  assert.equal(f.opens, 0); assert.equal(f.director.status().consumers, 0); await f.events.close();
});

test('reset during HDS adoption awaits late preparation cleanup and keeps viewer alive', async () => {
  let finish!: (cleanup: () => Promise<void>) => void, cleaned = 0, producers = 0;
  const f = setup(async () => new Promise<() => Promise<void>>(resolve => { finish = resolve; }));
  const viewer = f.director.request({ id: 'viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 500, policyAllowed: true });
  await viewer.ready; f.events.accept(f.event()); await flush();
  const generator = f.events.record(f.request(), async function* () { producers++; yield* packets(); });
  const next = generator.next(); const settled = next.catch(() => undefined); await flush();
  let resetFinished = false;
  const reset = f.events.policyChanged(true).then(() => { resetFinished = true; }); await flush();
  assert.equal(resetFinished, false); assert.equal(f.closes, 0); assert.equal(f.director.status().consumers, 1);
  finish(async () => { cleaned++; }); await reset; await settled;
  assert.equal(cleaned, 1); assert.equal(producers, 0); assert.equal(f.opens, 1);
  await viewer.release(); await f.events.close();
});

test('cancelPreparation on valid selection update preserves active HDS and viewer', async () => {
  const f = setup(); let finish!: () => void;
  const viewer = f.director.request({ id: 'viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 500, policyAllowed: true });
  await viewer.ready; f.events.accept(f.event()); await flush();
  const generator = f.events.record(f.request(), async function* (_source, request) {
    await new Promise<void>(resolve => { finish = resolve; });
    assert.equal(request.signal.aborted, false); yield* packets();
  });
  const next = generator.next(); await flush(); await f.events.cancelPreparation();
  assert.equal(f.director.status().consumers, 2); assert.equal(f.closes, 0);
  finish(); await next; await generator.return(undefined); await viewer.release(); await f.events.close();
});

test('producer rejecting before first packet retires an adopted prepared branch', async () => {
  let cleaned = 0;
  const f = setup(async () => async () => { cleaned++; });
  f.events.accept(f.event()); await flush();
  const generator = f.events.record(f.request(), async function* () { throw new Error('early-producer-failure'); });
  await assert.rejects(generator.next(), /early-producer-failure/);
  assert.equal(cleaned, 1); await f.events.close();
});

test('adoption and slow preparation cannot restart or extend the original HDS deadline', async () => {
  let start!: () => void;
  const ready = new Promise<void>(resolve => {start = resolve;});
  const f = setup(async () => {await ready; await f.clock.advance(60);});
  f.events.accept(f.event()); await flush();
  start();
  const request = {...f.request(), deadlineMs: 125};
  for await (const _ of f.events.record(request, async function* (_source, bounded) {
    assert.equal(f.clock.now(), 60);
    assert.equal(bounded.deadlineMs, 125);
    await f.clock.advance(65);
    assert.ok(bounded.signal.aborted);
    yield* packets();
  })) assert.fail('no expired media');
  assert.equal(f.opens, 1); assert.equal(f.closes, 1);
  await f.events.close();
});

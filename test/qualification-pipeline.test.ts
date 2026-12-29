import test from 'node:test';
import assert from 'node:assert/strict';
import { QualificationControl } from '../src/qualification-control.ts';
import { SafetyGate } from '../src/safety.ts';
import { SessionDirector } from '../src/sessions.ts';
import { EventCoordinator } from '../src/events.ts';
import { RunMetrics } from '../src/metrics.ts';
import { ManualClock, flush } from './fixtures.ts';

test('armed qualification stages keep idle notifications independent and retire real ownership before the next stage', async () => {
  const clock = new ManualClock(), metrics = new RunMetrics(clock.now);
  const gate = new SafetyGate({ clock, permit: { cameraId: '101', runId: 'generated', expiresAtMs: 600000,
    hardMaxSessionMs: 90000, maxOpens: 3, totalCaptureMs: 180000 } });
  await gate.pause();
  let opens = 0, closes = 0, notifications = 0, active = false;
  const director = new SessionDirector({ gate, provider: { kind: 'synthetic',
    acquire: async request => { assert.equal(request.cameraId, '101'); opens++; active = true;
      return { close: async () => { closes++; active = false; }, proveClosed: () => !active }; }, proveIdle: () => !active } });
  let retirement = Promise.resolve();
  const control = new QualificationControl({ clock, onRevoked: () => { retirement = director.pause(); } });
  const events = new EventCoordinator({ cameraId: '101', clock, metrics, director, requireRecentEvent: true,
    recordingAllowed: () => control.allowed('recording'), mediaAllowed: () => true,
    destination: { setMotion: value => { if (value) notifications++; }, setDoorbell() {} } });
  const event = (id: string) => ({ id, cameraId: '101', kind: 'motion' as const, receivedAtMs: clock.now(), sourceAgeMs: 0 });
  const record = async () => { for await (const _ of events.record({ streamId: 1, audioActive: true, signal: new AbortController().signal, configuration: {} as any },
    async function* () { yield { kind: 'init', data: Buffer.from('generated'), isLast: false }; yield { kind: 'fragment', data: Buffer.from('generated'), isLast: true }; })) {} };
  try {
    events.accept(event('idle')); await flush(); assert.equal(notifications, 1); assert.equal(opens, 0);
    await assert.rejects(record, /recording-denied/);
    control.arm('live', 100); await gate.resume();
    const viewer = director.request({ id: 'generated-viewer', cameraId: '101', purpose: 'viewer', expiresAtMs: 90000, policyAllowed: true });
    await viewer.ready; events.accept(event('live-only-motion')); await flush();
    assert.equal(notifications, 2); assert.equal(opens, 1); await assert.rejects(record, /recording-denied/);
    await clock.advance(100); await retirement;
    assert.equal(viewer.signal.aborted, true); assert.equal(closes, 1); assert.equal(gate.status().sourceOwned, false);
    control.arm('motion', 100); await gate.resume();
    await assert.rejects(record, /fresh-ring-event-required/);
    events.accept(event('explicit-motion')); await record();
    assert.equal(opens, 2); assert.equal(closes, 2); assert.equal(notifications, 3);
    await assert.rejects(record, /fresh-ring-event-required/);
    control.stop(); await retirement; await clock.advance(1000); assert.equal(opens, 2);
    assert.equal(director.status().consumers, 0); assert.equal(gate.status().sourceOwned, false);
  } finally { control.stop(); await retirement; await events.close(); }
});

test('disarming in the event-to-acquisition microtask gap cancels the actual queued source', async () => {
  const clock = new ManualClock(); let opens = 0;
  const gate = new SafetyGate({ clock, permit: { cameraId: '101', runId: 'generated', expiresAtMs: 600000,
    hardMaxSessionMs: 90000, maxOpens: 3, totalCaptureMs: 180000 } });
  const director = new SessionDirector({ gate, provider: { kind: 'synthetic', acquire: async () => { opens++; return { close: async () => {}, proveClosed: () => true }; }, proveIdle: () => true } });
  let retirement = Promise.resolve();
  const control = new QualificationControl({ clock, onRevoked: () => { retirement = director.pause(); } });
  const events = new EventCoordinator({ cameraId: '101', clock, metrics: new RunMetrics(clock.now), director, requireRecentEvent: true,
    recordingAllowed: () => control.allowed('recording'), mediaAllowed: () => true, destination: { setMotion() {}, setDoorbell() {} } });
  control.arm('motion', 100);
  events.accept({ id: 'generated-race', cameraId: '101', kind: 'motion', receivedAtMs: 0, sourceAgeMs: 0 });
  control.disarm(); await retirement; await flush();
  assert.equal(opens, 0); assert.equal(director.status().consumers, 0);
  await events.close();
});

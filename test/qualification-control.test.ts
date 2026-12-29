import test from 'node:test';
import assert from 'node:assert/strict';
import {QualificationControl} from '../src/qualification-control.ts';
import type {QualificationPhase, QualificationRevocation} from '../src/qualification-control.ts';
import type {Clock, Purpose} from '../src/safety.ts';
import {SafetyGate} from '../src/safety.ts';
import {SessionDirector} from '../src/sessions.ts';

class FakeClock implements Clock {
  time = 0;
  private next = 0;
  timers = new Map<number, {at: number; callback(): void}>();
  now(): number {return this.time;}
  setTimeout(callback: () => void, delayMs: number): number {
    const id = ++this.next; this.timers.set(id, {at: this.time + delayMs, callback}); return id;
  }
  clearTimeout(token: unknown): void {this.timers.delete(token as number);}
  advance(ms: number, deliver = true): void {
    this.time += ms;
    if (!deliver) return;
    while (true) {
      const due = [...this.timers].filter(([, timer]) => timer.at <= this.time).sort((a, b) => a[1].at - b[1].at)[0];
      if (!due) return;
      this.timers.delete(due[0]); due[1].callback();
    }
  }
}
const purposes: Purpose[] = ['event', 'viewer', 'recording', 'diagnostic'];

test('construction is idle and cannot open media, arm a phase, or start a timer implicitly', () => {
  const clock = new FakeClock(), gate = new QualificationControl({clock});
  for (const purpose of purposes) assert.equal(gate.allowed(purpose), false);
  assert.deepEqual(gate.snapshot(), {state: 'idle', armsUsed: 0, remainingArms: 3, remainingMs: 0});
  assert.equal(clock.timers.size, 0);
});

test('each explicitly armed phase permits only its specified purposes', () => {
  const clock = new FakeClock(), gate = new QualificationControl({clock});
  const expected: Record<QualificationPhase, Purpose[]> = {motion: ['event', 'recording'], live: ['viewer'], combined: ['event', 'viewer', 'recording']};
  for (const phase of ['motion', 'live', 'combined'] as const) {
    gate.arm(phase, 90000);
    for (const purpose of purposes) assert.equal(gate.allowed(purpose), expected[phase].includes(purpose), `${phase}/${purpose}`);
    assert.equal(gate.allowed('other' as Purpose), false);
    assert.equal(gate.snapshot().phase, phase); assert.equal(gate.snapshot().expiresAtMs, 90000);
    gate.disarm();
  }
});

test('a standalone recording grant denies Live View and combined arms without spending a credit', () => {
  const clock = new FakeClock(), allowedPhases: QualificationPhase[] = ['motion'];
  const gate = new QualificationControl({clock, allowedPhases});
  allowedPhases.push('live');
  for (const phase of ['live', 'combined'] as const) {
    assert.throws(() => gate.arm(phase, 1000), /phase-outside-grant/);
  }
  assert.equal(gate.snapshot().armsUsed, 0);
  assert.equal(clock.timers.size, 0);
  gate.arm('motion', 1000);
  assert.equal(gate.allowed('viewer'), false);
  assert.equal(gate.allowed('recording'), true);
});

test('active phases cannot be extended, replaced, or armed again and failed attempts consume no budget', () => {
  const clock = new FakeClock(), gate = new QualificationControl({clock}); gate.arm('live', 100);
  clock.advance(70);
  for (const phase of ['live', 'combined', 'motion'] as const) assert.throws(() => gate.arm(phase, 90000), /already-armed/);
  assert.equal(gate.snapshot().remainingMs, 30); assert.equal(gate.snapshot().armsUsed, 1); assert.equal(clock.timers.size, 1);
  clock.advance(30); assert.equal(gate.allowed('viewer'), false); assert.equal(gate.snapshot().state, 'idle');
});

test('phase duration and phase name are bounded before any timer or admission exists', () => {
  const clock = new FakeClock(), gate = new QualificationControl({clock});
  for (const duration of [0, -1, 90001, NaN, Infinity, 1.5, Number.MAX_SAFE_INTEGER])
    assert.throws(() => gate.arm('live', duration), /phase-invalid/);
  assert.throws(() => gate.arm('diagnostic' as QualificationPhase, 1), /phase-invalid/);
  assert.equal(gate.snapshot().armsUsed, 0); assert.equal(clock.timers.size, 0);
  gate.arm('motion', 1); clock.advance(1); assert.equal(gate.snapshot().state, 'idle');
});

test('the timer revokes synchronously at the exact deadline without a status poll', () => {
  const clock = new FakeClock(), order: string[] = [];
  const gate = new QualificationControl({clock, onRevoked(reason) {
    order.push(reason); assert.equal(gate.allowed('viewer'), false); assert.equal(gate.snapshot().state, 'idle');
  }});
  gate.arm('live', 90); clock.advance(89); assert.equal(order.length, 0); assert.equal(gate.allowed('viewer'), true);
  clock.advance(1); order.push('advance-returned');
  assert.deepEqual(order, ['expired', 'advance-returned']); assert.equal(clock.timers.size, 0);
});

test('delayed timers cannot permit media or report an armed phase after expiry', () => {
  for (const method of ['allowed', 'snapshot'] as const) {
    const clock = new FakeClock(), revoked: QualificationRevocation[] = [], gate = new QualificationControl({clock, onRevoked: reason => revoked.push(reason)});
    gate.arm('combined', 5); clock.advance(6, false); assert.equal(revoked.length, 0);
    if (method === 'allowed') assert.equal(gate.allowed('event'), false); else assert.equal(gate.snapshot().state, 'idle');
    assert.deepEqual(revoked, ['expired']); assert.equal(clock.timers.size, 0);
    clock.advance(50); assert.deepEqual(revoked, ['expired']);
  }
});

test('early timer delivery retains the original deadline and cannot silently remove the shutdown timer', () => {
  const clock = new FakeClock(), revoked: QualificationRevocation[] = [], gate = new QualificationControl({clock, onRevoked: reason => revoked.push(reason)});
  gate.arm('live', 100); clock.advance(30, false);
  const [id, timer] = [...clock.timers][0]; clock.timers.delete(id); timer.callback();
  assert.equal(gate.snapshot().expiresAtMs, 100); assert.equal(gate.snapshot().remainingMs, 70); assert.equal(clock.timers.size, 1);
  clock.advance(70); assert.deepEqual(revoked, ['expired']);
});

test('disarm synchronously revokes once, clears the timer, and never refunds one of the three arms', () => {
  const clock = new FakeClock(), revoked: QualificationRevocation[] = [], gate = new QualificationControl({clock, onRevoked: reason => revoked.push(reason)});
  for (let index = 0; index < 3; index++) {
    gate.arm('live', 90000); gate.disarm(); assert.equal(revoked.length, index + 1);
    assert.equal(gate.allowed('viewer'), false); assert.equal(clock.timers.size, 0);
    gate.disarm(); assert.equal(revoked.length, index + 1);
  }
  assert.equal(gate.snapshot().remainingArms, 0); assert.throws(() => gate.arm('motion', 1), /budget-exhausted/);
});

test('stale callbacks cannot expire or restore a newly explicitly armed phase', () => {
  const clock = new FakeClock(), revoked: QualificationRevocation[] = [], gate = new QualificationControl({clock, onRevoked: reason => revoked.push(reason)});
  gate.arm('motion', 5); const stale = [...clock.timers.values()][0].callback; gate.disarm(); gate.arm('live', 50);
  stale(); assert.equal(gate.allowed('viewer'), true); assert.equal(gate.snapshot().expiresAtMs, 50); assert.deepEqual(revoked, ['disarmed']);
  clock.advance(50); assert.deepEqual(revoked, ['disarmed', 'expired']);
});

test('stop is irreversible in both idle and armed states, including callback failure or reentrancy', () => {
  for (const armed of [false, true]) {
    const clock = new FakeClock(), revoked: QualificationRevocation[] = [], gate = new QualificationControl({clock});
    gate.onRevoked(() => {throw new Error('consumer failed');});
    gate.onRevoked(reason => {
      revoked.push(reason); assert.equal(gate.allowed('event'), false);
      assert.throws(() => gate.arm('combined', 1), /stopped/); gate.stop();
    });
    if (armed) gate.arm('combined', 90000);
    gate.stop(); assert.deepEqual(revoked, ['stopped']); assert.equal(gate.snapshot().state, 'stopped');
    gate.disarm(); gate.stop(); clock.advance(100000); assert.deepEqual(revoked, ['stopped']);
    for (const purpose of purposes) assert.equal(gate.allowed(purpose), false);
    assert.throws(() => gate.arm('live', 1), /stopped/); assert.equal(clock.timers.size, 0);
  }
});

test('revocation callbacks cannot automatically rearm before active work is aborted', () => {
  const clock = new FakeClock(), gate = new QualificationControl({clock}); let reached = false;
  gate.onRevoked(() => {assert.throws(() => gate.arm('live', 90), /already-armed/); reached = true;});
  gate.arm('motion', 10); gate.disarm(); assert.equal(reached, true); assert.equal(gate.snapshot().armsUsed, 1);
  gate.arm('live', 10); assert.equal(gate.allowed('viewer'), true);
});

test('a broken or regressing clock fails closed and cannot create a replacement epoch', () => {
  for (const value of [-1, NaN, Infinity]) {
    const clock = new FakeClock(), revoked: QualificationRevocation[] = [], gate = new QualificationControl({clock, onRevoked: reason => revoked.push(reason)});
    gate.arm('combined', 100); clock.time = value; assert.equal(gate.allowed('event'), false);
    assert.deepEqual(revoked, ['clock-unavailable']); clock.time = 0;
    assert.equal(gate.snapshot().state, 'stopped'); assert.throws(() => gate.arm('live', 1), /stopped/);
  }
  const clock = new FakeClock(), gate = new QualificationControl({clock}); gate.arm('live', 100);
  clock.advance(10); gate.snapshot(); clock.time = 9; assert.equal(gate.allowed('viewer'), false); assert.equal(gate.snapshot().state, 'stopped');
  const broken = new QualificationControl({clock: {now() {throw new Error('unavailable');}, setTimeout() {}, clearTimeout() {}}});
  assert.equal(broken.snapshot().state, 'stopped'); assert.equal(broken.allowed('event'), false);
});

test('timer setup failure revokes synchronously and cannot leave an armed phase behind', () => {
  const revoked: QualificationRevocation[] = [], clock = new FakeClock(); clock.setTimeout = () => {throw new Error('timer unavailable');};
  const gate = new QualificationControl({clock, onRevoked: reason => revoked.push(reason)});
  assert.throws(() => gate.arm('live', 1), /stopped/); assert.deepEqual(revoked, ['clock-unavailable']);
  assert.equal(gate.snapshot().state, 'stopped'); assert.equal(gate.allowed('viewer'), false);
});

test('snapshots cannot mutate permissions and revoked-listener subscriptions can be removed', () => {
  const clock = new FakeClock(), gate = new QualificationControl({clock}); let count = 0;
  const unsubscribe = gate.onRevoked(() => count++); gate.arm('motion', 10); const snapshot = gate.snapshot();
  assert.throws(() => {(snapshot as {phase?: QualificationPhase}).phase = 'combined';}, TypeError);
  assert.equal(gate.allowed('viewer'), false); unsubscribe(); gate.disarm(); assert.equal(count, 0);
});

test('one new source admission per explicit phase; status and ownership checks never spend another', () => {
  const clock = new FakeClock(), gate = new QualificationControl({clock});
  assert.throws(() => gate.admitSource('viewer'), /purpose-not-armed/);
  gate.arm('live', 100);
  assert.equal(gate.snapshot().remainingSourceOpens, 1);
  assert.throws(() => gate.admitSource('event'), /purpose-not-armed/);
  assert.throws(() => gate.admitSource('diagnostic'), /purpose-not-armed/);
  assert.equal(gate.snapshot().sourceOpensUsed, 0);
  gate.admitSource('viewer');
  for (let index = 0; index < 5; index++) {
    assert.equal(gate.allowed('viewer'), true);
    assert.equal(gate.snapshot().remainingSourceOpens, 0);
    assert.throws(() => gate.admitSource('viewer'), /phase-source-budget-exhausted/);
  }
  gate.disarm(); assert.throws(() => gate.admitSource('viewer'), /purpose-not-armed/);
  gate.arm('combined', 100); gate.admitSource('event');
  for (const purpose of ['event', 'recording', 'viewer'] as const) {
    assert.equal(gate.allowed(purpose), true);
    assert.throws(() => gate.admitSource(purpose), /phase-source-budget-exhausted/);
  }
  clock.advance(100, false); assert.throws(() => gate.admitSource('event'), /purpose-not-armed/);
  gate.arm('motion', 100); gate.admitSource('recording'); gate.stop();
  assert.throws(() => gate.admitSource('recording'), /purpose-not-armed/);
});

test('shared viewer/recording retain one source, while reopening needs a new explicit phase', async () => {
  const clock = new FakeClock(), control = new QualificationControl({clock});
  const gate = new SafetyGate({clock, beforeOpen: purpose => control.admitSource(purpose), permit: {
    runId: 'generated', cameraId: 'only-camera', expiresAtMs: 10000, hardMaxSessionMs: 1000, maxOpens: 3, totalCaptureMs: 3000,
  }});
  let opens = 0, closed = true;
  const director = new SessionDirector({clock, gate, provider: {kind: 'synthetic', async acquire() {
    opens++; closed = false; return {async close() {closed = true;}, proveClosed: () => closed};
  }, proveIdle: () => closed}});
  const request = (id: string, purpose: Purpose) => director.request({id, purpose, cameraId: 'only-camera', policyAllowed: true, expiresAtMs: 900});
  control.arm('combined', 900);
  const live = request('live', 'viewer'), recording = request('recording', 'recording');
  assert.equal(await live.ready, await recording.ready); assert.equal(opens, 1);
  await live.release(); assert.equal(closed, false); await recording.release(); assert.equal(closed, true);
  const retry = request('receiver-reopened', 'viewer');
  await assert.rejects(retry.ready, /admission-failed/);
  assert.equal(opens, 1); assert.equal(gate.status().opens, 1); assert.equal(control.snapshot().sourceOpensUsed, 1);
  control.disarm(); control.arm('live', 900);
  const explicit = request('explicit-stage', 'viewer'); await explicit.ready; await explicit.release();
  assert.equal(opens, 2); assert.equal(gate.status().opens, 2);
  await director.shutdown(); control.stop(); assert.equal(clock.timers.size, 0);
});

test('failed source startup does not refund admission for the director retry', async () => {
  const clock = new FakeClock(), control = new QualificationControl({clock});
  const gate = new SafetyGate({clock, beforeOpen: purpose => control.admitSource(purpose), permit: {
    runId: 'generated', cameraId: 'only-camera', expiresAtMs: 10000, hardMaxSessionMs: 1000, maxOpens: 3, totalCaptureMs: 3000,
  }});
  let opens = 0;
  const director = new SessionDirector({clock, gate, retryDelayMs: 10, provider: {kind: 'synthetic', async acquire() {
    opens++; throw new Error('generated startup failure');
  }, proveIdle: () => true}});
  control.arm('live', 900);
  const owner = director.request({id: 'viewer', purpose: 'viewer', cameraId: 'only-camera', policyAllowed: true, expiresAtMs: 900});
  for (let index = 0; index < 30; index++) await Promise.resolve();
  assert.equal(opens, 1); clock.advance(10);
  await assert.rejects(owner.ready, /admission-failed/);
  assert.equal(opens, 1); assert.equal(gate.status().opens, 1);
  await director.shutdown(); control.stop(); assert.equal(clock.timers.size, 0);
});

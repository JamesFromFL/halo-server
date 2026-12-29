import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import type { CameraData } from 'ring-client-api';
import { SafetyGate } from '../src/safety.ts';
import { GuardedRingSourceFactory } from '../src/guarded-ring.ts';
import { RunMetrics } from '../src/metrics.ts';
import { SessionDirector } from '../src/sessions.ts';

function setup(lifetimeMs = 3000) {
  const gate = new SafetyGate({ permit: { runId: 'guard-test', cameraId: '123', expiresAtMs: performance.now() + 10_000,
    hardMaxSessionMs: lifetimeMs, maxOpens: 1, totalCaptureMs: 5000 } });
  let tickets = 0;
  const provider = new GuardedRingSourceFactory({ gate, metrics: new RunMetrics(), kind: 'synthetic', account: {
    selectedData: { id: 123, kind: 'stickup_cam', settings: {}, description: 'Fixture' } as unknown as CameraData,
    isDoorbot: false, requestSignallingTicket: async () => { tickets++; throw new Error('unexpected-signalling'); },
  } });
  return { gate, provider, tickets: () => tickets };
}
test('guarded source is inert and default gate denies a physical worker before spawn', async () => {
  const { gate, provider, tickets } = setup();
  assert.equal(provider.proveIdle(), true); assert.equal(tickets(), 0);
  assert.throws(() => gate.beginOpen('123', 'viewer', 'physical'), /physical-access-denied/);
  assert.equal(provider.proveIdle(), true);
});
test('capture process owns one selected source and closure requires observed worker and descendant exit', { timeout: 8000 }, async () => {
  const { gate, provider, tickets } = setup();
  const ticket = gate.beginOpen('123', 'viewer', 'synthetic');
  const source = await provider.acquire({ runId: 'guard-test', cameraId: '123', purpose: 'viewer', ticket, signal: new AbortController().signal });
  try {
    assert.equal(tickets(), 0); assert.equal(provider.proveIdle(), false);
    const fault = await source.process.rpc.call<{ pid: number; descendant: number }>('fixtureFault', { kind: 'orphan' });
    process.kill(fault.pid, 'SIGKILL');
    const report = await source.process.done;
    assert.equal(report.exitObserved, true); assert.equal(report.groupIdle, true);
    const descendantState = (() => { try { const stat = readFileSync(`/proc/${fault.descendant}/stat`, 'utf8'); return stat.slice(stat.lastIndexOf(')') + 2)[0]; } catch { return undefined; } })();
    assert.ok(descendantState === undefined || descendantState === 'Z');
    await source.close(); assert.equal(source.proveClosed(), true); assert.equal(provider.proveIdle(), true);
    gate.finishOpen(ticket, true);
  } finally { await source.close(); }
});
test('independent capture deadline retires a busy TERM-resistant worker and never restarts', { timeout: 8000 }, async () => {
  const { gate, provider } = setup(1500);
  const ticket = gate.beginOpen('123', 'viewer', 'synthetic');
  const source = await provider.acquire({ runId: 'guard-test', cameraId: '123', purpose: 'viewer', ticket, signal: new AbortController().signal });
  try {
    await source.process.rpc.call('fixtureFault', { kind: 'busy' });
    const report = await source.process.done;
    assert.equal(report.reason, 'deadline'); assert.equal(report.signal, 'SIGKILL'); assert.equal(report.groupIdle, true);
    await source.close(); gate.finishOpen(ticket, true);
    assert.throws(() => gate.beginOpen('123', 'viewer', 'synthetic'), /open-budget-exhausted/);
  } finally { await source.close(); }
});
test('cancelled acquisition closes the child and cannot start a replacement or signalling request', { timeout: 8000 }, async () => {
  const { gate, provider, tickets } = setup(); const cancel = new AbortController();
  const ticket = gate.beginOpen('123', 'viewer', 'synthetic');
  const acquiring = provider.acquire({ runId: 'guard-test', cameraId: '123', purpose: 'viewer', ticket, signal: cancel.signal });
  cancel.abort(); await assert.rejects(acquiring);
  for (let n = 0; n < 20 && !provider.proveIdle(); n++) await delay(10);
  assert.equal(provider.proveIdle(), true); assert.equal(tickets(), 0); gate.finishOpen(ticket, true);
});
test('unexpected source-process exit promptly revokes viewer ownership without reopening a source', { timeout: 8000 }, async () => {
  const { gate, provider } = setup(4000);
  const director = new SessionDirector({ gate, provider, maxAttempts: 1 });
  const viewer = director.request({ id: 'process-ended-viewer', cameraId: '123', purpose: 'viewer', expiresAtMs: performance.now() + 3500, policyAllowed: true });
  const source = await viewer.ready;
  assert.ok(source instanceof (await import('../src/guarded-ring.ts')).GuardedRingHandle);
  const fault = await source.process.rpc.call<{ pid: number }>('fixtureFault', { kind: 'orphan' });
  process.kill(fault.pid, 'SIGKILL'); await source.process.done;
  const until = performance.now() + 1000;
  while (director.status().consumers && performance.now() < until) await delay(5);
  assert.equal(viewer.signal.aborted, true); assert.equal(director.status().consumers, 0);
  await director.shutdown(); assert.equal(provider.proveIdle(), true); assert.equal(gate.status().opens, 1);
});

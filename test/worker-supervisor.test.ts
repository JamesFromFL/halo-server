import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { WorkerSupervisor } from '../src/worker-supervisor.ts';

function exists(pid: number): boolean {
  try { process.kill(pid, 0); return true; }
  catch (error) { if ((error as NodeJS.ErrnoException).code === 'ESRCH') return false; throw error; }
}

test('idle supervisor creates no watchdog or worker', () => {
  const path = `/proc/self/task/${process.pid}/children`;
  const before = readFileSync(path, 'utf8');
  const supervisor = new WorkerSupervisor();
  assert.equal(supervisor.activeCount, 0);
  assert.equal(supervisor.launchCount, 0);
  assert.equal(readFileSync(path, 'utf8'), before);
});

test('independent watchdog kills TERM-resistant busy worker while parent event loop is blocked', { timeout: 5000 }, async () => {
  const supervisor = new WorkerSupervisor();
  const worker = supervisor.launch({ command: process.execPath, args: ['-e', 'process.on("SIGTERM",()=>{});while(true){}'], lifetimeMs: 350, termGraceMs: 50 });
  const started = await worker.started;
  assert.equal(exists(started.workerPid), true);
  // Deliberately freeze the requesting process beyond its grant. The deadline
  // must be enforced by the separate watchdog, not a timer on this event loop.
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 700);
  assert.equal(exists(started.workerPid), false, 'worker already reaped before parent resumes its callbacks');
  const report = await worker.done;
  assert.equal(report.reason, 'deadline');
  assert.equal(report.signal, 'SIGKILL');
  assert.equal(report.exitObserved, true);
  assert.ok(report.termSentAtNs && report.killSentAtNs);
  assert.ok(Number(BigInt(report.termSentAtNs) - BigInt(report.deadlineNs)) / 1e6 < 100);
  assert.ok(Number(BigInt(report.exitedAtNs) - BigInt(report.deadlineNs)) / 1e6 < 300);
  assert.equal(supervisor.activeCount, 0);
  assert.equal(supervisor.launchCount, 1, 'no restart after forced cleanup');
  assert.equal(exists(started.watchdogPid), false);
});

test('explicit cancellation waits for real worker exit and never restarts', { timeout: 5000 }, async () => {
  const supervisor = new WorkerSupervisor();
  const worker = supervisor.launch({ command: process.execPath, args: ['-e', 'setInterval(()=>{},1000)'], lifetimeMs: 3000 });
  const started = await worker.started;
  const report = await worker.cancel();
  assert.equal(report.reason, 'cancel');
  assert.equal(report.exitObserved, true);
  assert.equal(exists(started.workerPid), false);
  assert.equal(exists(started.watchdogPid), false);
  assert.equal(supervisor.activeCount, 0);
  assert.equal(supervisor.launchCount, 1);
});

test('natural worker failure reports actual code without retries', { timeout: 5000 }, async () => {
  const supervisor = new WorkerSupervisor();
  const worker = supervisor.launch({ command: process.execPath, args: ['-e', 'process.exit(7)'], lifetimeMs: 1000 });
  await worker.started;
  const report = await worker.done;
  assert.equal(report.reason, 'worker-exit');
  assert.equal(report.code, 7);
  assert.equal(report.exitObserved, true);
  assert.equal(supervisor.launchCount, 1);
});

test('requesting process crash closes its lifeline and retires the worker before the original deadline', { timeout: 5000 }, async () => {
  const module = new URL('../src/worker-supervisor.ts', import.meta.url).href;
  const script = `
    import {WorkerSupervisor} from ${JSON.stringify(module)};
    const run = new WorkerSupervisor().launch({command:process.execPath,
      args:['-e','process.on("SIGTERM",()=>{});while(true){}'],lifetimeMs:3000,termGraceMs:50});
    console.log(JSON.stringify(await run.started));
    await run.done;
  `;
  const owner = spawn(process.execPath, ['--input-type=module', '-e', script], {
    env: { HALO_PROTOTYPE_OFFLINE: '1' }, stdio: ['ignore', 'pipe', 'pipe'],
  });
  let workerPid: number | undefined;
  let watchdogPid: number | undefined;
  try {
    const [data] = await once(owner.stdout, 'data');
    ({ workerPid, watchdogPid } = JSON.parse(data.toString('utf8')));
    assert.ok(workerPid && watchdogPid);
    const start = performance.now();
    const closed = once(owner, 'close');
    owner.kill('SIGKILL');
    await closed;
    while (exists(workerPid)) {
      assert.ok(performance.now() - start < 1000, 'parent lifeline must cancel before the original three-second deadline');
      await delay(10);
    }
    // An orphan can briefly be a zombie awaiting the host reaper; it has no
    // runnable process or media. The watchdog must not remain running.
    while (exists(watchdogPid)) {
      const stat = readFileSync(`/proc/${watchdogPid}/stat`, 'utf8');
      if (stat.slice(stat.lastIndexOf(')') + 2).startsWith('Z')) break;
      assert.ok(performance.now() - start < 1000);
      await delay(10);
    }
  } finally {
    owner.kill('SIGKILL');
    if (workerPid && exists(workerPid)) { try { process.kill(-workerPid, 'SIGKILL'); } catch {} }
    if (watchdogPid && exists(watchdogPid)) { try { process.kill(watchdogPid, 'SIGKILL'); } catch {} }
  }
});

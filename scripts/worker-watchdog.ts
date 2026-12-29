import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { isAbsolute } from 'node:path';
import { assertOfflineWorkerBoundary } from '../src/worker-supervisor.ts';
import type { WorkerExitReport } from '../src/worker-supervisor.ts';

assertOfflineWorkerBoundary();
let worker: ChildProcess | undefined;
let configured = false;
let stopped = false;
let deadline: ReturnType<typeof setTimeout> | undefined;
let escalation: ReturnType<typeof setTimeout> | undefined;
let proofTimer: ReturnType<typeof setTimeout> | undefined;
let input = '';
let grace = 100;
let report: WorkerExitReport;

const publish = (message: unknown) => process.stdout.write(`${JSON.stringify(message)}\n`);
function signalGroup(signal: NodeJS.Signals): void {
  if (!worker?.pid) return;
  try { process.kill(-worker.pid, signal); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ESRCH') throw error; }
}
function finish(code: number | null, signal: NodeJS.Signals | null, proved: boolean): void {
  if (stopped) return;
  stopped = true;
  clearTimeout(deadline); clearTimeout(escalation); clearTimeout(proofTimer);
  process.stdin.destroy();
  report = { ...report, code, signal, exitObserved: proved, exitedAtNs: process.hrtime.bigint().toString() };
  publish({ type: 'exited', report });
  if (!proved) { process.exitCode = 1; worker?.unref(); }
}
function terminate(reason: WorkerExitReport['reason']): void {
  if (stopped || !configured || report.termSentAtNs) return;
  report.reason = reason;
  report.termSentAtNs = process.hrtime.bigint().toString();
  try { signalGroup('SIGTERM'); }
  catch { finish(null, null, false); return; }
  escalation = setTimeout(() => {
    if (stopped) return;
    report.killSentAtNs = process.hrtime.bigint().toString();
    try { signalGroup('SIGKILL'); }
    catch { finish(null, null, false); return; }
    proofTimer = setTimeout(() => finish(null, null, false), 1000);
  }, grace);
}
function configure(line: string): void {
  const value = JSON.parse(line);
  if (!isAbsolute(value.command) || !Array.isArray(value.args) || value.args.length > 64 ||
      value.args.some((arg: unknown) => typeof arg !== 'string' || arg.length > 8192) ||
      !/^\d{1,30}$/.test(value.deadlineNs) || !Number.isFinite(value.termGraceMs) ||
      value.termGraceMs < 10 || value.termGraceMs > 1000) throw new Error('invalid grant');
  const remaining = Number(BigInt(value.deadlineNs) - process.hrtime.bigint()) / 1e6;
  if (remaining <= 0 || remaining > 120_000) throw new Error('expired grant');
  configured = true; grace = value.termGraceMs;
  report = { reason: 'worker-exit', deadlineNs: value.deadlineNs, exitedAtNs: '', code: null, signal: null, exitObserved: false };
  // No shell; no inherited credentials; no media output can block this watchdog.
  // Detached creates a separate process group so TERM/KILL reaches descendants
  // that remain in that group. Escaping descendants require a later cgroup gate.
  worker = spawn(value.command, value.args, { detached: true, stdio: 'ignore', env: {} });
  worker.on('spawn', () => {
    report.workerPid = worker!.pid;
    publish({ type: 'started', workerPid: worker!.pid });
  });
  worker.on('error', () => { report.reason = 'spawn-failed'; finish(null, null, true); });
  worker.on('exit', (code, signal) => finish(code, signal, true));
  deadline = setTimeout(() => terminate('deadline'), remaining);
}
process.stdin.setEncoding('utf8');
process.stdin.on('data', data => {
  input += data;
  if (input.length > 32_768) { terminate('cancel'); process.stdin.destroy(); return; }
  let newline: number;
  while ((newline = input.indexOf('\n')) >= 0) {
    const line = input.slice(0, newline); input = input.slice(newline + 1);
    if (configured) { terminate('cancel'); continue; } // no renewal/update command
    try { configure(line); }
    catch { process.stderr.write('invalid-worker-grant\n'); process.stdin.destroy(); process.exitCode = 1; return; }
  }
});
process.stdin.on('end', () => terminate('parent-disconnected'));
process.stdin.on('error', () => terminate('parent-disconnected'));
process.stdout.on('error', () => terminate('parent-disconnected'));
process.stderr.on('error', () => {});
process.on('SIGTERM', () => terminate('cancel'));
process.on('SIGINT', () => terminate('cancel'));

import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { assertOfflineWorkerBoundary } from '../src/worker-supervisor.ts';

// Independent immutable deadline. fd 3 passes directly to the worker; this process
// never handles media, auth tickets, RPC payloads, or a potentially blocked decoder.
let worker: ChildProcess | undefined;
let configured = false; let input = ''; let stopping = false; let finished = false;
let reason = 'worker-exit'; let deadlineNs = ''; let workerExited = false;
let workerCode: number | null = null; let workerSignal: string | null = null;
let deadline: NodeJS.Timeout; let escalation: NodeJS.Timeout; let proof: NodeJS.Timeout;
const bootstrap = setTimeout(() => { process.exitCode = 1; process.stdin.destroy(); }, 5000);
const publish = (value: unknown) => process.stdout.write(`${JSON.stringify(value)}\n`);
function signalGroup(signal: NodeJS.Signals): void {
  if (!worker?.pid) return;
  try { process.kill(-worker.pid, signal); } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ESRCH') throw error;
  }
}
function groupIdle(): boolean {
  if (!worker?.pid) return true;
  // A zombie has no sockets, running code, or decoder resources. Direct child reaping
  // is independently required below. FFmpeg children are never detached by this worker.
  for (const entry of readdirSync('/proc')) {
    if (!/^\d+$/.test(entry)) continue;
    try {
      const stat = readFileSync(`/proc/${entry}/stat`, 'utf8');
      const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
      if (Number(fields[2]) === worker.pid && fields[0] !== 'Z' && fields[0] !== 'X') return false;
    } catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT' && (error as NodeJS.ErrnoException).code !== 'ESRCH') return false; }
  }
  return true;
}
function complete(proved: boolean): void {
  if (finished) return; finished = true;
  clearTimeout(bootstrap); clearTimeout(deadline); clearTimeout(escalation); clearTimeout(proof);
  process.stdin.destroy();
  publish({ type: 'exited', report: { reason, workerPid: worker?.pid ?? 0, code: workerCode, signal: workerSignal,
    exitObserved: workerExited, groupIdle: proved, deadlineNs } });
  if (!proved || !workerExited) process.exitCode = 1;
}
function verify(until: number): void {
  if (workerExited && groupIdle()) { complete(true); return; }
  if (performance.now() >= until) { complete(false); return; }
  proof = setTimeout(() => verify(until), 10);
}
function stop(why: string): void {
  if (finished || stopping || !configured) return;
  stopping = true; reason = why;
  try { signalGroup('SIGTERM'); } catch { complete(false); return; }
  escalation = setTimeout(() => {
    try { signalGroup('SIGKILL'); } catch { complete(false); return; }
    verify(performance.now() + 1500);
  }, 150);
}
process.stdin.setEncoding('utf8');
process.stdin.on('data', data => {
  input += data;
  if (input.length > 2048) { stop('invalid-command'); return; }
  let index: number;
  while ((index = input.indexOf('\n')) >= 0) {
    const line = input.slice(0, index); input = input.slice(index + 1);
    if (configured) { stop('cancel'); continue; }
    try {
      const config = JSON.parse(line);
      if (!/^\d{1,30}$/.test(config.deadlineNs) || !/^[1-9]\d{0,15}$/.test(config.cameraId) ||
          !['physical', 'synthetic'].includes(config.kind) || !['capture', 'account'].includes(config.role) ||
          config.role === 'account' && config.kind !== 'physical') throw new Error();
      if (config.kind === 'synthetic') assertOfflineWorkerBoundary();
      const remainingMs = Number(BigInt(config.deadlineNs) - process.hrtime.bigint()) / 1e6;
      if (remainingMs <= 0 || remainingMs > (config.role === 'account' ? 600_000 : 120_000)) throw new Error();
      configured = true; deadlineNs = config.deadlineNs; clearTimeout(bootstrap);
      const entry = config.role === 'account' ? '../src/ring-account-worker.ts' : '../src/ring-media-worker.ts';
      worker = spawn(process.execPath, [fileURLToPath(new URL(entry, import.meta.url))], {
        detached: true, stdio: ['ignore', 'ignore', 'ignore', 3], env: { HALO_CAPTURE_KIND: config.role === 'account' ? 'account' : config.kind, HALO_CAMERA_ID: config.cameraId },
      });
      worker.on('spawn', () => publish({ type: 'started' }));
      worker.on('error', () => { workerExited = true; reason = 'spawn-failed'; complete(true); });
      worker.on('exit', (code, signal) => {
        workerExited = true; workerCode = code; workerSignal = signal;
        // A crashing leader must not leave FFmpeg descendants behind.
        try { signalGroup('SIGKILL'); } catch { complete(false); return; }
        verify(performance.now() + 1500);
      });
      deadline = setTimeout(() => stop('deadline'), remainingMs);
    } catch { process.exitCode = 1; process.stdin.destroy(); clearTimeout(bootstrap); }
  }
});
process.stdin.on('end', () => { if (configured) stop('parent-disconnected'); else { clearTimeout(bootstrap); process.exitCode = 1; } });
process.stdin.on('error', () => stop('parent-disconnected'));
process.stdout.on('error', () => stop('parent-disconnected'));
process.on('SIGTERM', () => stop('cancel'));
process.on('SIGINT', () => stop('cancel'));

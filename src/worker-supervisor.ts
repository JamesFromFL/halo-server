import { spawn } from 'node:child_process';
import type { ChildProcessWithoutNullStreams } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { isAbsolute } from 'node:path';
import { fileURLToPath } from 'node:url';

export interface WorkerGrant {
  command: string;
  args: string[];
  lifetimeMs: number;
  termGraceMs?: number;
}
export interface WorkerExitReport {
  workerPid?: number;
  reason: 'deadline' | 'cancel' | 'parent-disconnected' | 'worker-exit' | 'spawn-failed';
  deadlineNs: string;
  termSentAtNs?: string;
  killSentAtNs?: string;
  exitedAtNs: string;
  code: number | null;
  signal: string | null;
  exitObserved: boolean;
}
export interface SupervisedWorker {
  started: Promise<{ workerPid: number; watchdogPid: number }>;
  done: Promise<WorkerExitReport>;
  cancel(): Promise<WorkerExitReport>;
}

export function assertOfflineWorkerBoundary(): void {
  const interfaces = readFileSync('/proc/net/dev', 'utf8').split('\n')
    .filter(line => line.includes(':')).map(line => line.split(':')[0].trim());
  if (process.env.HALO_PROTOTYPE_OFFLINE !== '1' || interfaces.join(',') !== 'lo') {
    throw new Error('Synthetic worker supervision requires the private offline harness');
  }
}

/**
 * No child exists until launch(). A separate process owns the immutable deadline
 * and parent lifeline, so the calling event loop cannot extend a granted run.
 * This prototype deliberately has no physical-provider or credential bootstrap.
 */
export class WorkerSupervisor {
  private children = new Set<ChildProcessWithoutNullStreams>();
  private launches = 0;
  get activeCount(): number { return this.children.size; }
  get launchCount(): number { return this.launches; }

  launch(grant: WorkerGrant): SupervisedWorker {
    assertOfflineWorkerBoundary();
    const grace = grant.termGraceMs ?? 100;
    if (!isAbsolute(grant.command) || !Array.isArray(grant.args) || grant.args.length > 64 ||
        grant.args.some(arg => typeof arg !== 'string' || arg.length > 8192) ||
        !Number.isFinite(grant.lifetimeMs) || grant.lifetimeMs < 20 || grant.lifetimeMs > 120_000 ||
        !Number.isFinite(grace) || grace < 10 || grace > 1000) throw new Error('Invalid worker grant');
    const deadlineNs = (process.hrtime.bigint() + BigInt(Math.floor(grant.lifetimeMs * 1e6))).toString();
    const config = JSON.stringify({ command: grant.command, args: grant.args, deadlineNs, termGraceMs: grace });
    if (Buffer.byteLength(config) > 32_768) throw new Error('Worker grant too large');
    const child = spawn(process.execPath, [fileURLToPath(new URL('../scripts/worker-watchdog.ts', import.meta.url))], {
      stdio: ['pipe', 'pipe', 'pipe'], env: { HALO_PROTOTYPE_OFFLINE: '1' },
    });
    this.children.add(child); this.launches++;
    let resolveStarted!: (value: { workerPid: number; watchdogPid: number }) => void;
    let rejectStarted!: (error: Error) => void;
    const started = new Promise<{ workerPid: number; watchdogPid: number }>((resolve, reject) => {
      resolveStarted = resolve; rejectStarted = reject;
    });
    void started.catch(() => {});
    let resolveDone!: (report: WorkerExitReport) => void;
    let rejectDone!: (error: Error) => void;
    const done = new Promise<WorkerExitReport>((resolve, reject) => { resolveDone = resolve; rejectDone = reject; });
    void done.catch(() => {});
    let pending = '';
    let report: WorkerExitReport | undefined;
    let failure: Error | undefined;
    child.stdout.on('data', data => {
      pending += data.toString('utf8');
      if (pending.length > 8192) { failure = new Error('Watchdog output exceeded bound'); child.stdin.destroy(); return; }
      let newline: number;
      while ((newline = pending.indexOf('\n')) >= 0) {
        const line = pending.slice(0, newline); pending = pending.slice(newline + 1);
        try {
          const message = JSON.parse(line);
          if (message.type === 'started' && Number.isSafeInteger(message.workerPid)) {
            resolveStarted({ workerPid: message.workerPid, watchdogPid: child.pid! });
          } else if (message.type === 'exited') report = message.report;
          else throw new Error('Unexpected watchdog message');
        } catch { failure = new Error('Malformed watchdog output'); child.stdin.destroy(); }
      }
    });
    child.stderr.on('data', () => { failure ??= new Error('Watchdog reported a failure'); });
    child.stdin.on('error', () => {}); // lifeline is expected to close on exit
    child.on('error', error => { failure = error; rejectStarted(error); });
    child.on('close', code => {
      this.children.delete(child);
      child.stdin.destroy();
      if (failure || code !== 0 || !report?.exitObserved) {
        const error = failure ?? new Error('Worker closure was not proved');
        rejectStarted(error); rejectDone(error);
      } else { rejectStarted(new Error('Worker exited before startup')); resolveDone(report); }
    });
    child.stdin.write(`${config}\n`);
    return Object.freeze({ started, done, cancel: () => {
      if (!child.stdin.destroyed) child.stdin.end('cancel\n');
      return done;
    } });
  }
}

import { spawn } from 'node:child_process';
import type { Duplex } from 'node:stream';
import { fileURLToPath } from 'node:url';
import type { SourceFactory } from './sessions.ts';
import { SafetyGate } from './safety.ts';
import { WorkerRpc } from './worker-rpc.ts';
import { assertOfflineWorkerBoundary } from './worker-supervisor.ts';
import { validateDeviceAuthorization } from './test-authorization.ts';
import type { DeviceAuthorization } from './test-authorization.ts';

export interface CaptureExit {
  reason: string; workerPid: number; code: number | null; signal: string | null;
  exitObserved: boolean; groupIdle: boolean; deadlineNs: string;
}
export interface CaptureProcess {
  rpc: WorkerRpc;
  ready: Promise<void>;
  done: Promise<CaptureExit>;
  close(): Promise<void>;
  proveClosed(): boolean;
}
type Acquisition = Parameters<SourceFactory['acquire']>[0];

/** Starts exactly one fixed capture worker only after the current gate ticket is checked. */
export function launchCaptureProcess(gate: SafetyGate, request: Acquisition, kind: 'physical' | 'synthetic'): CaptureProcess {
  gate.assertCurrentOpen(request.ticket, request.cameraId, request.purpose, kind);
  if (request.runId !== gate.permit?.runId || request.signal.aborted) throw new Error('capture-not-authorized');
  if (kind === 'synthetic') assertOfflineWorkerBoundary();
  const remainingMs = Math.min(120_000, request.ticket.deadlineMs - gate.clock.now());
  if (remainingMs <= 0) throw new Error('capture-grant-expired');
  return launchOwnedProcess({ remainingMs, kind, cameraId: request.cameraId, role: 'capture',
    signal: request.signal, onPause: listener => gate.onPause(listener) });
}

/** Event account lease consumes no camera opens; its independent lifetime is also finite. */
export function launchAccountProcess(authorization: DeviceAuthorization, signal: AbortSignal): CaptureProcess {
  const grant = validateDeviceAuthorization(authorization);
  if (grant.pairingOnly || signal.aborted) throw new Error('account-not-authorized');
  return launchOwnedProcess({ remainingMs: Math.min(grant.runMs, Date.parse(grant.expiresAt) - Date.now()),
    kind: 'physical', cameraId: grant.cameraId, role: 'account', signal });
}

function launchOwnedProcess(options: { remainingMs: number; kind: string; cameraId: string; role: 'capture' | 'account';
  signal: AbortSignal; onPause?: (listener: () => void) => () => void }): CaptureProcess {
  const deadlineNs = String(process.hrtime.bigint() + BigInt(Math.floor(options.remainingMs * 1e6)));
  const child = spawn(process.execPath, [fileURLToPath(new URL('../scripts/capture-guard.ts', import.meta.url))], {
    stdio: ['pipe', 'pipe', 'pipe', 'pipe'],
    env: options.kind === 'synthetic' ? { HALO_PROTOTYPE_OFFLINE: '1' } : {},
  });
  let closed = false;
  let finish!: (report: CaptureExit) => void;
  let fail!: (error: Error) => void;
  const done = new Promise<CaptureExit>((resolve, reject) => { finish = resolve; fail = reject; });
  void done.catch(() => {});
  const rpc = new WorkerRpc(child.stdio[3] as Duplex, () => { if (!closed) child.stdin.end('cancel\n'); });
  let start!: () => void; let startFail!: (error: Error) => void;
  const ready = new Promise<void>((resolve, reject) => { start = resolve; startFail = reject; });
  void ready.catch(() => {});
  let output = ''; let report: CaptureExit | undefined; let invalid = false;
  child.stdout.on('data', (data: Buffer) => {
    output += data.toString('utf8');
    if (output.length > 8192) { invalid = true; child.stdin.end('cancel\n'); return; }
    let index: number;
    while ((index = output.indexOf('\n')) >= 0) {
      const line = output.slice(0, index); output = output.slice(index + 1);
      try {
        const event = JSON.parse(line);
        if (event.type === 'started') start();
        else if (event.type === 'exited') report = event.report;
        else throw new Error();
      } catch { invalid = true; child.stdin.end('cancel\n'); }
    }
  });
  child.stderr.resume(); // Guard output is never a credential or media log channel.
  child.stdin.on('error', () => {});
  child.on('error', () => { invalid = true; startFail(new Error('capture-spawn-failed')); });
  child.on('close', code => {
    options.signal.removeEventListener('abort', stop);
    unsubscribePause(); rpc.close(); child.stdin.destroy();
    if (invalid || code !== 0 || report?.exitObserved !== true || report.groupIdle !== true || report.deadlineNs !== deadlineNs) {
      startFail(new Error('capture-closure-unproved')); fail(new Error('capture-closure-unproved'));
    } else { closed = true; startFail(new Error('capture-retired')); finish(report); }
  });
  const stop = () => { if (!child.stdin.destroyed) child.stdin.end('cancel\n'); };
  options.signal.addEventListener('abort', stop, { once: true });
  const unsubscribePause = options.onPause?.(stop) ?? (() => {});
  child.stdin.write(`${JSON.stringify({ deadlineNs, kind: options.kind, cameraId: options.cameraId, role: options.role })}\n`);
  if (options.signal.aborted) stop();
  return { rpc, ready, done, close: async () => { stop(); await done; }, proveClosed: () => closed };
}

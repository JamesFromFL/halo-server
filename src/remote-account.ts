import type {ExpectedCamera} from './camera-inventory.ts';
import {isDiscoveryFailure, isStartupFailure, startupLimits} from './account-discovery.ts';
import type { CameraData } from 'ring-client-api';
import type { Credentials } from '@eneris/push-receiver/dist/types.js';
import { launchAccountProcess } from './capture-process.ts';
import type { CaptureExit, CaptureProcess } from './capture-process.ts';
import { authorizedPhases } from './test-authorization.ts';
import type { DeviceAuthorization } from './test-authorization.ts';
import type { CameraEvent } from './ring-events.ts';

/** Event-only SDK owner. Destruction is proved outside the SDK by its supervised process. */
export class RemoteRingAccount {
  private options: { expectedCamera: ExpectedCamera; authorization: DeviceAuthorization; signal: AbortSignal; refreshToken: string; systemId: string;
    pushCredentials?: Credentials; onEvent(event: CameraEvent): void; onRefreshToken(token: string): Promise<void>;
    onPushCredentials(credentials: Credentials): Promise<void>; diagnostic(code: string, count: number): void };
  private child?: CaptureProcess;
  private selected?: { data: CameraData; isDoorbot: boolean };
  private signallingId = 0;
  private closing?: Promise<void>;
  private writes = new Set<Promise<void>>();
  private writeFailed = false;
  constructor(options: RemoteRingAccount['options']) { this.options = options; }
  private async persist(write: () => Promise<void>): Promise<void> {
    if (this.closing || this.options.signal.aborted || !this.child || this.child.rpc.closed)
      throw new Error('account-closed');
    // An accepted RPC can outlive its worker. Register it before invoking the
    // parent callback, including callbacks that fail synchronously.
    const pending = Promise.resolve().then(write);
    this.writes.add(pending);
    try { await pending; }
    catch { this.writeFailed = true; throw new Error('account-credential-write-failed'); }
    finally { this.writes.delete(pending); }
  }
  private bindCredentialHandlers(rpc: CaptureProcess['rpc']): void {
    rpc.handle('refreshToken', async body => {
      const token = (body as { token: string })?.token;
      if (typeof token !== 'string' || !token || token.length > 32768) throw new Error('invalid-token-update');
      await this.persist(() => this.options.onRefreshToken(token));
    });
    rpc.handle('pushCredentials', body =>
      this.persist(() => this.options.onPushCredentials((body as { credentials: Credentials }).credentials)));
  }
  async start(): Promise<void> {
    if (this.child || this.closing) throw new Error('account-already-started');
    const o = this.options;
    const monitorEvents = authorizedPhases(o.authorization).some(phase => phase !== 'live');
    const child = this.child = launchAccountProcess(o.authorization, o.signal);
    child.rpc.handle('event', body => {
      const event = body as CameraEvent;
      if (event?.cameraId !== o.authorization.cameraId || !['motion', 'doorbell'].includes(event.kind) ||
          !/^[a-f0-9]{24}$/.test(event.id) || !Number.isFinite(event.sourceAgeMs) || !Number.isSafeInteger(event.occurredAtMs)) throw new Error('invalid-event');
      // process.performance origins differ. The source age retains Ring wall-clock evidence;
      // local receipt starts the parent dispatch clock, never pretends to be phone receipt.
      o.onEvent({ ...event, receivedAtMs: performance.now() });
    });
    this.bindCredentialHandlers(child.rpc);
    child.rpc.handle('diagnostic', body => {
      const code = (body as { code: string })?.code;
      if (typeof code !== 'string' || !/^[a-z0-9-]{1,64}$/.test(code)) throw new Error('invalid-diagnostic');
      const count = (body as {count: number}).count;
      if (!Number.isSafeInteger(count) || count < 1) throw new Error('invalid-diagnostic-count');
      o.diagnostic(code, count);
    });
    try {
      await child.ready;
      const remainingMs = Math.min(o.authorization.runMs, Date.parse(o.authorization.expiresAt) - Date.now());
      if (remainingMs <= 0 || o.signal.aborted) throw new Error('account-lease-ended');
      const result = await child.rpc.call<{data: CameraData; isDoorbot: boolean} | {discoveryFailure: unknown} | {startupFailure: unknown}>('init', { permit: { runId: o.authorization.runId, cameraId: o.authorization.cameraId, allowAccountAccess: true },
        permitRemainingMs: remainingMs,
        expectedCamera: o.expectedCamera, refreshToken: o.refreshToken, systemId: o.systemId, monitorEvents,
        ...(monitorEvents ? { pushCredentials: o.pushCredentials } : {}) }, Math.min(remainingMs, startupLimits(monitorEvents).rpcMs));
      if (result && 'discoveryFailure' in result) {
        o.diagnostic(isDiscoveryFailure(result.discoveryFailure) ? result.discoveryFailure : 'account-inventory-failed', 1);
        throw new Error('account-discovery-failed');
      }
      if (result && 'startupFailure' in result) {
        o.diagnostic(isStartupFailure(result.startupFailure) ? result.startupFailure : 'account-startup-failed', 1);
        throw new Error('account-startup-failed');
      }
      if (!result || String(result.data?.id) !== o.authorization.cameraId || typeof result.isDoorbot !== 'boolean')
        throw new Error('selected-camera-mismatch');
      this.selected = result;
    } catch (error) {
      try {
        if (error instanceof Error && error.message === 'rpc-timeout') o.diagnostic('account-init-rpc-timeout', 1);
      } finally { await this.close(); }
      throw new Error('account-start-failed');
    }
  }
  get selectedData(): CameraData { if (!this.selected) throw new Error('account-not-ready'); return structuredClone(this.selected.data); }
  get isDoorbot(): boolean { if (!this.selected) throw new Error('account-not-ready'); return this.selected.isDoorbot; }
  private async selectedRequest<T>(method:'selectedCurrent'|'signalling',request: { cameraId: string; signal: AbortSignal }): Promise<T> {
    if (!this.child || request.cameraId !== this.options.authorization.cameraId || request.signal.aborted || this.options.signal.aborted)
      throw new Error('signalling-not-authorized');
    const child = this.child, requestId = ++this.signallingId;
    const signal = AbortSignal.any([request.signal, this.options.signal]);
    let cancelled!: (error: Error) => void;
    const cancellation = new Promise<never>((_resolve, reject) => { cancelled = reject; });
    const abort = () => {
      cancelled(new Error('signalling-cancelled'));
      if (!child.rpc.closed) void child.rpc.call('cancelSignalling', { requestId }, 2000).catch(() => {});
    };
    signal.addEventListener('abort', abort, { once: true });
    try {
      const result = await Promise.race([child.rpc.call<T>(method, { cameraId: request.cameraId, requestId }, 6000), cancellation]);
      if (signal.aborted || child !== this.child || child.rpc.closed) throw new Error('signalling-cancelled');
      return result;
    } finally { signal.removeEventListener('abort', abort); }
  }
  async refreshSelectedData(request:{cameraId:string;signal:AbortSignal}):Promise<CameraData> {
    const current=await this.selectedRequest<{data:CameraData;isDoorbot:boolean}>('selectedCurrent',request);
    if(!current||String(current.data?.id)!==this.options.authorization.cameraId||typeof current.isDoorbot!=='boolean')throw new Error('selected-camera-mismatch');
    this.selected=structuredClone(current);return structuredClone(current.data);
  }
  async requestSignallingTicket(request: { cameraId: string; signal: AbortSignal }): Promise<{ ticket: string }> {
    return this.selectedRequest<{ticket:string}>('signalling',request);
  }
  close(): Promise<void> { return this.closing ??= this.stopAndDrain(); }
  private async stopAndDrain(): Promise<void> {
    this.selected = undefined;
    // Stop the child immediately. A slow disk must never prolong its lease.
    try { await this.child?.close(); }
    finally {
      if (this.writes.size) {
        let timer: NodeJS.Timeout | undefined;
        try {
          await Promise.race([Promise.allSettled(this.writes), new Promise<void>(resolve => {
            timer = setTimeout(() => { this.writeFailed = true; resolve(); }, 3000);
          })]);
        } finally { clearTimeout(timer); }
      }
      if (this.writeFailed) throw new Error('account-credential-closure-unproved');
    }
  }
  proveClosed(): boolean {
    return !this.writeFailed && !this.writes.size && (!this.child || this.child.proveClosed());
  }
  get done(): Promise<CaptureExit | undefined> { return this.child?.done ?? Promise.resolve(undefined); }
}

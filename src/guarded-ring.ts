import type { CameraData } from 'ring-client-api';
import type { CameraRecordingConfiguration } from '@homebridge/hap-nodejs';
import type { SourceFactory, SourceHandle } from './sessions.ts';
import { SafetyGate } from './safety.ts';
import { launchCaptureProcess } from './capture-process.ts';
import type { CaptureProcess } from './capture-process.ts';
import type { RecordingChunk } from './homekit.ts';
import type { BoundedRecordingRequest } from './events.ts';
import { recordingDeadline } from './recording-deadline.ts';
import type { LiveMediaRequest } from './media/received-media.ts';
import { RunMetrics } from './metrics.ts';
import { isMediaFailureReason } from './media-failure.ts';
import {randomUUID} from 'node:crypto';

interface SignallingAccount {
  readonly selectedData: CameraData;
  readonly isDoorbot: boolean;
  refreshSelectedData?(request:{cameraId:string;signal:AbortSignal}):Promise<CameraData>;
  requestSignallingTicket(request: { cameraId: string; signal: AbortSignal }): Promise<{ ticket: string }>;
}
export type RecordingSelection = { configuration: CameraRecordingConfiguration; audioActive: boolean };
export interface GuardedLiveView {
  readonly failure: Promise<string>;
  close(): Promise<void>;
  proveClosed(): boolean;
}
interface LiveOwner {
  id: string; sessionID: string; failure: Promise<string>; fail(reason: string): void;
  intentional: boolean; proved: boolean; closing?: Promise<void>; removeAbort(): void;
}

/** Parent-side handle; no Ring transport or FFmpeg decoder runs in the HAP event loop. */
export class GuardedRingHandle implements SourceHandle {
  readonly process: CaptureProcess;
  readonly ended: AbortSignal;
  private closed = false;
  private recordingOwned = false;
  private liveOwner?: LiveOwner;
  private readonly sourceDeadlineMs: number;
  constructor(process: CaptureProcess, sourceDeadlineMs = Infinity) {
    this.sourceDeadlineMs = sourceDeadlineMs;
    this.process = process;
    const ended = new AbortController(); this.ended = ended.signal;
    void process.done.then(() => ended.abort(), () => ended.abort());
    process.rpc.handle('liveEnded', body => {
      const value = body as {viewerId?: unknown; sessionID?: unknown; reason?: unknown};
      if (typeof value?.viewerId !== 'string' || !/^[a-f0-9-]{36}$/.test(value.viewerId) ||
          typeof value.sessionID !== 'string' || !value.sessionID || value.sessionID.length > 128 || !isMediaFailureReason(value.reason))
        throw new Error('invalid-live-ended');
      const owner = this.liveOwner;
      if (!owner || owner.id !== value.viewerId || owner.sessionID !== value.sessionID || owner.intentional || this.closed)
        return {handled: false};
      owner.fail(value.reason); return {handled: true};
    });
  }
  async close(): Promise<void> {
    const owner = this.liveOwner;
    if (owner) {owner.intentional = true; owner.removeAbort();}
    await this.process.close(); this.closed = true;
    if (owner) {owner.proved = true; if (this.liveOwner === owner) this.liveOwner = undefined;}
  }
  proveClosed(): boolean { return this.closed && this.process.proveClosed(); }
  async prepareRecording(selection: RecordingSelection): Promise<void> {
    await this.process.rpc.call('recordingPrepare', { ...selection, streamId: 0 });
  }
  async cancelPreparedRecording(selection: RecordingSelection): Promise<void> {
    if (!this.process.rpc.closed) await this.process.rpc.call('recordingCancelPrepared', selection, 2000);
  }
  async *record(request: BoundedRecordingRequest): AsyncGenerator<RecordingChunk> {
    if (this.recordingOwned || request.signal.aborted) throw new Error('recording-ownership-denied');
    this.recordingOwned = true;
    const close = () => {
      if (!this.process.rpc.closed) void this.process.rpc.call('recordingClose', undefined, 2000).catch(() => {});
    };
    request.signal.addEventListener('abort', close, { once: true });
    try {
      const deadlineNs = recordingDeadline(Math.min(request.deadlineMs, this.sourceDeadlineMs));
      await this.process.rpc.call('recordingOpen', { deadlineNs, streamId: request.streamId, configuration: request.configuration, audioActive: request.audioActive });
      while (!request.signal.aborted) {
        const result = await this.process.rpc.call<IteratorResult<RecordingChunk>>('recordingNext', undefined, 8000);
        if (request.signal.aborted) return;
        if (result.done) return;
        if (!Buffer.isBuffer(result.value.data) || result.value.data.length === 0) throw new Error('invalid-recording-worker-payload');
        yield result.value;
        if (result.value.isLast) return;
      }
    } finally {
      request.signal.removeEventListener('abort', close);
      this.recordingOwned = false;
      if (!this.process.rpc.closed) await this.process.rpc.call('recordingClose', undefined, 2000).catch(() => {});
    }
  }
  async startLive(request: LiveMediaRequest, signal: AbortSignal): Promise<GuardedLiveView> {
    if (signal.aborted || this.closed || this.liveOwner) throw new Error('live-cancelled');
    let fail!: (reason: string) => void;
    const failure = new Promise<string>(resolve => {fail = resolve;});
    const owner: LiveOwner = {id: randomUUID(), sessionID: request.selected.sessionID, failure, fail,
      intentional: false, proved: false, removeAbort() {}};
    const abort = () => {void this.retireLive(owner).catch(() => {});};
    owner.removeAbort = () => signal.removeEventListener('abort', abort);
    this.liveOwner = owner; signal.addEventListener('abort', abort, {once: true});
    try {
      await this.process.rpc.call('liveStart', {viewerId: owner.id, request});
      if (signal.aborted || owner.intentional) throw new Error('live-cancelled');
      return Object.freeze({failure, close: () => this.retireLive(owner), proveClosed: () => owner.proved});
    } catch (failure) {await this.retireLive(owner); throw failure;}
  }
  async closeLive(): Promise<void> {
    if (this.liveOwner) await this.retireLive(this.liveOwner);
  }
  private retireLive(owner: LiveOwner): Promise<void> {
    if (owner.closing) return owner.closing;
    owner.intentional = true; owner.removeAbort();
    return owner.closing = (async () => {
      try {
        if (!this.process.rpc.closed) {
          const result = await this.process.rpc.call<{viewerId: string; closed: boolean}>('liveClose', {viewerId: owner.id, sessionID: owner.sessionID}, 2000);
          if (result?.viewerId !== owner.id || result.closed !== true) throw new Error('live-closure-unproved');
        } else {await this.process.done; if (!this.process.proveClosed()) throw new Error('live-closure-unproved');}
      } catch (error) {
        // A simultaneous final source-owner release can retire the entire worker
        // before its scoped close reply. Process proof is stronger than that ACK.
        if (!this.process.rpc.closed) throw error;
        await this.process.done; if (!this.process.proveClosed()) throw error;
      }
      owner.proved = true; if (this.liveOwner === owner) this.liveOwner = undefined;
    })();
  }
}

/** One source process per current gate ticket. No children are created by construction. */
export class GuardedRingSourceFactory implements SourceFactory {
  readonly kind: 'physical' | 'synthetic';
  private options: { gate: SafetyGate; account: SignallingAccount; metrics: RunMetrics; sourceDiagnostic?: boolean };
  private active?: GuardedRingHandle;
  private opening = false;
  private quarantined = false;
  constructor(options: GuardedRingSourceFactory['options'] & { kind?: 'physical' | 'synthetic' }) {
    this.options = options; this.kind = options.kind ?? 'physical';
  }
  async acquire(request: Parameters<SourceFactory['acquire']>[0]): Promise<GuardedRingHandle> {
    const { gate, account, metrics } = this.options;
    gate.assertCurrentOpen(request.ticket, request.cameraId, request.purpose, this.kind);
    if (request.runId !== gate.permit?.runId || this.opening || this.active || this.quarantined || request.signal.aborted)
      throw new Error('guarded-source-unavailable');
    this.opening = true;
    const started = performance.now();
    let child: CaptureProcess | undefined;
    try {
      const data=account.refreshSelectedData?await account.refreshSelectedData({cameraId:request.cameraId,signal:request.signal}):account.selectedData;
      if(account.refreshSelectedData)metrics.observe('source_metadata_refresh',performance.now()-started);
      gate.assertCurrentOpen(request.ticket,request.cameraId,request.purpose,this.kind);
      if(request.signal.aborted||String(data.id)!==request.cameraId||data.settings?.live_view_disabled===true)throw new Error('ring-camera-privacy-denied');
      child = launchCaptureProcess(gate, request, this.kind);
      const process = child;
      process.rpc.handle('stage', body => {
        const value = body as { code: string; durationMs: number; reason?: string };
        const failure = ['recording_failure', 'live_failure', 'reconfigure_failure'].includes(value?.code);
        if ((!failure && !['sdk_open', 'answer', 'first_video', 'first_audio', 'stopping', 'live_cancelled'].includes(value?.code)) ||
            (failure ? !isMediaFailureReason(value.reason) : value.reason !== undefined) ||
            !Number.isFinite(value.durationMs) || value.durationMs < 0) throw new Error('invalid-source-stage');
        metrics.emit(`source.${value.code}`, { durationMs: value.durationMs, synthetic: this.kind === 'synthetic',
          ...(failure ? {reason: value.reason!} : {}) });
      });
      process.rpc.handle('signalling', async body => {
        gate.assertCurrentOpen(request.ticket, request.cameraId, request.purpose, this.kind);
        if ((body as { cameraId?: unknown })?.cameraId !== request.cameraId || request.signal.aborted) throw new Error('signalling-scope');
        return account.requestSignallingTicket({ cameraId: request.cameraId, signal: request.signal });
      });
      await process.ready;
      const diagnostic = this.options.sourceDiagnostic && request.ticket.id === 1 ? { runId: request.runId, ticketId: request.ticket.id } : undefined;
      const result = await process.rpc.call<{ firstVideoMs?: number; firstAudioMs?: number; sourceReadyMs: number }>('open', { data, isDoorbot: account.isDoorbot, diagnostic });
      gate.assertCurrentOpen(request.ticket, request.cameraId, request.purpose, this.kind);
      if (request.signal.aborted) throw new Error('source-cancelled');
      metrics.observe('source_acquisition', performance.now() - started);
      if (typeof result.firstVideoMs === 'number') metrics.observe('ring_first_video', result.firstVideoMs);
      if (typeof result.firstAudioMs === 'number') metrics.observe('ring_first_audio', result.firstAudioMs);
      const handle = new GuardedRingHandle(process, request.ticket.deadlineMs); this.active = handle;
      const originalClose = handle.close.bind(handle);
      handle.close = async () => { await originalClose(); if (this.active === handle) this.active = undefined; };
      return handle;
    } catch {
      if (child) {
        try { await child.close(); } catch { this.quarantined = true; }
        if (!child.proveClosed()) this.quarantined = true;
      }
      throw new Error('guarded-ring-acquisition-failed');
    } finally { this.opening = false; }
  }
  proveIdle(): boolean { return !this.opening && !this.active && !this.quarantined; }
  async sample(): Promise<unknown> {
    return this.active && !this.active.process.rpc.closed ? this.active.process.rpc.call('status', undefined, 2000).catch(() => undefined) : undefined;
  }
}

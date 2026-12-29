import type { CameraEvent } from './ring-events.ts';
import type { Clock } from './safety.ts';
import type { ConsumerHandle, SourceHandle } from './sessions.ts';
import { SessionDirector } from './sessions.ts';
import { RunMetrics } from './metrics.ts';
import type { RecordingChunk, RecordingSourceRequest } from './homekit.ts';

export type BoundedRecordingRequest = RecordingSourceRequest & {deadlineMs: number};
interface EventDestination {
  setMotion(active: boolean, eventId?: string): void;
  setDoorbell(eventId?: string): void;
}
interface EventOptions {
  cameraId: string; director: SessionDirector; destination: EventDestination;
  clock: Clock; metrics: RunMetrics;
  recordingAllowed: () => boolean;
  eventRecordingAllowed?: (event: CameraEvent) => boolean;
  mediaAllowed: () => boolean;
  prepareRecording?: (source: SourceHandle) => Promise<(() => Promise<void>) | void>;
  /** Physical qualification requires a new eligible Ring event before HDS can open media. */
  requireRecentEvent?: boolean;
  preparationMs?: number; motionMs?: number; recordingMs?: number;
}

interface Preparation {
  consumer: ConsumerHandle;
  task: Promise<(() => Promise<void>) | void>;
  adopted: boolean;
  cancelled: boolean;
  retirement?: Promise<void>;
}

/** Notification dispatch precedes media acquisition. Settings alone never call request(). */
export class EventCoordinator {
  #options: EventOptions;
  #seen = new Set<string>();
  #preparation: Preparation | undefined;
  #preparationTimer: unknown;
  #motionTimer: unknown;
  #closed = false;
  #eventCredit: { id: string; receivedAtMs: number; expiresAtMs: number } | undefined;
  #serial = 0;
  #recordings = new Map<AbortController, () => Promise<void>>();
  constructor(options: EventOptions) {
    for (const value of [options.preparationMs ?? 8_000, options.motionMs ?? 5_000, options.recordingMs ?? 30_000]) {
      if (!Number.isFinite(value) || value <= 0 || value > 120_000) throw new Error('invalid-event-limit');
    }
    this.#options = options;
  }
  accept(event: CameraEvent): void {
    const o = this.#options;
    if (this.#closed || event.cameraId !== o.cameraId) { o.metrics.emit('event.rejected', { reason: 'scope' }); return; }
    if (this.#seen.has(event.id)) { o.metrics.emit('event.rejected', { reason: 'duplicate' }); return; }
    if (this.#seen.size === 1024) { o.metrics.emit('event.rejected', { reason: 'run-event-budget' }); return; }
    this.#seen.add(event.id);
    o.metrics.emit('event.accepted', { id: event.id, kind: event.kind });
    try {
      if (event.kind === 'doorbell') o.destination.setDoorbell(event.id);
      else {
        o.destination.setMotion(true, event.id);
        o.clock.clearTimeout(this.#motionTimer);
        this.#motionTimer = o.clock.setTimeout(() => {
          try { o.destination.setMotion(false); } catch { o.metrics.emit('event.destination_failed'); }
        }, o.motionMs ?? 5_000);
      }
    } catch { o.metrics.emit('event.destination_failed'); return; }
    o.metrics.observe('event_to_hap_update', Math.max(0, o.clock.now() - event.receivedAtMs));
    o.metrics.emit('event.dispatched', { id: event.id, kind: event.kind });
    if (!o.recordingAllowed() || !o.mediaAllowed() || o.eventRecordingAllowed?.(event) === false || this.#preparation) return;
    this.#eventCredit = { id: event.id, receivedAtMs: event.receivedAtMs, expiresAtMs: o.clock.now() + (o.preparationMs ?? 8_000) };
    try {
      const consumer = o.director.request({ id: `event:${event.id}`, cameraId: o.cameraId,
        purpose: 'event', eventId: event.id, policyAllowed: true,
        expiresAtMs: o.clock.now() + (o.preparationMs ?? 8_000) });
      const preparation: Preparation = { consumer, task: Promise.resolve(), adopted: false, cancelled: false };
      this.#preparation = preparation;
      const expire = () => {
        if (preparation.adopted) return;
        if (this.#eventCredit?.id === event.id) this.#eventCredit = undefined;
        if (this.#preparation === preparation) this.#preparation = undefined;
        void this.retirePreparation(preparation).catch(() => o.metrics.emit('event.cleanup_failed'));
      };
      consumer.signal.addEventListener('abort', expire, { once: true });
      this.#preparationTimer = o.clock.setTimeout(expire, o.preparationMs ?? 8_000);
      preparation.task = consumer.ready.then(async source => {
        if (preparation.cancelled || consumer.signal.aborted || !o.recordingAllowed() || !o.mediaAllowed()) return;
        const cleanup = await o.prepareRecording?.(source);
        if (!cleanup) return;
        let closed: Promise<void> | undefined;
        return () => closed ??= Promise.resolve().then(cleanup);
      }, error => {
        if (preparation.adopted || preparation.cancelled) return;
        throw error;
      });
      void preparation.task.catch(() => {
        o.metrics.emit('event.capture_failed', { id: event.id });
        expire();
      });
    } catch { this.#eventCredit = undefined; o.metrics.emit('event.capture_denied', { id: event.id }); }
  }

  /** Called by actual HDS demand, never by recordingActive configuration. */
  async *record(request: RecordingSourceRequest,
    packets: (source: SourceHandle, request: BoundedRecordingRequest) => AsyncIterable<RecordingChunk>): AsyncGenerator<RecordingChunk> {
    const o = this.#options;
    if (this.#closed || request.signal.aborted || !o.recordingAllowed() || !o.mediaAllowed()) throw new Error('recording-denied');
    if (o.requireRecentEvent && (!this.#eventCredit || o.clock.now() >= this.#eventCredit.expiresAtMs)) {
      o.metrics.emit('recording.denied', { reason: 'fresh-ring-event-required' });
      throw new Error('fresh-ring-event-required');
    }
    const trigger = this.#eventCredit;
    // A single genuine event cannot be replayed by repeated controller requests.
    this.#eventCredit = undefined;
    // Start charging at demand, before acquisition or adoption can block.
    const deadlineMs = Math.min(request.deadlineMs ?? Infinity, o.clock.now() + (o.recordingMs ?? 30_000));
    const consumer = o.director.request({ id: `hds:${request.streamId}:${++this.#serial}`, cameraId: o.cameraId,
      purpose: 'recording', policyAllowed: true,
      expiresAtMs: deadlineMs });
    const observeSinceTrigger = (stage: string) => {
      if (!trigger) return;
      try { o.metrics.observe(stage, Math.max(0, o.clock.now() - trigger.receivedAtMs)); }
      catch { /* sample exhaustion must not affect recording ownership */ }
    };
    observeSinceTrigger('event_to_recording_request');
    const policyAbort = new AbortController();
    const signal = AbortSignal.any([request.signal, consumer.signal, policyAbort.signal]);
    const boundedRequest = { ...request, signal, deadlineMs };
    // Adopt before release: no intermediate zero-owner state and no second source.
    const preparation = this.#preparation;
    this.#preparation = undefined;
    if (preparation) preparation.adopted = true;
    o.clock.clearTimeout(this.#preparationTimer);
    let transferredToPackets = false;
    let released: Promise<void> | undefined;
    const release = () => {
      if (released) return released;
      let resolve!: () => void, reject!: (reason: unknown) => void;
      released = new Promise<void>((yes, no) => { resolve = yes; reject = no; });
      // Install the guard before release synchronously aborts this consumer.
      // No extra microtask may authorize an acquisition after revocation.
      const retirement = consumer.release();
      const pending = [retirement];
      if (preparation && !transferredToPackets) pending.push(preparation.task.then(cleanup => cleanup?.()));
      void Promise.all(pending).then(() => resolve(), reject);
      return released;
    };
    this.#recordings.set(policyAbort, release);
    const abort = () => { void release().catch(() => o.metrics.emit('recording.cleanup_failed')); };
    signal.addEventListener('abort', abort, { once: true });
    try {
      await preparation?.consumer.release();
      await preparation?.task;
      const source = await consumer.ready;
      if (signal.aborted) return;
      observeSinceTrigger('event_to_recording_source_ready');
      let firstFragment = true;
      o.metrics.emit('recording.source_ready', { audioActive: request.audioActive });
      for await (const packet of packets(source, boundedRequest)) {
        if (signal.aborted || !o.recordingAllowed() || !o.mediaAllowed()) return;
        transferredToPackets = true;
        if (packet.kind === 'fragment' && firstFragment) {
          firstFragment = false;
          // Local handoff of complete media. It is not an ACK or playback.
          observeSinceTrigger('event_to_first_fragment_handoff');
        }
        o.metrics.emit(`recording.${packet.kind}`, { bytes: packet.data.length });
        yield packet;
      }
    } finally {
      signal.removeEventListener('abort', abort);
      this.#recordings.delete(policyAbort);
      await release();
      // Once invoked, the packet producer owns its cleanup. Before invocation
      // the scoped preparation cleanup retires the branch we could not adopt.
      if (!transferredToPackets) await preparation?.task.then(cleanup => cleanup?.()).catch(() => o.metrics.emit('event.cleanup_failed'));
      o.metrics.emit('recording.released');
    }
  }

  /** Valid selection changes retire old staging but preserve the current HDS clip. */
  async cancelPreparation(): Promise<void> {
    this.#eventCredit = undefined;
    const preparation = this.#preparation; this.#preparation = undefined;
    this.#options.clock.clearTimeout(this.#preparationTimer);
    if (preparation) await this.retirePreparation(preparation);
  }

  /** Policy writers MUST call this in the same transaction as revocation. No polling, no media needed. */
  async policyChanged(forceRecordingReset = false): Promise<void> {
    const o = this.#options;
    if (!forceRecordingReset && o.recordingAllowed() && o.mediaAllowed()) return;
    this.#eventCredit = undefined;
    const recordings = [...this.#recordings];
    for (const [abort] of recordings) abort.abort();
    const preparation = this.#preparation; this.#preparation = undefined;
    o.clock.clearTimeout(this.#preparationTimer);
    // Privacy revocation applies to every owner; a recording-only change does
    // not stop an otherwise authorized live viewer. Pause remains latched.
    const pending = recordings.map(([, release]) => release());
    if (!o.mediaAllowed()) pending.push(o.director.pause());
    if (preparation) pending.push(this.retirePreparation(preparation));
    const results = await Promise.allSettled(pending);
    if (results.some(result => result.status === 'rejected')) throw new Error('policy-cleanup-unproved');
  }

  private retirePreparation(preparation: Preparation): Promise<void> {
    if (preparation.retirement) return preparation.retirement;
    // Mark before any await, including a source-ready continuation already
    // queued in this turn. A late prepare must return its scoped cleanup.
    preparation.cancelled = true;
    let released!: Promise<void>;
    preparation.retirement = Promise.resolve().then(async () => {
      const outcomes = await Promise.allSettled([
        released,
        preparation.task.then(cleanup => cleanup?.()),
      ]);
      if (outcomes.some(result => result.status === 'rejected')) throw new Error('event-cleanup-unproved');
    });
    // Release synchronously, after installing the reentrancy guard. Deferring
    // this call by one microtask would permit an already-queued source acquire.
    released = preparation.consumer.release();
    return preparation.retirement;
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#eventCredit = undefined;
    for (const abort of this.#recordings.keys()) abort.abort();
    const o = this.#options;
    o.clock.clearTimeout(this.#motionTimer); o.clock.clearTimeout(this.#preparationTimer);
    try { o.destination.setMotion(false); } catch { o.metrics.emit('event.destination_failed'); }
    const preparation = this.#preparation; this.#preparation = undefined;
    if (preparation) await this.retirePreparation(preparation);
    await o.director.shutdown();
  }
}

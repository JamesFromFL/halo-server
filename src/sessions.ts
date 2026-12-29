import {SafetyError, SafetyGate} from "./safety.ts";
import type {Clock, OpenTicket, ProviderKind, Purpose} from "./safety.ts";

export interface SourceHandle { readonly ended?: AbortSignal; close(): Promise<void>; proveClosed(): boolean | Promise<boolean> }
export interface SourceFactory {
  kind: ProviderKind;
  acquire(request: {runId: string; cameraId: string; purpose: Purpose; ticket: OpenTicket; signal: AbortSignal}): Promise<SourceHandle>;
  /** A rejected acquire must not be assumed to have cleaned up. */
  proveIdle(): boolean | Promise<boolean>;
}
export interface ConsumerRequest {
  id: string;
  cameraId: string;
  purpose: Purpose;
  expiresAtMs: number;
  eventId?: string;
  policyAllowed: boolean;
}
export interface ConsumerHandle { readonly id: string; readonly ready: Promise<SourceHandle>; readonly signal: AbortSignal; release(): Promise<void> }
export interface AuditEvent {
  atMs: number; code: string; consumers: number;
  ticketId?: number; ownerId?: string; purpose?: Purpose;
  purposes?: Purpose[]; deadlineMs?: number; durationMs?: number;
}
export interface DirectorOptions {
  gate: SafetyGate;
  provider: SourceFactory;
  clock?: Clock;
  audit?: (event: AuditEvent) => void;
  cleanupTimeoutMs?: number;
  maxAttempts?: number;
  retryDelayMs?: number;
  circuitCooldownMs?: number;
}
interface Owner {
  request: ConsumerRequest; handle: ConsumerHandle; timer: unknown;
  abort: AbortController;
  resolve(value: SourceHandle): void; reject(error: Error): void;
}
interface Attempt {
  ticket: OpenTicket; abort: AbortController; task: Promise<void>;
  handle?: SourceHandle; closing?: Promise<void>; timer: unknown;
}

/** Exactly one source and finite consumers. Construction and recording settings cannot acquire. */
export class SessionDirector {
  private gate: SafetyGate;
  private provider: SourceFactory;
  private clock: Clock;
  private audit: (event: AuditEvent) => void;
  private cleanupMs: number;
  private maxAttempts: number;
  private retryMs: number;
  private cooldownMs: number;
  private owners = new Map<string, Owner>();
  private usedIds = new Set<string>();
  private events = new Set<string>();
  private attempt: Attempt | null = null;
  private retryTimer: unknown;
  private attempts = 0;
  private episodeDeadline: number | null = null;
  private episodeTimer: unknown;
  private circuitUntil = 0;
  private closed = false;
  private quarantined = false;
  private unsubscribe: () => void;

  constructor(options: DirectorOptions) {
    this.gate = options.gate; this.provider = options.provider;
    this.clock = options.clock ?? options.gate.clock;
    if (this.clock !== options.gate.clock) throw new SafetyError("clock-mismatch");
    this.audit = options.audit ?? (() => {});
    this.cleanupMs = options.cleanupTimeoutMs ?? 3000;
    this.maxAttempts = options.maxAttempts ?? 2;
    this.retryMs = options.retryDelayMs ?? 100;
    this.cooldownMs = options.circuitCooldownMs ?? 1000;
    if (![this.cleanupMs, this.retryMs, this.cooldownMs].every(n => Number.isFinite(n) && n > 0)
        || !Number.isSafeInteger(this.maxAttempts) || this.maxAttempts < 1 || this.maxAttempts > 8)
      throw new SafetyError("invalid-director-limits");
    this.unsubscribe = this.gate.onPause(() => { void this.cancelAll("paused").catch(() => {}); });
  }
  private emit(code: string, detail: Partial<AuditEvent> = {}): void {
    const attempt = this.attempt;
    try { this.audit({atMs: this.clock.now(), code, consumers: this.owners.size,
      ...(attempt ? {ticketId: attempt.ticket.id, deadlineMs: Math.min(attempt.ticket.deadlineMs, this.episodeDeadline ?? Infinity),
        durationMs: Math.max(0, this.clock.now() - attempt.ticket.startedAtMs)} : {}),
      purposes: [...new Set([...this.owners.values()].map(owner => owner.request.purpose))], ...detail}); } catch { /* telemetry never grants authority */ }
  }
  request(request: ConsumerRequest): ConsumerHandle {
    if (this.closed) throw new SafetyError("closed");
    if (this.quarantined) throw new SafetyError("cleanup-unproved");
    if (this.attempt?.abort.signal.aborted) throw new SafetyError("source-closing");
    if (this.clock.now() < this.circuitUntil) throw new SafetyError("circuit-open");
    if (request.policyAllowed !== true) throw new SafetyError("policy-denied");
    this.gate.assertAllowed(request.cameraId, request.purpose, this.provider.kind);
    if (typeof request.id !== "string" || !request.id || !Number.isFinite(request.expiresAtMs) || request.expiresAtMs <= this.clock.now())
      throw new SafetyError("invalid-consumer");
    if (request.purpose === "event" && !request.eventId) throw new SafetyError("event-id-required");
    if (this.usedIds.has(request.id)) throw new SafetyError("duplicate-consumer");
    if (request.eventId && this.events.has(request.eventId)) throw new SafetyError("duplicate-event");
    if (this.usedIds.size >= 1024 || this.events.size >= 1024) throw new SafetyError("identity-capacity");
    const bounded = {...request, expiresAtMs: Math.min(request.expiresAtMs, this.gate.permit!.expiresAtMs)};
    let resolve!: (handle: SourceHandle) => void;
    let reject!: (error: Error) => void;
    const ready = new Promise<SourceHandle>((yes, no) => { resolve = yes; reject = no; });
    void ready.catch(() => {});
    const abort = new AbortController();
    const handle: ConsumerHandle = Object.freeze({id: request.id, ready, signal: abort.signal, release: () => this.release(request.id)});
    const owner: Owner = {request: bounded, handle, resolve, reject, abort, timer: undefined};
    owner.timer = this.clock.setTimeout(() => { void this.removeOwner(request.id, "consumer-expired").catch(() => {}); },
      bounded.expiresAtMs - this.clock.now());
    this.usedIds.add(request.id);
    if (request.eventId) this.events.add(request.eventId);
    this.owners.set(request.id, owner);
    if (this.owners.size === 1 && !this.attempt && this.retryTimer === undefined) {
      this.attempts = 0;
      this.episodeDeadline = Math.min(this.gate.permit!.expiresAtMs, this.clock.now() + this.gate.permit!.hardMaxSessionMs);
      this.clock.clearTimeout(this.episodeTimer);
      this.episodeTimer = this.clock.setTimeout(() => { void this.cancelAll("source-budget-expired").catch(() => {}); },
        this.episodeDeadline - this.clock.now());
    }
    this.emit("consumer-admitted", {ownerId: request.id, purpose: request.purpose, deadlineMs: bounded.expiresAtMs});
    if (this.attempt?.handle && !this.attempt.abort.signal.aborted) resolve(this.attempt.handle);
    else this.ensureSource();
    return handle;
  }
  private ensureSource(): void {
    if (this.attempt || this.retryTimer !== undefined || !this.owners.size || this.closed || this.quarantined) return;
    const owner = this.owners.values().next().value!;
    let ticket: OpenTicket;
    try { ticket = this.gate.beginOpen(owner.request.cameraId, owner.request.purpose, this.provider.kind); }
    catch (error) { this.rejectOwners(error instanceof SafetyError ? error.code : "admission-failed"); return; }
    const attempt: Attempt = {ticket, abort: new AbortController(), task: Promise.resolve(), timer: undefined};
    this.attempt = attempt;
    this.attempts++;
    attempt.timer = this.clock.setTimeout(() => { void this.cancelAll("source-budget-expired").catch(() => {}); },
      ticket.deadlineMs - this.clock.now());
    this.emit("source-opening");
    // The microtask boundary allows cancellation before the factory has any side effect.
    attempt.task = Promise.resolve().then(async () => {
      if (attempt.abort.signal.aborted) { this.finishAttempt(attempt); return; }
      try {
        const p = this.gate.permit!;
        this.gate.assertCurrentOpen(ticket, p.cameraId, owner.request.purpose, this.provider.kind);
        const handle = await this.provider.acquire({runId: p.runId, cameraId: p.cameraId, purpose: owner.request.purpose, ticket, signal: attempt.abort.signal});
        if (!handle || typeof handle.close !== "function" || typeof handle.proveClosed !== "function")
          throw new SafetyError("invalid-source-handle");
        attempt.handle = handle;
        if (handle.ended) {
          const ended = () => {
            if (this.attempt === attempt && !attempt.abort.signal.aborted) {
              // A source that ended without its owner cancelling cannot be
              // reopened immediately by fresh controller demand. This latches
              // before owner abort callbacks run, and never schedules a retry.
              this.circuitUntil = Math.max(this.circuitUntil, this.clock.now() + this.cooldownMs);
              this.emit('circuit-open');
              void this.cancelAll('source-ended').catch(() => this.quarantine());
            }
          };
          handle.ended.addEventListener('abort', ended, { once: true });
          if (handle.ended.aborted) ended();
        }
      } catch {
        try {
          if (!await this.bounded(Promise.resolve().then(() => this.provider.proveIdle())))
            throw new SafetyError("closure-not-proved");
          this.finishAttempt(attempt);
        } catch { this.quarantine(); return; }
        if (!attempt.abort.signal.aborted) this.retryOrFail();
        return;
      }
      if (attempt.abort.signal.aborted || !this.owners.size || this.closed || this.quarantined
          || this.gate.refreshPause() || this.clock.now() >= ticket.deadlineMs
          || this.episodeDeadline !== null && this.clock.now() >= this.episodeDeadline) {
        await this.retire(attempt); return;
      }
      this.emit("source-ready");
      for (const owner of this.owners.values()) owner.resolve(attempt.handle);
    });
    void attempt.task.catch(() => { this.quarantine(); });
  }
  private retryOrFail(): void {
    if (!this.owners.size || this.closed || this.quarantined) return;
    if (this.attempts >= this.maxAttempts) {
      this.circuitUntil = this.clock.now() + this.cooldownMs;
      this.rejectOwners("source-start-failed"); this.emit("circuit-open"); return;
    }
    const delay = Math.min(this.retryMs * 2 ** (this.attempts - 1), 2000);
    this.retryTimer = this.clock.setTimeout(() => { this.retryTimer = undefined; this.ensureSource(); }, delay);
    this.emit("retry-scheduled");
  }
  private finishAttempt(attempt: Attempt): void {
    this.clock.clearTimeout(attempt.timer);
    this.gate.finishOpen(attempt.ticket, true);
    if (this.attempt === attempt) this.attempt = null;
    this.emit("source-closed", {ticketId: attempt.ticket.id, deadlineMs: attempt.ticket.deadlineMs,
      durationMs: Math.max(0, this.clock.now() - attempt.ticket.startedAtMs)});
  }
  private quarantine(): void {
    this.quarantined = true;
    this.rejectOwners("cleanup-unproved");
    this.emit("cleanup-unproved");
  }
  private bounded<T>(operation: Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const timer = this.clock.setTimeout(() => reject(new SafetyError("cleanup-timeout")), this.cleanupMs);
      operation.then(value => { this.clock.clearTimeout(timer); resolve(value); },
        error => { this.clock.clearTimeout(timer); reject(error); });
    });
  }
  private retire(attempt: Attempt): Promise<void> {
    if (attempt.closing) return attempt.closing;
    attempt.abort.abort();
    attempt.closing = (async () => {
      try {
        await this.bounded(Promise.resolve().then(() => attempt.handle!.close()));
        if (!await this.bounded(Promise.resolve().then(() => attempt.handle!.proveClosed())))
          throw new SafetyError("closure-not-proved");
        this.finishAttempt(attempt);
      } catch (error) { this.quarantine(); throw error; }
    })();
    void attempt.closing.catch(() => {});
    return attempt.closing;
  }
  private rejectOwners(code: string): void {
    for (const owner of this.owners.values()) {
      this.clock.clearTimeout(owner.timer); owner.abort.abort(); owner.reject(new SafetyError(code));
      this.emit(code, {ownerId: owner.request.id, purpose: owner.request.purpose, deadlineMs: owner.request.expiresAtMs});
    }
    this.owners.clear();
    this.clock.clearTimeout(this.episodeTimer); this.episodeTimer = undefined;
    if (this.retryTimer !== undefined) this.clock.clearTimeout(this.retryTimer);
    this.retryTimer = undefined;
  }
  private async stopSource(): Promise<void> {
    const attempt = this.attempt;
    if (!attempt) return;
    attempt.abort.abort();
    if (attempt.handle) await this.retire(attempt);
    else {
      try { await this.bounded(attempt.task); }
      catch (error) { this.quarantine(); throw error; }
      if (this.quarantined) throw new SafetyError("cleanup-unproved");
    }
  }
  private async removeOwner(id: string, reason: string): Promise<void> {
    const owner = this.owners.get(id);
    if (owner) {
      this.owners.delete(id); this.clock.clearTimeout(owner.timer); owner.abort.abort(); owner.reject(new SafetyError(reason));
      this.emit(reason, {ownerId: id, purpose: owner.request.purpose, deadlineMs: owner.request.expiresAtMs});
    }
    if (!this.owners.size) {
      this.clock.clearTimeout(this.episodeTimer); this.episodeTimer = undefined;
      if (this.retryTimer !== undefined) this.clock.clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
      await this.stopSource();
      this.attempts = 0;
    }
  }
  release(id: string): Promise<void> { return this.removeOwner(id, "consumer-released"); }
  private async cancelAll(reason: string): Promise<void> { this.rejectOwners(reason); await this.stopSource(); }
  async pause(): Promise<void> {
    const results = await Promise.allSettled([this.gate.pause(), this.cancelAll("paused")]);
    const failed = results.find(result => result.status === "rejected");
    if (failed?.status === "rejected") throw failed.reason;
  }
  refreshSafety(): void { this.gate.refreshPause(); }
  async shutdown(): Promise<void> {
    this.closed = true; this.unsubscribe(); await this.cancelAll("closed");
  }
  status() {
    return {state: this.quarantined ? "cleanup-unproved" : this.closed ? "closed" : this.attempt
      ? this.attempt.abort.signal.aborted ? "closing" : this.attempt.handle ? "available" : "opening"
      : this.clock.now() < this.circuitUntil ? "circuit-open" : this.retryTimer !== undefined ? "backoff" : "idle",
      consumers: this.owners.size, sourceOwned: this.gate.status().sourceOwned,
      attempts: this.attempts, circuitUntilMs: this.circuitUntil};
  }
}

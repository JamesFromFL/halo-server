export type Purpose = "event" | "viewer" | "recording" | "diagnostic";
export type ProviderKind = "synthetic" | "physical";
export interface Clock {
  now(): number;
  setTimeout(callback: () => void, delayMs: number): unknown;
  clearTimeout(token: unknown): void;
}
export const systemClock: Clock = {
  now: () => performance.now(),
  setTimeout: (callback, delay) => setTimeout(callback, delay),
  clearTimeout: token => clearTimeout(token as ReturnType<typeof setTimeout>),
};
export interface CameraPermit {
  runId: string;
  cameraId: string;
  expiresAtMs: number;
  hardMaxSessionMs: number;
  maxOpens: number;
  totalCaptureMs: number;
}
export interface PauseStore {
  read(): boolean;
  write(paused: boolean): void | Promise<void>;
}
export class SafetyError extends Error {
  readonly code: string;
  constructor(code: string) { super(code); this.name = "SafetyError"; this.code = code; }
}
export interface OpenTicket { readonly id: number; readonly startedAtMs: number; readonly deadlineMs: number }
export interface SafetyOptions {
  clock?: Clock;
  permit?: CameraPermit;
  mode?: "offline" | "approved-physical";
  pauseStore?: PauseStore;
  /** Synchronous, deny-only admission for a new source, never an ownership check. */
  beforeOpen?: (purpose: Purpose) => void;
}
const purposes = new Set<Purpose>(["event", "viewer", "recording", "diagnostic"]);

/** In-memory ownership only; a provider must honestly classify itself and prove retirement. */
export class SafetyGate {
  readonly clock: Clock;
  readonly permit: Readonly<CameraPermit> | undefined;
  readonly mode: "offline" | "approved-physical";
  private store: PauseStore | undefined;
  private paused = false;
  private listeners = new Set<() => void>();
  private ticket: OpenTicket | null = null;
  private ticketPurpose: Purpose | undefined;
  private ticketKind: ProviderKind | undefined;
  private opens = 0;
  private capturedMs = 0;
  private readonly beforeOpen?: (purpose: Purpose) => void;
  private opening = false;
  constructor(options: SafetyOptions = {}) {
    this.clock = options.clock ?? systemClock;
    this.mode = options.mode ?? "offline";
    if (this.mode !== "offline" && this.mode !== "approved-physical") throw new SafetyError("invalid-mode");
    this.store = options.pauseStore;
    if (options.beforeOpen !== undefined && typeof options.beforeOpen !== 'function') throw new SafetyError('invalid-open-admission');
    this.beforeOpen = options.beforeOpen;
    if (options.permit) {
      const p = options.permit;
      if (typeof p.runId !== "string" || !p.runId || typeof p.cameraId !== "string" || !p.cameraId || !Number.isFinite(p.expiresAtMs)
          || !Number.isFinite(p.hardMaxSessionMs) || p.hardMaxSessionMs <= 0
          || !Number.isSafeInteger(p.maxOpens) || p.maxOpens < 1
          || !Number.isFinite(p.totalCaptureMs) || p.totalCaptureMs <= 0) throw new SafetyError("invalid-permit");
      this.permit = Object.freeze({...p});
    }
    this.refreshPause();
  }
  onPause(listener: () => void): () => void { this.listeners.add(listener); return () => this.listeners.delete(listener); }
  private latchPause(): void {
    if (this.paused) return;
    this.paused = true;
    for (const listener of this.listeners) { try { listener(); } catch { /* pause remains latched */ } }
  }
  /** Call from a persistent pause watcher; read failures are deny-only. */
  refreshPause(): boolean {
    try {
      if (this.store && this.store.read() !== false) this.latchPause();
    } catch { this.latchPause(); }
    return this.paused;
  }
  async pause(): Promise<void> { this.latchPause(); await this.store?.write(true); }
  /** Only an explicit owner action should invoke this; reconnects never do. */
  async resume(): Promise<void> {
    await this.store?.write(false);
    if (this.store && this.store.read() !== false) throw new SafetyError("pause-persistence-failed");
    this.paused = false;
  }
  assertAllowed(cameraId: string, purpose: Purpose, kind: ProviderKind): void {
    if (kind !== "synthetic" && kind !== "physical") throw new SafetyError("invalid-provider");
    if (kind === "physical" && this.mode !== "approved-physical") throw new SafetyError("physical-access-denied");
    if (this.refreshPause()) throw new SafetyError("paused");
    const p = this.permit;
    if (!p) throw new SafetyError("permit-required");
    if (cameraId !== p.cameraId) throw new SafetyError("camera-not-permitted");
    if (!purposes.has(purpose)) throw new SafetyError("invalid-purpose");
    if (this.clock.now() >= p.expiresAtMs) throw new SafetyError("permit-expired");
    if (this.usedCaptureMs >= p.totalCaptureMs) throw new SafetyError("capture-budget-exhausted");
  }
  beginOpen(cameraId: string, purpose: Purpose, kind: ProviderKind): OpenTicket {
    this.assertAllowed(cameraId, purpose, kind);
    if (this.ticket || this.opening) throw new SafetyError("source-already-owned");
    const p = this.permit!;
    if (this.opens >= p.maxOpens) throw new SafetyError("open-budget-exhausted");
    this.opening = true;
    try {
      // All independent guards precede the phase credit. Recheck after the hook
      // so a synchronous pause or elapsed deadline cannot grant a stale ticket.
      this.beforeOpen?.(purpose);
      this.assertAllowed(cameraId, purpose, kind);
      const startedAtMs = this.clock.now();
      const deadlineMs = Math.min(p.expiresAtMs, startedAtMs + p.hardMaxSessionMs,
        startedAtMs + p.totalCaptureMs - this.capturedMs);
      if (deadlineMs <= startedAtMs) throw new SafetyError("capture-budget-exhausted");
      this.ticket = Object.freeze({id: ++this.opens, startedAtMs, deadlineMs});
      this.ticketPurpose = purpose; this.ticketKind = kind;
      return this.ticket;
    } finally {this.opening = false;}
  }
  assertCurrentOpen(ticket: OpenTicket, cameraId: string, purpose: Purpose, kind: ProviderKind): void {
    if (this.ticket !== ticket) throw new SafetyError("source-ticket-not-current");
    if (purpose !== this.ticketPurpose || kind !== this.ticketKind) throw new SafetyError("source-ticket-scope-mismatch");
    this.assertAllowed(cameraId, purpose, kind);
    if (this.clock.now() >= ticket.deadlineMs) throw new SafetyError("source-ticket-expired");
  }
  finishOpen(ticket: OpenTicket, closureProved: boolean): void {
    if (this.ticket !== ticket || closureProved !== true) throw new SafetyError("closure-not-proved");
    this.capturedMs += Math.max(0, this.clock.now() - ticket.startedAtMs);
    this.ticket = null; this.ticketPurpose = undefined; this.ticketKind = undefined;
  }
  get usedCaptureMs(): number {
    return this.capturedMs + (this.ticket ? Math.max(0, this.clock.now() - this.ticket.startedAtMs) : 0);
  }
  status() {
    return {mode: this.mode, paused: this.paused, opens: this.opens,
      usedCaptureMs: this.usedCaptureMs, sourceOwned: this.ticket !== null};
  }
}

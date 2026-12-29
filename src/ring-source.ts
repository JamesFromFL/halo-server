import type {StreamingSession} from "ring-client-api/streaming/streaming-session";
import {SafetyError, SafetyGate} from "./safety.ts";
import type {Clock} from "./safety.ts";
import type {SourceFactory, SourceHandle} from "./sessions.ts";

/** Public SDK surface only; importing this module never constructs an account or opens a peer. */
export type RingMediaSession = Pick<StreamingSession,
  "onCallEnded" | "onVideoRtp" | "onAudioRtp" | "stop" | "isUsingOpus" | "requestKeyFrame" | "sendAudioPacket">;
export interface SelectedRingCamera {
  readonly id: number;
  startLiveCall(): Promise<RingMediaSession>;
}
export interface RingSourceHandle extends SourceHandle { readonly session: RingMediaSession }
export interface RingSourceOptions {
  gate: SafetyGate;
  camera: SelectedRingCamera;
  /**
   * Trusted integration boundary: independently prove the supervised peer and all its local
   * transport resources have retired. SDK stop()/onCallEnded alone are NOT this proof.
   * No stock witness is supplied by this offline prototype. It does not prove cloud acknowledgement.
   */
  proveTransportClosed?: (session: RingMediaSession) => boolean | Promise<boolean>;
  cleanupTimeoutMs?: number;
}
type AcquireRequest = Parameters<SourceFactory["acquire"]>[0];
interface Attempt {
  canceled: boolean;
  handle?: GuardedRingHandle;
  dispose(): void;
  pendingCleanupTimer?: unknown;
}

function bounded<T>(clock: Clock, timeoutMs: number, operation: Promise<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = clock.setTimeout(() => reject(new SafetyError("ring-cleanup-timeout")), timeoutMs);
    operation.then(value => { clock.clearTimeout(timer); resolve(value); },
      error => { clock.clearTimeout(timer); reject(error); });
  });
}

class GuardedRingHandle implements RingSourceHandle {
  readonly session: RingMediaSession;
  private callEnded = false;
  private lifecycleFailed = false;
  private closed = false;
  private closing?: Promise<void>;
  private endedPromise: Promise<void>;
  private subscription?: {unsubscribe(): void};
  private clock: Clock;
  private timeoutMs: number;
  private witness: NonNullable<RingSourceOptions["proveTransportClosed"]>;
  private retired: (proved: boolean) => void;
  constructor(session: RingMediaSession, options: {
    clock: Clock; timeoutMs: number; witness: NonNullable<RingSourceOptions["proveTransportClosed"]>;
    retired(proved: boolean): void;
  }) {
    this.session = session; this.clock = options.clock; this.timeoutMs = options.timeoutMs;
    this.witness = options.witness; this.retired = options.retired;
    let ended!: () => void;
    let failed!: (error: Error) => void;
    this.endedPromise = new Promise<void>((resolve, reject) => { ended = resolve; failed = reject; });
    void this.endedPromise.catch(() => {});
    const lifecycleFailure = () => {
      this.lifecycleFailed = true; failed(new SafetyError("ring-lifecycle-unproved"));
    };
    try {
      this.subscription = session.onCallEnded.subscribe({
        next: () => { this.callEnded = true; ended(); },
        error: lifecycleFailure,
        complete: () => { if (!this.callEnded) lifecycleFailure(); },
      });
    } catch { lifecycleFailure(); }
  }
  get alreadyEnded(): boolean { return this.callEnded || this.lifecycleFailed; }
  close(): Promise<void> {
    if (this.closing) return this.closing;
    // Install the promise before invoking any SDK callback, so reentrant closes are idempotent.
    this.closing = bounded(this.clock, this.timeoutMs, Promise.resolve().then(async () => {
      // Public Ring stop emits onCallEnded BEFORE finishing its own cleanup. Awaiting the
      // event after stop has returned handles that ordering but is still not a socket proof.
      this.session.stop();
      await this.endedPromise;
      if (this.lifecycleFailed || await this.witness(this.session) !== true)
        throw new SafetyError("ring-transport-closure-unproved");
    })).then(() => {
      this.closed = true;
      this.subscription?.unsubscribe();
      this.retired(true);
    }, () => {
      this.subscription?.unsubscribe();
      this.retired(false);
      throw new SafetyError("ring-closure-unproved");
    });
    void this.closing.catch(() => {});
    return this.closing;
  }
  proveClosed(): boolean { return this.closed; }
}

/**
 * Connection-acquisition contract, not media negotiation qualification. The caller injects one
 * exact camera and the SAME gate as its SessionDirector. No discovery, credentials, retries,
 * or connection side effects happen during construction. An uncertain cleanup is sticky.
 */
export class RingSourceFactory implements SourceFactory {
  readonly kind = "physical" as const;
  private gate: SafetyGate;
  private camera: SelectedRingCamera;
  private cameraId: string;
  private witness: RingSourceOptions["proveTransportClosed"];
  private cleanupMs: number;
  private attempt: Attempt | null = null;
  private quarantined = false;
  constructor(options: RingSourceOptions) {
    this.gate = options.gate; this.camera = options.camera;
    if (!Number.isSafeInteger(this.camera.id) || this.camera.id <= 0 || typeof this.camera.startLiveCall !== "function")
      throw new SafetyError("ring-invalid-selected-camera");
    this.cameraId = String(this.camera.id);
    this.witness = options.proveTransportClosed;
    if (this.witness !== undefined && typeof this.witness !== "function")
      throw new SafetyError("ring-invalid-closure-witness");
    this.cleanupMs = options.cleanupTimeoutMs ?? 3000;
    if (!Number.isFinite(this.cleanupMs) || this.cleanupMs <= 0 || this.cleanupMs > 3000)
      throw new SafetyError("ring-invalid-cleanup-limit");
  }
  private guard(request: AcquireRequest): void {
    if (this.quarantined) throw new SafetyError("ring-cleanup-unproved");
    if (this.attempt) throw new SafetyError("ring-source-already-owned");
    if (request.runId !== this.gate.permit?.runId) throw new SafetyError("ring-run-not-permitted");
    if (request.cameraId !== this.cameraId || String(this.camera.id) !== this.cameraId)
      throw new SafetyError("ring-selected-camera-mismatch");
    if (request.signal.aborted) throw new SafetyError("ring-acquisition-canceled");
    this.gate.assertCurrentOpen(request.ticket, request.cameraId, request.purpose, this.kind);
    if (!this.witness) {
      this.quarantined = true;
      throw new SafetyError("ring-closure-witness-required");
    }
  }
  async acquire(request: AcquireRequest): Promise<RingSourceHandle> {
    this.guard(request);
    const attempt: Attempt = {canceled: false, dispose() {}};
    this.attempt = attempt;
    let deadlineTimer: unknown;
    let unsubscribePause = () => {};
    const cancel = () => {
      if (attempt.canceled) return;
      attempt.canceled = true;
      if (attempt.handle) { void attempt.handle.close().catch(() => {}); return; }
      // startLiveCall has no abort API. Keep ownership while waiting and retire any late result.
      // Unknown setup after this deadline is quarantined; it must never trigger a replacement.
      attempt.pendingCleanupTimer = this.gate.clock.setTimeout(() => {
        this.quarantined = true; attempt.dispose();
      }, this.cleanupMs);
    };
    attempt.dispose = () => {
      this.gate.clock.clearTimeout(deadlineTimer);
      this.gate.clock.clearTimeout(attempt.pendingCleanupTimer);
      request.signal.removeEventListener("abort", cancel);
      unsubscribePause();
    };
    request.signal.addEventListener("abort", cancel, {once: true});
    unsubscribePause = this.gate.onPause(cancel);
    deadlineTimer = this.gate.clock.setTimeout(cancel, request.ticket.deadlineMs - this.gate.clock.now());
    let session: RingMediaSession;
    let invoked = false;
    try {
      // Repeat the authority check at the last synchronous boundary before the SDK side effect.
      this.gate.assertCurrentOpen(request.ticket, request.cameraId, request.purpose, this.kind);
      if (request.signal.aborted || attempt.canceled) throw new SafetyError("ring-acquisition-canceled");
      invoked = true;
      session = await this.camera.startLiveCall();
    } catch {
      attempt.dispose();
      if (invoked) this.quarantined = true; // A rejected SDK setup has no public cleanup witness.
      else this.attempt = null;
      throw new SafetyError(invoked ? "ring-acquisition-unproved" : "ring-acquisition-canceled");
    }
    this.gate.clock.clearTimeout(attempt.pendingCleanupTimer);
    // Invalid SDK handles still require a best-effort stop, but cannot prove retirement.
    if (!session || typeof session.stop !== "function" || typeof session.onCallEnded?.subscribe !== "function") {
      try { session?.stop?.(); } catch { /* uncertainty remains quarantined */ }
      this.quarantined = true; attempt.dispose();
      throw new SafetyError("ring-invalid-session");
    }
    const handle = new GuardedRingHandle(session, {
      clock: this.gate.clock, timeoutMs: this.cleanupMs, witness: this.witness!,
      retired: proved => {
        attempt.dispose();
        if (proved) { if (this.attempt === attempt) this.attempt = null; }
        else this.quarantined = true;
      },
    });
    attempt.handle = handle;
    let invalid = attempt.canceled || request.signal.aborted || this.quarantined || handle.alreadyEnded;
    try { this.gate.assertCurrentOpen(request.ticket, request.cameraId, request.purpose, this.kind); }
    catch { invalid = true; }
    if (invalid) {
      await handle.close();
      throw new SafetyError("ring-acquisition-canceled");
    }
    return handle;
  }
  proveIdle(): boolean { return !this.quarantined && this.attempt === null; }
}

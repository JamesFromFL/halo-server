import {systemClock} from './safety.ts';
import type {Clock, Purpose} from './safety.ts';

export const qualificationPhases = ['live', 'motion', 'combined'] as const;
export type QualificationPhase = typeof qualificationPhases[number];
export type QualificationRevocation = 'expired' | 'disarmed' | 'stopped' | 'clock-unavailable';
export interface QualificationSnapshot {
  state: 'idle' | 'armed' | 'stopped';
  armsUsed: number;
  remainingArms: number;
  remainingMs: number;
  phase?: QualificationPhase;
  armedAtMs?: number;
  expiresAtMs?: number;
  sourceOpensUsed?: number;
  remainingSourceOpens?: number;
  lastRevocation?: QualificationRevocation;
}
interface ActivePhase {id: number; phase: QualificationPhase; armedAtMs: number; expiresAtMs: number; sourceAdmitted: boolean}

/**
 * Explicit, short physical-test phases. This gate never acquires media or renews
 * itself. Source ownership/open budgets and actual motion-event admission remain
 * independently mandatory in the director and event coordinator.
 */
export class QualificationControl {
  private readonly clock: Clock;
  private readonly phases: ReadonlySet<QualificationPhase>;
  private readonly listeners = new Set<(reason: QualificationRevocation) => void>();
  private active?: ActivePhase;
  private timer?: unknown;
  private arms = 0;
  private stopped = false;
  private revoking = false;
  private lastNow?: number;
  private lastRevocation?: QualificationRevocation;

  constructor(options: {clock?: Clock; onRevoked?: (reason: QualificationRevocation) => void;
    allowedPhases?: readonly QualificationPhase[]} = {}) {
    this.clock = options.clock ?? systemClock;
    this.phases = new Set(options.allowedPhases ?? qualificationPhases);
    if (options.onRevoked) this.listeners.add(options.onRevoked);
    this.readNow();
  }

  onRevoked(listener: (reason: QualificationRevocation) => void): () => void {
    this.listeners.add(listener);
    return () => {this.listeners.delete(listener);};
  }

  arm(phase: QualificationPhase, durationMs: number): void {
    const now = this.refresh();
    if (this.stopped || now === undefined) throw new Error('qualification-stopped');
    if (this.active || this.revoking) throw new Error('qualification-already-armed');
    if (!qualificationPhases.includes(phase)
        || !Number.isSafeInteger(durationMs) || durationMs <= 0 || durationMs > 90000)
      throw new Error('qualification-phase-invalid');
    if (!this.phases.has(phase)) throw new Error('qualification-phase-outside-grant');
    if (this.arms >= 3) throw new Error('qualification-arm-budget-exhausted');
    const expiresAtMs = now + durationMs;
    if (!Number.isFinite(expiresAtMs) || expiresAtMs <= now) throw new Error('qualification-phase-invalid');
    const active = {id: ++this.arms, phase, armedAtMs: now, expiresAtMs, sourceAdmitted: false};
    this.active = active;
    try {this.schedule(active, durationMs);}
    catch {this.revoke('clock-unavailable', true); throw new Error('qualification-stopped');}
  }

  allowed(purpose: Purpose): boolean {
    this.refresh();
    if (!this.active || this.stopped || this.revoking) return false;
    return purpose === 'viewer' ? this.active.phase !== 'motion'
      : purpose === 'event' || purpose === 'recording' ? this.active.phase !== 'live' : false;
  }

  /**
   * Spend this explicit phase's sole source-open admission. A failed or closed
   * source never refunds it. Existing consumers may still share/check the same
   * source through allowed(); they must not call this method again.
   */
  admitSource(purpose: Purpose): void {
    if (!this.allowed(purpose)) throw new Error('qualification-purpose-not-armed');
    const active = this.active!;
    if (active.sourceAdmitted) throw new Error('qualification-phase-source-budget-exhausted');
    active.sourceAdmitted = true;
  }

  disarm(): void {
    this.refresh();
    if (this.active) this.revoke('disarmed', false);
  }

  stop(): void {
    if (!this.stopped) this.revoke('stopped', true);
  }

  snapshot(): Readonly<QualificationSnapshot> {
    const now = this.refresh(), active = this.active;
    return Object.freeze({state: this.stopped ? 'stopped' : active ? 'armed' : 'idle',
      armsUsed: this.arms, remainingArms: this.stopped ? 0 : 3 - this.arms,
      remainingMs: active && now !== undefined ? Math.max(0, active.expiresAtMs - now) : 0,
      ...(active ? {phase: active.phase, armedAtMs: active.armedAtMs, expiresAtMs: active.expiresAtMs,
        sourceOpensUsed: active.sourceAdmitted ? 1 : 0, remainingSourceOpens: active.sourceAdmitted ? 0 : 1} : {}),
      ...(this.lastRevocation ? {lastRevocation: this.lastRevocation} : {})});
  }

  private readNow(): number | undefined {
    let now: number;
    try {now = this.clock.now();} catch {this.revoke('clock-unavailable', true); return;}
    if (!Number.isFinite(now) || now < 0 || this.lastNow !== undefined && now < this.lastNow) {
      this.revoke('clock-unavailable', true); return;
    }
    this.lastNow = now; return now;
  }

  private refresh(): number | undefined {
    if (this.stopped) return;
    const now = this.readNow();
    if (now !== undefined && this.active && now >= this.active.expiresAtMs) this.revoke('expired', false);
    return now;
  }

  private schedule(active: ActivePhase, delayMs: number): void {
    this.timer = this.clock.setTimeout(() => {
      if (this.active !== active || this.stopped) return;
      this.timer = undefined;
      const now = this.refresh();
      // A timer may fire early after millisecond rounding. Never extend the
      // original deadline; retain an independent timer for its remaining time.
      if (this.active === active && now !== undefined) {
        try {this.schedule(active, Math.max(1, active.expiresAtMs - now));}
        catch {this.revoke('clock-unavailable', true);}
      }
    }, delayMs);
  }

  private revoke(reason: QualificationRevocation, stop: boolean): void {
    if (this.stopped) return;
    const active = this.active; this.active = undefined;
    this.stopped = stop; this.lastRevocation = reason;
    const timer = this.timer; this.timer = undefined;
    if (timer !== undefined) {try {this.clock.clearTimeout(timer);} catch { /* stale callbacks cannot restore a phase */ }}
    if (!active && !stop) return;
    // State is deny-only before listeners synchronously abort active work. A
    // listener cannot rearm this gate during revocation or undo irreversible stop.
    const previous = this.revoking; this.revoking = true;
    try {for (const listener of [...this.listeners]) {try {listener(reason);} catch { /* access remains revoked */ }}}
    finally {this.revoking = previous;}
  }
}

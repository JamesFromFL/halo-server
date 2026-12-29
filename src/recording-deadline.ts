// The existing 1.5 s FFmpeg drain plus 2.5 s for handoff, HDS ACK and teardown.
// A reservation is not an extension: a shorter source ticket always wins.
export const finishReserveMs = 4000;

/** performance.now() is process-relative. The Linux capture guard and worker
 * share the same monotonic hrtime clock, even across a delayed RPC. */
export function recordingDeadline(deadlineMs: number): string {
  const now = process.hrtime.bigint();
  const remaining = deadlineMs - performance.now();
  if (!Number.isFinite(remaining) || remaining <= finishReserveMs || remaining > 120_000)
    throw new Error('recording-budget-exhausted');
  return String(now + BigInt(Math.floor(remaining * 1e6)));
}

export function encoderTimeLeft(deadlineNs: string, now = process.hrtime.bigint()): number {
  if (typeof deadlineNs !== 'string' || !/^\d{1,30}$/.test(deadlineNs)) throw new Error('invalid-recording-deadline');
  const ms = Math.floor(Number(BigInt(deadlineNs) - now) / 1e6) - finishReserveMs;
  if (ms <= 0 || ms > 120_000 - finishReserveMs) throw new Error('recording-budget-exhausted');
  return ms;
}

/** Live decoder clock anchoring; raw Ring reports remain untouched outside this adapter. */
export interface LiveClockSnapshot {video: Buffer; audio?: Buffer; epochUs: string}
type Track = 'video' | 'audio';
interface Mapping {ssrc: number; ntp: bigint; timestamp: number; rate: number}
interface Observation {reports: number; maximumAbsoluteResidualMs: number; latestResidualMs: number; medianResidualMs?: number; largeResidualWarnings: number; medianResidualWarnings: number; window: number[]}
const scale = 1n << 32n;
function report(bytes: Buffer): Mapping {
  for (let at = 0; at + 4 <= bytes.length;) {
    const length = (bytes.readUInt16BE(at + 2) + 1) * 4;
    if (length < 4 || at + length > bytes.length) break;
    if (bytes[at + 1] === 200 && length >= 28) return {ssrc: bytes.readUInt32BE(at + 4), ntp: bytes.readBigUInt64BE(at + 8), timestamp: bytes.readUInt32BE(at + 16), rate: 0};
    at += length;
  }
  throw new Error('live-source-clock-invalid');
}
function projected(mapping: Mapping, ntp: bigint): number {
  const numerator = (ntp - mapping.ntp) * BigInt(mapping.rate);
  const ticks = (numerator + (numerator >= 0n ? scale / 2n : -scale / 2n)) / scale;
  return Number(BigInt.asUintN(32, BigInt(mapping.timestamp) + ticks));
}
/**
 * One genuine initial A/V mapping belongs to the source, not to each encoder.
 * Media RTP is never modified. Decoder-only SRs describe that same affine map;
 * instantaneous source SR jitter cannot move already captured audio samples.
 */
export class LiveSourceClock {
  private readonly initial: LiveClockSnapshot;
  private readonly maps: Record<Track, Mapping>;
  private readonly observations: Record<Track, Observation>;
  private relativeMedianWarnings = 0;
  constructor(snapshot: LiveClockSnapshot, audioRate: 48000 | 8000) {
    if (!snapshot.audio) throw new Error('live-source-clock-invalid');
    this.initial = {video: Buffer.from(snapshot.video), audio: Buffer.from(snapshot.audio), epochUs: snapshot.epochUs};
    this.maps = {video: {...report(snapshot.video), rate: 90000}, audio: {...report(snapshot.audio), rate: audioRate}};
    this.observations = {video: {reports: 0, maximumAbsoluteResidualMs: 0, latestResidualMs: 0, largeResidualWarnings: 0, medianResidualWarnings: 0, window: []},
      audio: {reports: 0, maximumAbsoluteResidualMs: 0, latestResidualMs: 0, largeResidualWarnings: 0, medianResidualWarnings: 0, window: []}};
  }
  snapshot(): LiveClockSnapshot {return {video: Buffer.from(this.initial.video), audio: Buffer.from(this.initial.audio!), epochUs: this.initial.epochUs};}
  /** Observe every original report once, independently of the number of encoder generations. */
  observe(kind: Track, bytes: Buffer): void {
    this.visit(kind, bytes, (at, mapping) => {
      const ntp = bytes.readBigUInt64BE(at + 8);
      // A 32-bit RTP wrap must not make an unrelated NTP era look admissible.
      // This exceeds only the existing 120 s branch ceiling plus 10 s clock age;
      // it cannot extend any session or change source lifetime enforcement.
      const spanMs = (ntp - mapping.ntp) * 1000n / scale;
      if (spanMs < -10000n || spanMs > 130000n) throw new Error('live-source-clock-discontinuity');
      const actual = bytes.readUInt32BE(at + 16), expected = projected(mapping, ntp);
      const residualMs = ((actual - expected) | 0) * 1000 / mapping.rate, state = this.observations[kind];
      state.reports++; state.latestResidualMs = residualMs;
      state.maximumAbsoluteResidualMs = Math.max(state.maximumAbsoluteResidualMs, Math.abs(residualMs));
      // Sender-report map residual is not a decoded media clock measurement.
      // Ring can report a timestamp behind its continuing RTP even across a
      // five-report window. Preserve bounded warnings instead of killing valid
      // media or changing its timestamps on this unsupported drift inference.
      if (Math.abs(residualMs) > 250) state.largeResidualWarnings++;
      state.window.push(residualMs); if (state.window.length > 5) state.window.shift();
      if (state.window.length === 5) {
        state.medianResidualMs = [...state.window].sort((a, b) => a - b)[2];
        if (Math.abs(state.medianResidualMs) > 45) state.medianResidualWarnings++;
      }
      const audio = this.observations.audio.medianResidualMs, video = this.observations.video.medianResidualMs;
      if (audio !== undefined && video !== undefined && Math.abs(audio - video) > 45) this.relativeMedianWarnings++;
    });
  }
  /** A private decoder receives coherent reports; callers retain the original bytes. */
  decoderReport(kind: Track, bytes: Buffer): Buffer {
    const copy = Buffer.from(bytes);
    this.visit(kind, bytes, (at, mapping) => {copy.writeUInt32BE(projected(mapping, bytes.readBigUInt64BE(at + 8)), at + 16);});
    return copy;
  }
  private visit(kind: Track, bytes: Buffer, apply: (at: number, mapping: Mapping) => void): void {
    const mapping = this.maps[kind];
    for (let at = 0; at < bytes.length;) {
      if (bytes.length - at < 4 || bytes[at] >> 6 !== 2) throw new Error('live-source-clock-invalid');
      const length = (bytes.readUInt16BE(at + 2) + 1) * 4;
      if (length < 4 || at + length > bytes.length) throw new Error('live-source-clock-invalid');
      if (bytes[at + 1] === 200) {
        if (length < 28 || bytes.readUInt32BE(at + 4) !== mapping.ssrc) throw new Error('live-source-clock-identity-changed');
        apply(at, mapping);
      }
      at += length;
    }
  }
  stats() {
    const track = (state: Observation) => ({reports: state.reports, maximumAbsoluteResidualMs: state.maximumAbsoluteResidualMs,
      latestResidualMs: state.latestResidualMs, ...(state.medianResidualMs !== undefined ? {medianResidualMs: state.medianResidualMs} : {}),
      retainedReports: state.window.length, largeResidualWarnings: state.largeResidualWarnings, medianResidualWarnings: state.medianResidualWarnings});
    return {video: track(this.observations.video), audio: track(this.observations.audio),
      residualPolicy: 'diagnostic-only' as const, largeResidualWarningMs: 250, medianResidualWarningMs: 45, relativeMedianWarningMs: 45,
      relativeMedianWarnings: this.relativeMedianWarnings, windowReports: 5};
  }
}

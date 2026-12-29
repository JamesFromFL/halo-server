import {rbsp} from './h264-parameters.ts';
import {VBV_MS} from './capabilities.ts';
import type {SourceVideoParameters} from './received-media.ts';

function invalid(): never { throw new Error('unqualified-h264-parameters'); }

/** Conservative subset of progressive 8-bit 4:2:0 SPS and VUI. A measured
 * average cannot certify a bitrate ceiling. Require a single NAL HRD schedule
 * whose declared peak and coded picture buffer fit the same budget as x264. */
function readSps(headers: string): Omit<SourceVideoParameters, 'gopMs'> {
  const bytes = rbsp(Buffer.from(headers.split(',')[0], 'base64'));
  let bit = 0;
  const read = (count = 1) => {
    if (bit + count > bytes.length * 8) invalid();
    let result = 0;
    for (let i = 0; i < count; i++)
      result = result * 2 + ((bytes[bit >> 3] >> (7 - (bit++ & 7))) & 1);
    return result;
  };
  const ue = () => {
    let zeros = 0;
    while (!read()) if (++zeros > 30) invalid();
    return 2 ** zeros - 1 + read(zeros);
  };
  const profile = [66, 77, 100].indexOf(read(8));
  read(8);
  const level = [31, 32, 40].indexOf(read(8));
  if (profile < 0 || level < 0 || ue() > 31) invalid();
  if (profile === 2 && (ue() !== 1 || ue() || ue() || read() || read())) invalid();
  if (ue() > 12) invalid();
  const poc = ue();
  if (poc === 0) { if (ue() > 12) invalid(); }
  else if (poc !== 2) invalid();
  if (ue() > 16 || read()) invalid();
  let width = (ue() + 1) * 16, height = (ue() + 1) * 16;
  if (width > 4096 || height > 4096 || !read()) invalid();
  read();
  if (read()) { width -= 2 * (ue() + ue()); height -= 2 * (ue() + ue()); }
  if (width < 16 || height < 16 || !read()) invalid();
  if (read() && read(8) !== 1) invalid(); // only square pixels
  if (read()) read();
  if (read()) { read(4); if (read()) read(24); }
  if (read()) { ue(); ue(); }
  if (!read()) invalid();
  const units = read(32), scale = read(32), fps = scale / (2 * units);
  if (!read() || !Number.isInteger(fps) || fps < 1 || fps > 60) invalid();
  if (!read() || ue() !== 0) invalid();
  const rateScale = read(4), sizeScale = read(4);
  const bitrateKbps = Math.ceil((ue() + 1) * 2 ** (6 + rateScale) / 1000);
  const bufferBits = (ue() + 1) * 2 ** (4 + sizeScale);
  if (bitrateKbps > 20000 || bufferBits > bitrateKbps * VBV_MS) invalid();
  read(21); // CBR flag and lengths of the four HRD delay fields
  if (read()) invalid(); // second, VCL-only HRD schedule
  read(2);
  if (read()) { read(); for (let n = 0; n < 6; n++) ue(); }
  if (!read() || bytes.length * 8 - bit > 7 || read(bytes.length * 8 - bit)) invalid();
  return {width, height, fps, profile, level, bitrateKbps};
}

/** Counts and timestamps only. No second copy of the startup media is held. */
export class H264Bounds {
  private headers?: string;
  private layout?: ReturnType<typeof readSps>;
  private sequence?: number;
  private lastFrame?: number;
  private lastIdr?: number;
  private intervals = 0;
  private longest = 0;
  private bytes = 0;
  private frameBytes = 0;
  private lastAt = 0;
  private reset(): void {
    this.lastFrame = this.lastIdr = undefined;
    this.intervals = this.longest = this.bytes = this.frameBytes = 0;
  }
  observe(packet: Buffer, headers: string | undefined, completeIdr: () => boolean): void {
    const seq = packet.readUInt16BE(2);
    if (headers !== this.headers) {
      this.headers = headers; this.layout = undefined; this.reset();
      if (headers) {
        try { this.layout = readSps(headers); }
        catch { /* Missing or unsupported bounds require adaptation. */ }
      }
    }
    if (!this.layout) return;
    if (this.sequence !== undefined && ((seq - this.sequence) & 65535) !== 1) this.reset();
    this.sequence = seq;
    this.frameBytes += packet.length;
    // Reject a burst above the qualified CPB before forwarding its excess.
    if (this.lastIdr !== undefined) {
      const elapsed = ((packet.readUInt32BE(4) - this.lastIdr) | 0) / 90;
      if (elapsed < 0 || elapsed > 10000 || this.intervals >= 2 && elapsed > this.longest ||
          (this.bytes + this.frameBytes) * 8 > this.layout.bitrateKbps * (VBV_MS + elapsed)) {
        this.reset(); return;
      }
    }
    if (!(packet[1] & 128)) return;
    const stamp = packet.readUInt32BE(4), frameBytes = this.frameBytes;
    this.frameBytes = 0;
    if (this.lastFrame !== undefined && Math.abs(((stamp - this.lastFrame) | 0) - 90000 / this.layout.fps) > 1)
      this.reset();
    const idr = completeIdr();
    if (this.lastIdr !== undefined) {
      const elapsed = ((stamp - this.lastIdr) | 0) / 90;
      if (elapsed <= 0 || elapsed > 10000 || this.bytes * 8 > this.layout.bitrateKbps * (VBV_MS + elapsed)) this.reset();
      else if (idr) {
        this.intervals++;
        this.longest = Math.max(this.longest, Math.ceil(elapsed));
      } else if (this.intervals >= 2 && elapsed >= this.longest) this.reset();
    }
    if (idr) { this.lastIdr = stamp; this.bytes = 0; }
    this.bytes += frameBytes;
    this.lastFrame = stamp; this.lastAt = performance.now();
  }
  get source(): SourceVideoParameters | undefined {
    if (!this.layout || this.intervals < 2 || performance.now() - this.lastAt > 1000) return;
    return {...this.layout, gopMs: this.longest};
  }
  get reason(): string {
    return !this.headers ? 'missing-parameters' : !this.layout ? 'unproven-source-limits' : 'unproven-cadence';
  }
}

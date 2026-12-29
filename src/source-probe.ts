import { createWriteStream } from 'node:fs';
import type { WriteStream } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { preparePrivateDiagnosticDirectory } from './private-diagnostic-path.ts';

interface StreamStats { packets: number; bytes: number; markedFrames: number; forwardSequenceGaps: number; lateOrRepeatedPackets: number;
  maximumArrivalGapMs: number; firstAtMs?: number; lastAtMs?: number; firstTimestamp?: number; lastTimestamp?: number; lastSequence?: number }
const empty = (): StreamStats => ({ packets: 0, bytes: 0, markedFrames: 0, forwardSequenceGaps: 0, lateOrRepeatedPackets: 0, maximumArrivalGapMs: 0 });
interface SenderClock { atMs: number; ssrc: number; ntpSeconds: number; ntpFraction: number; rtpTimestamp: number }
/** Content-free RTP observations. Optional explicit diagnostic preserves original packets for comparison. */
export class SourceProbe {
  private stats = { video: empty(), audio: empty() };
  private dump?: WriteStream; private dumpBytes = 0; private dumpStart?: number;
  private diagnostic = 'disabled';
  private dumpClosed: Promise<void> = Promise.resolve();
  private clock: () => number;
  private senderClocks: Partial<Record<'video' | 'audio', { first: SenderClock; latest: SenderClock; reports: number }>> = {};
  private invalidClockReports = 0;
  constructor(options: { clock?: () => number; diagnostic?: { runId: string; ticketId: number }; directory?: string } = {}) {
    this.clock = options.clock ?? (() => performance.now());
    if (!options.diagnostic) return;
    const d = options.diagnostic;
    if (!/^[A-Za-z0-9_-]{8,80}$/.test(d.runId) || !Number.isSafeInteger(d.ticketId) || d.ticketId < 1) throw new Error('invalid-source-diagnostic');
    const directory = preparePrivateDiagnosticDirectory(options.directory ?? fileURLToPath(new URL('../private/source-diagnostics/', import.meta.url)));
    const output = createWriteStream(join(directory, `${d.runId}-${d.ticketId}.rtp`), { flags: 'wx', mode: 0o600, highWaterMark: 512 * 1024 });
    this.dump = output; this.diagnostic = 'recording-original-rtp';
    this.dumpClosed = new Promise<void>(resolve => output.once('close', resolve));
    output.on('error', () => { this.diagnostic = 'write-failed'; this.dump = undefined; output.destroy(); });
    output.write(Buffer.from('HALORTP1')); this.dumpBytes = 8;
  }
  push(kind: 'video' | 'audio', packet: Buffer): void {
    if (!Buffer.isBuffer(packet) || packet.length < 12 || packet.length > 65507 || packet[0] >> 6 !== 2) throw new Error('invalid-probe-rtp');
    const at = this.clock(), s = this.stats[kind], seq = packet.readUInt16BE(2), timestamp = packet.readUInt32BE(4);
    if (s.lastSequence !== undefined) {
      const delta = (seq - s.lastSequence + 65536) % 65536;
      if (delta === 0 || delta > 32768) s.lateOrRepeatedPackets++;
      else { s.forwardSequenceGaps += Math.max(0, delta - 1); s.lastSequence = seq; }
    } else s.lastSequence = seq;
    if (s.lastAtMs !== undefined) s.maximumArrivalGapMs = Math.max(s.maximumArrivalGapMs, at - s.lastAtMs);
    s.firstAtMs ??= at; s.firstTimestamp ??= timestamp; s.lastTimestamp = timestamp; s.lastAtMs = at;
    s.packets++; s.bytes += packet.length;
    if (packet[1] & 128) s.markedFrames++;
    if (!this.dump) return;
    this.dumpStart ??= at;
    if (at - this.dumpStart! >= 8000 || this.dumpBytes + packet.length + 13 > 16 * 1024 * 1024) { this.finish('bounded-capture-complete'); return; }
    const header = Buffer.alloc(13); header[0] = kind === 'video' ? 1 : 2;
    header.writeDoubleBE(at - this.dumpStart!, 1); header.writeUInt32BE(packet.length, 9);
    this.dumpBytes += packet.length + header.length;
    // Disk pressure ends diagnostics; it must never stall or grow a camera stream queue.
    if (!this.dump.write(Buffer.concat([header, packet]))) this.finish('disk-pressure-ended-capture');
  }
  /** Retain authoritative source clock mappings, not media or synthesized relay clocks. */
  observeClock(kind: 'video' | 'audio', packet: Buffer): void {
    const observed: SenderClock[] = [];
    try {
      if (!Buffer.isBuffer(packet) || packet.length < 4 || packet.length > 65507) throw new Error();
      for (let at = 0; at < packet.length;) {
        if (packet.length - at < 4 || packet[at] >> 6 !== 2) throw new Error();
        const length = (packet.readUInt16BE(at + 2) + 1) * 4;
        if (length < 4 || at + length > packet.length) throw new Error();
        const padding = packet[at] & 32 ? packet[at + length - 1] : 0;
        if (packet[at] & 32 && (!padding || at + length !== packet.length || padding > length - 4)) throw new Error();
        if (packet[at + 1] === 200) {
          if (length - padding < 28 + (packet[at] & 31) * 24) throw new Error();
          observed.push({ atMs: this.clock(), ssrc: packet.readUInt32BE(at + 4), ntpSeconds: packet.readUInt32BE(at + 8),
            ntpFraction: packet.readUInt32BE(at + 12), rtpTimestamp: packet.readUInt32BE(at + 16) });
        }
        at += length;
      }
      for (const value of observed) {
        const previous = this.senderClocks[kind];
        this.senderClocks[kind] = { first: previous?.first ?? value, latest: value, reports: (previous?.reports ?? 0) + 1 };
      }
    } catch { this.invalidClockReports++; }
  }
  private finish(reason: string): void { const stream = this.dump; this.dump = undefined; this.diagnostic = reason; stream?.end(); }
  async close(): Promise<void> { if (this.dump) this.finish('source-closed'); await this.dumpClosed; }
  report() {
    const report = (s: StreamStats) => ({ ...s, estimatedRtpKbps: s.lastAtMs! > s.firstAtMs! ? s.bytes * 8 / (s.lastAtMs! - s.firstAtMs!) : null });
    return { video: report(this.stats.video), audio: report(this.stats.audio), senderClocks: structuredClone(this.senderClocks), invalidClockReports: this.invalidClockReports,
      diagnostic: this.diagnostic, originalPacketBytes: this.dumpBytes,
      captureByteAccounting: 'Includes the file header and per-packet timing records.',
      note: 'Forward sequence gaps are observations, not proof of lost decoded frames; original Ring DSP is unknown.' };
  }
}

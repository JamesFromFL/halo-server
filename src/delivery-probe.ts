import {createWriteStream} from 'node:fs';
import type {WriteStream} from 'node:fs';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import type {RecordingChunk} from './homekit.ts';
import {SourceProbe} from './source-probe.ts';
import {FragmentedMp4Parser} from './media/fmp4.ts';
import type {DeliveryRtpProbe} from './media/rtp-relay.ts';
import {preparePrivateDiagnosticDirectory} from './private-diagnostic-path.ts';

interface DiagnosticGrant {runId: string; ticketId: number}
const maximumBytes = 16 * 1024 * 1024;
const maximumMs = 8000;

/** One actual delivered recording only. It never starts a source or a recorder. */
export class RecordingDeliveryProbe {
  private readonly options: {diagnostic?: DiagnosticGrant; directory?: string; clock?: () => number};
  private stream?: WriteStream;
  private closed: Promise<void> = Promise.resolve();
  private parser?: FragmentedMp4Parser;
  private state: string;
  private terminal: boolean;
  private startedAt?: number;
  private lastAt?: number;
  private firstMediaTime?: number;
  private mediaEnd?: number;
  private bytes = 0;
  private fragments = 0;
  private flushed = false;
  constructor(options: RecordingDeliveryProbe['options'] = {}) {
    this.options = options; this.terminal = !options.diagnostic;
    this.state = options.diagnostic ? 'not-requested' : 'disabled';
  }
  push(chunk: RecordingChunk, audioActive: boolean): void {
    if (this.terminal) return;
    try {
      const at = (this.options.clock ?? (() => performance.now()))();
      if (!Number.isFinite(at) || at < 0 || this.lastAt !== undefined && at < this.lastAt) throw new Error();
      this.lastAt = at;
      if (!Buffer.isBuffer(chunk.data) || chunk.data.length > maximumBytes || this.bytes + chunk.data.length > maximumBytes
          || this.startedAt !== undefined && at - this.startedAt >= maximumMs) { this.finish('bounded-capture-complete'); return; }
      if (!this.parser) {
        if (chunk.kind !== 'init') throw new Error();
        this.parser = new FragmentedMp4Parser({audioActive});
      } else if (chunk.kind !== 'fragment') { this.finish('recording-boundary-ended-capture'); return; }
      const parsed = this.parser.feed(chunk.data);
      if (parsed.length !== 1 || parsed[0].kind !== chunk.kind || !parsed[0].data.equals(chunk.data)) throw new Error();
      if (parsed[0].kind === 'fragment') {
        const start = Math.min(...parsed[0].tracks.map(track => track.decodeTime / track.timescale));
        const end = Math.max(...parsed[0].tracks.map(track => (track.decodeTime + track.duration) / track.timescale));
        const first = this.firstMediaTime ?? start;
        if (!Number.isFinite(first) || !Number.isFinite(end) || (end - first) * 1000 > maximumMs + 0.001) {
          this.finish('bounded-capture-complete'); return;
        }
        this.firstMediaTime = first; this.mediaEnd = end;
      }
      if (!this.stream) this.open(at);
      const stream = this.stream!;
      this.bytes += chunk.data.length;
      if (chunk.kind === 'fragment') this.fragments++;
      // Do not await drains or retain a second media queue. At most the current
      // bounded chunk is handed to the writer; pressure ends this optional tap.
      if (!stream.write(chunk.data)) { this.finish('disk-pressure-ended-capture'); return; }
      if (chunk.isLast) this.finish('recording-ended');
    } catch { this.finish('invalid-or-unavailable-delivery'); }
  }
  private open(at: number): void {
    const grant = this.options.diagnostic!;
    if (!/^[A-Za-z0-9_-]{8,80}$/.test(grant.runId) || !Number.isSafeInteger(grant.ticketId) || grant.ticketId < 1) throw new Error();
    const directory = preparePrivateDiagnosticDirectory(this.options.directory ?? fileURLToPath(new URL('../private/delivery-diagnostics/recording/', import.meta.url)));
    const stream = createWriteStream(join(directory, `${grant.runId}-${grant.ticketId}.mp4`), {flags: 'wx', mode: 0o600, highWaterMark: 512 * 1024});
    this.stream = stream; this.state = 'recording-delivered-fmp4'; this.startedAt = at;
    let failed = false;
    this.closed = new Promise<void>(resolve => stream.once('close', () => { this.flushed = !failed; resolve(); }));
    stream.on('error', () => { failed = true; this.state = 'write-failed'; this.terminal = true; this.stream = undefined; stream.destroy(); });
  }
  private finish(reason: string): void {
    if (this.terminal) return;
    this.terminal = true; this.state = reason; this.parser = undefined;
    const stream = this.stream; this.stream = undefined; stream?.end();
  }
  async close(): Promise<void> {
    if (!this.terminal) {
      if (this.stream) this.finish('capture-closed');
      else { this.terminal = true; this.parser = undefined; }
    }
    await this.closed;
  }
  report() {
    return {diagnostic: this.state, bytes: this.bytes, fragments: this.fragments,
      mediaDurationMs: this.firstMediaTime === undefined ? 0 : (this.mediaEnd! - this.firstMediaTime) * 1000,
      flushed: this.flushed, maximumMs, maximumBytes,
      note: 'Exact chunks returned to HDS demand; local capture and decode do not prove Apple Home receipt or playback.'};
  }
}

/** Private source/delivery comparison reuses one finite diagnostic grant only. */
export class DeliveryProbe implements DeliveryRtpProbe {
  private live?: SourceProbe;
  private liveFailure?: string;
  readonly recording: RecordingDeliveryProbe;
  constructor(options: {diagnostic?: DiagnosticGrant; directory?: string; clock?: () => number} = {}) {
    const directory = options.directory ?? fileURLToPath(new URL('../private/delivery-diagnostics/', import.meta.url));
    this.recording = new RecordingDeliveryProbe({...options, directory: join(directory, 'recording')});
    if (options.diagnostic) {
      try { this.live = new SourceProbe({...options, directory: join(directory, 'live')}); }
      catch { this.liveFailure = 'unavailable'; }
    }
  }
  pushRtp(kind: 'video' | 'audio', packet: Buffer): void { try { this.live?.push(kind, packet); } catch { /* never affect media */ } }
  observeClock(kind: 'video' | 'audio', report: Buffer): void { try { this.live?.observeClock(kind, report); } catch { /* never affect media */ } }
  async close(): Promise<void> { await Promise.all([this.live?.close(), this.recording.close()]); }
  report() {
    return {live: this.live?.report() ?? {diagnostic: this.liveFailure ?? 'disabled'}, recording: this.recording.report(),
      note: 'Live plaintext has final outbound headers and payloads; no SRTP keys are stored. Each output is bounded to 8 seconds and 16 MiB.'};
  }
}

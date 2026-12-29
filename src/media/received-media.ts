import {spawn} from 'node:child_process';
import type {ChildProcessWithoutNullStreams} from 'node:child_process';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {isIP} from 'node:net';
import {readdir, readFile, readlink} from 'node:fs/promises';
import {randomInt} from 'node:crypto';
import type {PrepareStreamRequest, StartStreamRequest, ReconfigureStreamRequest} from '@homebridge/hap-nodejs';
import type {RingSourceDescription} from '../ring-peer.ts';
import type {RecordingChunk, RecordingSourceRequest} from '../homekit.ts';
import {liveMediaSelection, recordingMediaSelection, profileMap, levelMap, VBV_MS} from './capabilities.ts';
import type {VideoSelection} from './capabilities.ts';
export {recordingMediaSelection} from './capabilities.ts';
import {FragmentedMp4Parser} from './fmp4.ts';
import type {ParsedMp4, Mp4Expectation} from './fmp4.ts';
import {HomeKitRtpRelay} from './rtp-relay.ts';
import type {DeliveryRtpProbe} from './rtp-relay.ts';
import {H264Bounds} from './h264-bounds.ts';
import {H264ParameterCache} from './h264-parameters.ts';
import {firstCompleteIdr} from './h264-access-unit.ts';
import {mediaFailureReason} from '../media-failure.ts';
import {InputPump} from './input-pump.ts';
import {LiveSourceClock} from './live-source-clock.ts';

export interface SourceVideoParameters {
  width: number; height: number; fps: number; profile: number; level: number;
  /** Known source maximum, not an unqualified recent average. */
  bitrateKbps: number; gopMs: number;
}
export interface ReceivedMediaOptions {
  video: {payloadType: number; source?: SourceVideoParameters; spropParameterSets?: string};
  audio: RingSourceDescription['audio'];
  requestKeyFrame(): void;
  maximumBranches?: number;
  /** Explicitly authorized private capture; it does not initiate any media. */
  deliveryProbe?: DeliveryRtpProbe;
}
function validateAudio(audio: ReceivedMediaOptions['audio']): void {
  if (audio?.codec === 'disabled') {
    if (audio.payloadType !== undefined || audio.channels !== undefined) throw new Error('invalid-source-audio-contract');
    return;
  }
  if (!audio || !Number.isInteger(audio.payloadType) || audio.payloadType < 0 || audio.payloadType > 127
      || !['opus', 'pcmu'].includes(audio.codec) || ![1, 2].includes(audio.channels) || audio.codec === 'pcmu' && audio.channels !== 1)
    throw new Error('invalid-source-audio-contract');
}
export interface LiveMediaRequest {
  prepared: PrepareStreamRequest; selected: StartStreamRequest;
  local: {video: number; audio: number}; ssrc: {video: number; audio: number};
  maximumDurationMs?: number;
}
export interface BranchStats {
  videoReason?: string;
  videoMode: 'copy' | 'transcode'; decoder: 'libopus' | 'pcm_mulaw' | 'disabled';
  videoPackets: number; audioPackets: number; bytes: number; fragments: number;
  initialDecodedImagePolicy?: 'preserve' | 'omit-first';
  firstOutputMs?: number; firstFragmentMs?: number; firstFragmentQueuedMs?: number; videoFrames: number; audioFrames: number; error?: string; validationError?: string; rejectedFragmentDurationMs?: number;
  encoderReadyMs?: number; firstAudioInputOffsetSamples?: number; firstVideoInputOffsetTicks?: number; startupRefreshes?: number;
  generations?: number; relay?: ReturnType<HomeKitRtpRelay['stats']>;
  inputPump?: ReturnType<InputPump['stats']>;
  liveSourceClock?: ReturnType<LiveSourceClock['stats']>;
}
export interface MediaBranch {close(): Promise<void>; proveClosed(): boolean; stats(): Readonly<BranchStats>}
export interface LiveBranch extends MediaBranch {
  /** First actual media failure only; ordinary owner close does not report failure. */
  readonly failure: Promise<string>;
  /** Replace the encoder while the relay preserves the HomeKit transport and shared Ring source. */
  reconfigure(request: ReconfigureStreamRequest, signal?: AbortSignal): Promise<void>;
}
export interface RecordingBranch extends MediaBranch, AsyncIterable<RecordingChunk> {
  /** Normal bounded episode end. Flush real media; privacy/cancellation must use close() instead. */
  finish(): Promise<void>;
}
interface Ports {video: number; audio?: number; sockets: Socket[]}
interface SourceClockSnapshot {video: Buffer; audio?: Buffer; epochUs: string}
const NTP_SCALE = 1n << 32n;
function reportNtp(packet: Buffer): bigint {
  for (let at = 0; at < packet.length; at += (packet.readUInt16BE(at + 2) + 1) * 4)
    if (packet[at + 1] === 200) return packet.readBigUInt64BE(at + 8);
  throw error('source-sender-clock-missing');
}
function reportTimestamp(packet: Buffer): number {
  for (let at = 0; at < packet.length; at += (packet.readUInt16BE(at + 2) + 1) * 4)
    if (packet[at + 1] === 200) return packet.readUInt32BE(at + 16);
  throw error('source-sender-clock-missing');
}
function reportSsrc(packet: Buffer): number {
  for (let at = 0; at < packet.length; at += (packet.readUInt16BE(at + 2) + 1) * 4)
    if (packet[at + 1] === 200) return packet.readUInt32BE(at + 4);
  throw error('source-sender-clock-missing');
}
function projectReports(packet: Buffer, anchor: bigint, rate: number): Buffer {
  const copy = Buffer.from(packet);
  for (let at = 0; at < copy.length; at += (copy.readUInt16BE(at + 2) + 1) * 4) {
    if (copy[at + 1] !== 200) continue;
    const scaled = (anchor - copy.readBigUInt64BE(at + 8)) * BigInt(rate);
    const delta = (scaled + (scaled >= 0n ? NTP_SCALE / 2n : -NTP_SCALE / 2n)) / NTP_SCALE;
    copy.writeBigUInt64BE(anchor, at + 8);
    copy.writeUInt32BE(Number(BigInt.asUintN(32, BigInt(copy.readUInt32BE(at + 16)) + delta)), at + 16);
  }
  return copy;
}
const error = (code: string): Error => new Error(code);
const validPort = (port: number) => Number.isInteger(port) && port >= 1024 && port <= 65535;

function adaptationReason(source: SourceVideoParameters, selected: VideoSelection): string | undefined {
  if (![source.width, source.height, source.fps, source.profile, source.level, source.bitrateKbps, source.gopMs].every(Number.isFinite))
    return 'incomplete-source-bounds';
  if (source.width !== selected.width || source.height !== selected.height) return 'resize';
  if (source.fps <= 0 || source.fps > selected.fps) return 'cadence';
  if (source.profile !== selected.profile) return 'profile';
  if (source.level < 0 || source.level > selected.level) return 'level';
  if (source.bitrateKbps <= 0 || source.bitrateKbps > selected.bitrate) return 'bitrate';
  if (source.gopMs <= 0 || source.gopMs > selected.gopMs) return 'keyframe-interval';
}
export function canCopyVideo(source: SourceVideoParameters | undefined, selected: VideoSelection): boolean {
  return !!source && !adaptationReason(source, selected);
}
function videoArgs(v: VideoSelection, copy: boolean, recording = false): string[] {
  if (copy) return ['-c:v', 'copy'];
  return ['-c:v', 'libx264', '-threads:v', '2', '-preset', 'veryfast', '-tune', 'zerolatency',
    '-profile:v', profileMap[v.profile], '-level:v', levelMap[v.level], '-pix_fmt', 'yuv420p', '-bf', '0',
    '-vf', `scale=${v.width}:${v.height}:force_original_aspect_ratio=decrease:force_divisible_by=2,pad=${v.width}:${v.height}:(ow-iw)/2:(oh-ih)/2,setsar=1,select='${recording ? 'gt(n,0)*' : ''}(isnan(prev_selected_t)+gt(floor(t*${v.fps}+0.0001),floor(prev_selected_t*${v.fps}+0.0001)))'`,
    '-fps_mode:v', 'vfr', '-enc_time_base:v', '1:90000',
    '-b:v', `${v.bitrate}k`, '-maxrate', `${v.bitrate}k`, '-bufsize', `${v.bitrate * VBV_MS / 1000}k`,
    '-x264-params', `repeat-headers=1:fps=${v.fps}/1`, '-g', String(Math.max(1, Math.floor(v.fps * v.gopMs / 1000))),
    '-force_key_frames', recording ? `expr:if(isnan(prev_forced_t),1,gte(t,prev_forced_t+${v.gopMs / 1000}))` : `expr:gte(t,n_forced*${v.gopMs / 1000})`, '-forced-idr', '1', '-keyint_min', '1', '-sc_threshold', '0'];
}
function validateRtp(bytes: Buffer, payloadType: number): void {
  if (!Buffer.isBuffer(bytes) || bytes.length < 12 || bytes.length > 65507 || bytes[0] >> 6 !== 2 || (bytes[1] & 127) !== payloadType)
    throw error('invalid-source-rtp');
  let header = 12 + (bytes[0] & 15) * 4;
  if (bytes.length < header) throw error('invalid-source-rtp');
  if (bytes[0] & 16) { if (bytes.length < header + 4) throw error('invalid-source-rtp'); header += 4 + bytes.readUInt16BE(header + 2) * 4; }
  const padding = bytes[0] & 32 ? bytes[bytes.length - 1] : 0;
  if ((bytes[0] & 32 && !padding) || header + padding >= bytes.length) throw error('invalid-source-rtp');
}
function validateRtcp(bytes: Buffer): boolean {
  if (!Buffer.isBuffer(bytes) || !bytes.length || bytes.length > 65507) throw error('invalid-source-rtcp');
  let senderReport = false;
  for (let at = 0; at < bytes.length;) {
    if (bytes.length - at < 4 || bytes[at] >> 6 !== 2 || bytes[at + 1] < 192 || bytes[at + 1] > 223) throw error('invalid-source-rtcp');
    const length = (bytes.readUInt16BE(at + 2) + 1) * 4;
    if (length < 4 || at + length > bytes.length) throw error('invalid-source-rtcp');
    const padding = bytes[at] & 32 ? bytes[at + length - 1] : 0;
    if (bytes[at] & 32 && (!padding || at + length !== bytes.length || padding > length - 4)) throw error('invalid-source-rtcp');
    if (bytes[at + 1] === 200) {
      if (length - padding < 28 + (bytes[at] & 31) * 24) throw error('invalid-source-rtcp');
      senderReport = true;
    }
    at += length;
  }
  return senderReport;
}
async function socketClose(socket: Socket): Promise<void> {
  await new Promise<void>(resolve => { try { socket.close(() => resolve()); } catch { resolve(); } });
}
async function reservePair(): Promise<{port: number; sockets: Socket[]}> {
  for (let n = 0; n < 20; n++) {
    const port = randomInt(20_000, 30_000) * 2, sockets = [createSocket('udp4'), createSocket('udp4')];
    try {
      await Promise.all(sockets.map((socket, index) => new Promise<void>((resolve, reject) => {
        socket.once('error', reject); socket.bind(port + index, '127.0.0.1', resolve);
      })));
      return {port, sockets};
    } catch { await Promise.all(sockets.map(socketClose)); }
  }
  throw error('media-input-port-unavailable');
}
async function reserveInputs(audio: boolean): Promise<Ports> {
  const video = await reservePair();
  try { const sound = audio ? await reservePair() : undefined;
    return {video: video.port, audio: sound?.port, sockets: [...video.sockets, ...sound?.sockets ?? []]};
  } catch (failure) { await Promise.all(video.sockets.map(socketClose)); throw failure; }
}
async function ownedUdpPorts(pid: number): Promise<Set<number>> {
  const fdRoot = `/proc/${pid}/fd`;
  const links = await Promise.all((await readdir(fdRoot)).map(fd => readlink(`${fdRoot}/${fd}`).catch(() => '')));
  const inodes = new Set(links.flatMap(link => /^socket:\[(\d+)\]$/.exec(link)?.[1] ?? []));
  const table = await readFile(`/proc/${pid}/net/udp`, 'utf8');
  return new Set(table.split('\n').slice(1).flatMap(line => {
    const fields = line.trim().split(/\s+/); if (!inodes.has(fields[9])) return [];
    return [Number.parseInt(fields[1].split(':')[1], 16)];
  }));
}
class OutputQueue implements AsyncIterable<RecordingChunk> {
  private values: RecordingChunk[] = []; private bytes = 0;
  private waiter?: {resolve(value: IteratorResult<RecordingChunk>): void; reject(error: Error): void};
  private done = false; private failure?: Error; private claimed = false;
  private pressure: (paused: boolean) => void;
  constructor(pressure: (paused: boolean) => void) { this.pressure = pressure; }
  push(value: RecordingChunk): void {
    if (this.done) return;
    if (this.waiter) { const waiter = this.waiter; this.waiter = undefined; waiter.resolve({done: false, value}); return; }
    if (this.values.length >= 4 || this.bytes + value.data.length > 16 * 1024 * 1024) throw error('recording-consumer-backpressure');
    this.values.push(value); this.bytes += value.data.length;
    if (this.values.length >= 2 || this.bytes >= 8 * 1024 * 1024) this.pressure(true);
  }
  end(): void { this.done = true; this.waiter?.resolve({done: true, value: undefined}); this.waiter = undefined; }
  abort(failure?: Error): void {
    this.failure = failure; this.values = []; this.bytes = 0; this.done = true; this.pressure(false);
    if (failure) this.waiter?.reject(failure); else this.waiter?.resolve({done: true, value: undefined}); this.waiter = undefined;
  }
  [Symbol.asyncIterator](): AsyncIterator<RecordingChunk> {
    if (this.claimed) throw error('recording-multiple-consumers'); this.claimed = true;
    return {next: async () => {
      if (this.failure) throw this.failure;
      const value = this.values.shift();
      if (value) { this.bytes -= value.data.length; if (this.values.length < 2) this.pressure(false); return {done: false, value}; }
      if (this.done) return {done: true, value: undefined};
      if (this.waiter) throw error('recording-multiple-consumers');
      return new Promise<IteratorResult<RecordingChunk>>((resolve, reject) => { this.waiter = {resolve, reject}; });
    }};
  }
}

function validateLive(request: LiveMediaRequest): VideoSelection {
    const duration = request.maximumDurationMs ?? 30000;
    if (!Number.isFinite(duration) || duration <= 0 || duration > 120000) throw error('invalid-media-deadline');
    const p = request.prepared, s = request.selected;
    const video = liveMediaSelection(s);
    if (p.sessionID !== s.sessionID || !isIP(p.targetAddress) || isIP(p.targetAddress) !== (p.addressVersion === 'ipv4' ? 4 : 6))
      throw error('unsupported-live-selection');
    for (const kind of ['video', 'audio'] as const) {
      const remote = p[kind];
      if (!validPort(remote.port) || !validPort(request.local[kind]) || !Number.isInteger(request.ssrc[kind]) || request.ssrc[kind] < 1 || request.ssrc[kind] > 0xffffffff
          || remote.srtpCryptoSuite !== 0 || !Buffer.isBuffer(remote.srtp_key) || remote.srtp_key.length !== 16
          || !Buffer.isBuffer(remote.srtp_salt) || remote.srtp_salt.length !== 14) throw error('invalid-live-transport');
    }
    return video;
}

class Branch implements RecordingBranch {
  private child: ChildProcessWithoutNullStreams;
  private sender = createSocket('udp4');
  private input: InputPump;
  private socketsClosed = false;
  private ready = false;
  private mediaReady = false;
  private closing?: Promise<void>;
  private finishing?: Promise<void>;
  private stopped = false;
  private exited = false;
  private normalFinish = false;
  private parser?: FragmentedMp4Parser;
  private queue: OutputQueue;
  private held?: Buffer;
  private exit: Promise<void>;
  private timer: ReturnType<typeof setTimeout>;
  private abort: () => void;
  private signal: AbortSignal;
  private startedAt = performance.now();
  private metrics: BranchStats;
  private stderr = '';
  private failure?: Error;
  private owner: ReceivedMedia;
  private ports: Ports;
  private onFailure?: (code: string) => void;
  private liveClock?: LiveSourceClock;
  private observedSelection?: VideoSelection;
  constructor(owner: ReceivedMedia, ports: Ports, args: string[], sdp: string,
    options: {videoReason: string; observedSelection?: VideoSelection; audio: boolean; recording: boolean; copy: boolean; durationMs: number; signal: AbortSignal; expected?: Mp4Expectation; onFailure?: (code: string) => void; liveClock?: LiveSourceClock}) {
    this.owner = owner; this.ports = ports; this.signal = options.signal; this.onFailure = options.onFailure; this.liveClock = options.liveClock;
    this.input = new InputPump((data, port, done) => this.sender.send(data, port, '127.0.0.1', done), code => this.fail(code));
    this.observedSelection = options.observedSelection;
    this.metrics = {videoReason: options.videoReason, videoMode: options.copy ? 'copy' : 'transcode', decoder: options.audio ? owner.options.audio.codec === 'opus' ? 'libopus' : 'pcm_mulaw' : 'disabled',
      ...(options.recording ? {initialDecodedImagePolicy: options.copy ? 'preserve' : 'omit-first'} as const : {}),
      videoPackets: 0, audioPackets: 0, bytes: 0, fragments: 0, videoFrames: 0, audioFrames: 0};
    this.child = spawn('/usr/bin/ffmpeg', args, {stdio: ['pipe', 'pipe', 'pipe'], detached: false});
    this.queue = new OutputQueue(paused => paused ? this.child.stdout.pause() : this.child.stdout.resume());
    if (options.recording) this.parser = new FragmentedMp4Parser({audioActive: options.audio, expected: options.expected});
    this.sender.on('error', () => this.fail('media-input-send-failed'));
    this.child.stdin.on('error', () => { if (!this.stopped) this.fail('media-sdp-input-failed'); });
    this.child.once('error', () => this.fail('media-worker-start-failed'));
    // Retained only in memory, never emitted: FFmpeg errors may contain negotiated transport keys.
    this.child.stderr.on('data', bytes => { this.stderr = (this.stderr + bytes.toString()).slice(-8192); });
    this.child.stdout.on('data', bytes => {
      if (this.stopped) return;
      try {
        for (const packet of this.parser?.feed(bytes) ?? []) this.output(packet);
      } catch (failure) {
        if (failure instanceof Error && /^invalid-fragmented-mp4(?::[a-z-]+)?$/.test(failure.message)) {
          this.metrics.validationError = failure.message;
          if (failure.message === 'invalid-fragmented-mp4:fragment-duration') this.metrics.rejectedFragmentDurationMs = (failure.cause as {durationMs: number}).durationMs;
        }
        this.fail('invalid-recording-output');
      }
    });
    this.exit = new Promise<void>(resolve => this.child.once('close', code => {
      this.exited = true; clearTimeout(this.timer);
      if (!this.stopped && this.parser) {
        try {
          if (this.failure || !this.normalFinish && code !== 0) throw error('recording-worker-failed');
          this.parser.end(); if (!this.held) throw error('recording-final-media-missing');
          this.metrics.firstFragmentQueuedMs ??= performance.now() - this.startedAt;
          this.queue.push({kind: 'fragment', data: this.held, isLast: true}); this.held = undefined; this.queue.end();
        } catch { this.fail('recording-finalization-failed'); }
      } else if (!this.stopped && !this.normalFinish) this.fail('live-worker-ended');
      resolve();
    }));
    this.abort = () => { void this.close(); };
    this.signal.addEventListener('abort', this.abort, {once: true});
    this.timer = setTimeout(() => { if (this.parser) void this.finish().catch(() => {}); else void this.close(); }, options.durationMs);
    this.child.stdin.end(sdp);
    if (this.signal.aborted) void this.close();
  }
  private output(packet: ParsedMp4): void {
    this.metrics.firstOutputMs ??= performance.now() - this.startedAt;
    if (packet.kind === 'init') this.queue.push({kind: 'init', data: packet.data, isLast: false});
    else {
      this.metrics.fragments++; this.metrics.firstFragmentMs ??= performance.now() - this.startedAt;
      this.metrics.videoFrames += packet.tracks.find(t => t.kind === 'video')?.samples ?? 0;
      this.metrics.audioFrames += packet.tracks.find(t => t.kind === 'audio')?.samples ?? 0;
      // frag_keyframe commits each active fragment when the next GOP starts.
      // Only finish() initiates a normal drain. From that point, reserve the
      // actual final media until parser.end() validates the complete stream.
      // A crash, empty drain or cancellation must never manufacture an EOS.
      const ready = this.normalFinish ? this.held : packet.data;
      if (ready) {
        this.metrics.firstFragmentQueuedMs ??= performance.now() - this.startedAt;
        this.queue.push({kind: 'fragment', data: ready, isLast: false});
      }
      if (this.normalFinish) this.held = packet.data;
    }
  }
  private fail(code: string): void {
    if (!this.failure) { this.failure = error(code); this.metrics.error = code; this.queue.abort(this.failure); this.onFailure?.(code); }
    void this.close().catch(() => {});
  }
  verifyObservedSource(source?: SourceVideoParameters): void {
    if (this.observedSelection && !canCopyVideo(source, this.observedSelection)) this.sourceChanged();
  }
  sourceChanged(): void { this.fail('media-source-identity-changed'); }
  liveClockFailed(code: string): void {if (this.liveClock) this.fail(code);}
  async waitReady(): Promise<void> {
    const deadline = performance.now() + 2000;
    while (!this.stopped && !this.exited && performance.now() < deadline) {
      try {
        const ports = await ownedUdpPorts(this.child.pid!);
        if (ports.has(this.ports.video) && (!this.ports.audio || ports.has(this.ports.audio))) { this.metrics.encoderReadyMs = performance.now() - this.startedAt; this.ready = true; return; }
      } catch { /* process may still be starting */ }
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    await this.close();
    if (this.signal.aborted) throw error('media-branch-canceled');
    if (this.failure) throw this.failure;
    throw error('media-worker-input-not-ready');
  }
  prime(kind: 'video' | 'audio', data: Buffer): void { this.send(kind, data, true, true); }
  releaseMedia(): void { this.mediaReady = true; }
  markRefreshed(): void { this.metrics.startupRefreshes = 1; }
  send(kind: 'video' | 'audio', data: Buffer, rtcp = false, priming = false): void {
    if (!this.ready || this.stopped || this.exited) return;
    if (!this.mediaReady && !priming) return;
    const port = this.ports[kind]; if (!port) return;
    // Priming SR and following RTP share one UDP receive queue. FFmpeg classifies
    // RTCP by packet type, so kernel FIFO order establishes clocks without a sleep.
    if (rtcp && !priming && this.liveClock) data = this.liveClock.decoderReport(kind, data);
    if (this.input.push(data, port + (rtcp && !priming ? 1 : 0), rtcp) && !rtcp) {
      if (kind === 'audio') this.metrics.firstAudioInputOffsetSamples ??= this.owner.inputOffset(kind, data);
      else this.metrics.firstVideoInputOffsetTicks ??= this.owner.inputOffset(kind, data);
      this.metrics[kind === 'video' ? 'videoPackets' : 'audioPackets']++; this.metrics.bytes += data.length;
    }
  }
  stats(): Readonly<BranchStats> { return {...this.metrics, inputPump: this.input.stats(), ...(this.liveClock ? {liveSourceClock: this.liveClock.stats()} : {})}; }
  [Symbol.asyncIterator](): AsyncIterator<RecordingChunk> {
    const iterator = this.queue[Symbol.asyncIterator]();
    return {next: () => iterator.next(), return: async () => { await this.close(); return {done: true, value: undefined}; }};
  }
  finish(): Promise<void> {
    if (this.finishing) return this.finishing;
    if (this.stopped) return this.closing ?? Promise.resolve();
    this.normalFinish = true; clearTimeout(this.timer);
    this.finishing = (async () => {
      // Preserve the existing bounded SIGINT drain: genuine packets from the
      // already owned source may wake FFmpeg's private RTP read until it exits.
      // Privacy cancellation uses close(), which immediately discards the queue.
      this.child.kill('SIGINT');
      const killed = setTimeout(() => { this.failure ??= error('recording-drain-timeout'); this.metrics.error ??= 'recording-drain-timeout'; this.child.kill('SIGKILL'); }, 1500);
      try { await this.exit; } finally { clearTimeout(killed); await this.retireSockets(); }
      if (this.failure) { this.queue.abort(this.failure); throw this.failure; }
    })();
    void this.finishing.catch(() => {}); return this.finishing;
  }
  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.stopped = true; this.ready = false; this.input.close(); clearTimeout(this.timer); this.held = undefined;
    this.queue.abort(this.failure);
    this.closing = (async () => {
      if (!this.exited) this.child.kill('SIGKILL');
      // Supervised worker has an independent process-group hard deadline if the kernel never reaps.
      await this.exit; await this.retireSockets();
    })();
    void this.closing.catch(() => {}); return this.closing;
  }
  private async retireSockets(): Promise<void> {
    if (this.socketsClosed) return;
    this.input.close();
    this.signal.removeEventListener('abort', this.abort); await socketClose(this.sender); this.socketsClosed = true;
    this.owner.retired(this);
  }
  proveClosed(): boolean { return this.exited && this.socketsClosed; }
}

class LiveSession implements LiveBranch {
  private resolveFailure!: (code: string) => void;
  readonly failure = new Promise<string>(resolve => {this.resolveFailure = resolve;});
  private readonly owner: ReceivedMedia;
  private readonly request: LiveMediaRequest;
  private readonly signal: AbortSignal;
  private readonly controller = new AbortController();
  private readonly relay: HomeKitRtpRelay;
  private readonly deadline: number;
  private readonly timer: ReturnType<typeof setTimeout>;
  private readonly abort: () => void;
  private current?: {id: number; branch: Branch};
  private branches = new Set<Branch>();
  private serial: Promise<void> = Promise.resolve();
  private closing?: Promise<void>;
  private stopped = false;
  private fullyClosed = false;
  private generation = 0;
  private lastError?: string;
  private totals: BranchStats = {videoMode: 'transcode', decoder: 'disabled', videoPackets: 0, audioPackets: 0,
    bytes: 0, fragments: 0, videoFrames: 0, audioFrames: 0};
  constructor(owner: ReceivedMedia, request: LiveMediaRequest, signal: AbortSignal) {
    this.owner = owner; this.signal = signal;
    this.request = {...request, selected: structuredClone(request.selected), local: {...request.local}, ssrc: {...request.ssrc},
      prepared: {...request.prepared,
        video: {...request.prepared.video, srtp_key: Buffer.from(request.prepared.video.srtp_key), srtp_salt: Buffer.from(request.prepared.video.srtp_salt)},
        audio: {...request.prepared.audio, srtp_key: Buffer.from(request.prepared.audio.srtp_key), srtp_salt: Buffer.from(request.prepared.audio.srtp_salt)}}};
    this.deadline = performance.now() + (request.maximumDurationMs ?? 30000);
    this.relay = new HomeKitRtpRelay({...this.request, requestKeyFrame: owner.options.requestKeyFrame, deliveryProbe: owner.options.deliveryProbe});
    void this.relay.failure.catch(failure => this.fail(mediaFailureReason(failure)));
    this.abort = () => { void this.close(); };
    signal.addEventListener('abort', this.abort, {once: true});
    this.timer = setTimeout(this.abort, Math.max(1, this.deadline - performance.now()));
  }
  start(): Promise<void> {
    this.serial = (async () => {
      if (this.signal.aborted || this.stopped) throw error('live-start-canceled');
      await this.relay.start(); await this.replace(this.request.selected);
    })();
    return this.serial;
  }
  private fail(code: string): void {
    if (this.stopped) return;
    if (!this.lastError) {this.lastError = code; this.resolveFailure(code);}
    void this.close();
  }
  private archive(branch: Branch): void {
    if (!this.branches.delete(branch)) return;
    const sample = branch.stats();
    for (const key of ['videoPackets', 'audioPackets', 'bytes', 'fragments', 'videoFrames', 'audioFrames'] as const)
      this.totals[key] += sample[key];
    this.totals.videoReason = sample.videoReason; this.totals.videoMode = sample.videoMode; this.totals.decoder = sample.decoder;
    if (sample.liveSourceClock) this.totals.liveSourceClock = sample.liveSourceClock;
    if (sample.inputPump) {
      this.totals.inputPump = {pendingPackets: 0, pendingBytes: 0, queuedPackets: 0, inFlight: 0,
        maximumPackets: Math.max(this.totals.inputPump?.maximumPackets ?? 0, sample.inputPump.maximumPackets),
        maximumBytes: Math.max(this.totals.inputPump?.maximumBytes ?? 0, sample.inputPump.maximumBytes)};
    }
  }
  private async replace(selected: StartStreamRequest): Promise<void> {
    if (this.stopped || this.controller.signal.aborted || performance.now() >= this.deadline) throw error('live-operation-canceled');
    const id = ++this.generation, ports = await this.relay.addGeneration(String(id), selected);
    let branch: Branch | undefined;
    try {
      branch = await this.owner.liveGeneration({...this.request, selected, maximumDurationMs: Math.max(1, this.deadline - performance.now())},
        ports, this.controller.signal, code => this.fail(code));
      this.branches.add(branch);
      await this.relay.activateGeneration(String(id));
      if (this.stopped || this.controller.signal.aborted) throw error('live-operation-canceled');
      const previous = this.current; this.current = {id, branch}; this.request.selected = selected;
      if (previous) { await previous.branch.close(); this.archive(previous.branch); await this.relay.removeGeneration(String(previous.id)); }
    } catch (failure) {
      if (branch) { await branch.close(); this.archive(branch); }
      await this.relay.removeGeneration(String(id));
      // Teardown can reject an activation with generation-closed. Preserve the
      // earlier fixed encoder/transport cause instead of replacing it with cleanup.
      throw this.lastError ? error(this.lastError) : failure;
    }
  }
  reconfigure(request: ReconfigureStreamRequest, signal?: AbortSignal): Promise<void> {
    if (this.stopped || signal?.aborted || request.sessionID !== this.request.selected.sessionID) return Promise.reject(error('live-reconfigure-canceled'));
    const run = async () => {
      if (this.stopped || signal?.aborted) throw error('live-reconfigure-canceled');
      const selected = {...this.request.selected, video: {...this.request.selected.video, ...request.video}};
      validateLive({...this.request, selected});
      // A duplicate controller write does not interrupt a healthy encoder.
      if (JSON.stringify(selected.video) === JSON.stringify(this.request.selected.video)) return;
      const abort = () => { void this.close(); };
      signal?.addEventListener('abort', abort, {once: true});
      try { await this.replace(selected); } finally { signal?.removeEventListener('abort', abort); }
    };
    const result = this.serial.then(run);
    this.serial = result.catch(() => { this.fail('live-reconfiguration-failed'); });
    return result;
  }
  stats(): Readonly<BranchStats> {
    const metrics = {...this.totals};
    for (const branch of this.branches) {
      const sample = branch.stats();
      for (const key of ['videoPackets', 'audioPackets', 'bytes', 'fragments', 'videoFrames', 'audioFrames'] as const) metrics[key] += sample[key];
      if (sample.inputPump) {
        const prior = metrics.inputPump;
        metrics.inputPump = {pendingPackets: (prior?.pendingPackets ?? 0) + sample.inputPump.pendingPackets,
          pendingBytes: (prior?.pendingBytes ?? 0) + sample.inputPump.pendingBytes,
          queuedPackets: (prior?.queuedPackets ?? 0) + sample.inputPump.queuedPackets,
          inFlight: (prior?.inFlight ?? 0) + sample.inputPump.inFlight,
          maximumPackets: Math.max(prior?.maximumPackets ?? 0, sample.inputPump.maximumPackets),
          maximumBytes: Math.max(prior?.maximumBytes ?? 0, sample.inputPump.maximumBytes)};
      }
    }
    const current = this.current?.branch.stats();
    if (current) {
      metrics.encoderReadyMs = current.encoderReadyMs;
      metrics.firstAudioInputOffsetSamples = current.firstAudioInputOffsetSamples;
      metrics.firstVideoInputOffsetTicks = current.firstVideoInputOffsetTicks;
      metrics.videoReason = current.videoReason; metrics.videoMode = current.videoMode; metrics.decoder = current.decoder; if (current.liveSourceClock) metrics.liveSourceClock = current.liveSourceClock; }
    return {...metrics, generations: this.generation, relay: this.relay.stats(), ...(this.lastError ? {error: this.lastError} : {})};
  }
  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.stopped = true; clearTimeout(this.timer); this.controller.abort(); this.signal.removeEventListener('abort', this.abort);
    this.closing = (async () => {
      // Closing the relay rejects an in-flight handover immediately; no prohibited queued output is drained.
      await this.relay.close(); await this.serial.catch(() => {});
      await Promise.all([...this.branches].map(async branch => { await branch.close(); this.archive(branch); }));
      this.current = undefined; this.fullyClosed = true; this.owner.liveRetired(this);
    })();
    void this.closing.catch(() => {}); return this.closing;
  }
  proveClosed(): boolean { return this.fullyClosed && this.relay.proveClosed() && !this.branches.size; }
}

export class ReceivedMedia {
  readonly options: ReceivedMediaOptions;
  private branches = new Set<Branch>();
  private lives = new Set<LiveSession>();
  private pending = 0;
  private closed = false;
  private audioLocked = false;
  private origins: Partial<Record<'audio' | 'video', number>> = {};
  inputOffset(kind: 'audio' | 'video', packet: Buffer): number {
    return (packet.readUInt32BE(4) - this.origins[kind]!) | 0;
  }
  private audioSelected = false;
  private startup: {kind: 'video' | 'audio'; data: Buffer; at: number}[] = [];
  private startupBytes = 0;
  private parameters: H264ParameterCache;
  private observed = new H264Bounds();
  private clocks: Partial<Record<'video' | 'audio', {data: Buffer; at: number}>> = {};
  private liveClock?: LiveSourceClock;
  private liveClockError?: string;
  private identities: Partial<Record<'video' | 'audio', {ssrc: number; timestamp: number}>> = {};
  constructor(options: ReceivedMediaOptions) {
    validateAudio(options.audio);
    if (!Number.isInteger(options.video.payloadType) || options.video.payloadType < 0 || options.video.payloadType > 127
        || typeof options.requestKeyFrame !== 'function'
        || !Number.isInteger(options.maximumBranches ?? 3) || (options.maximumBranches ?? 3) < 1 || (options.maximumBranches ?? 3) > 4)
      throw error('invalid-source-media-contract');
    this.parameters = new H264ParameterCache(options.video.spropParameterSets);
    if (options.video.spropParameterSets !== undefined && !this.parameters.spropParameterSets) throw error('invalid-source-sps');
    const {requestKeyFrame, deliveryProbe, ...metadata} = options;
    this.options = {...structuredClone(metadata), requestKeyFrame, deliveryProbe};
  }
  /** Commit the first observed codec/PT while already running video-only consumers remain untouched. */
  selectAudioFormat(audio: ReceivedMediaOptions['audio']): void {
    validateAudio(audio);
    if (this.closed || this.audioLocked || this.audioSelected || this.options.audio.codec === 'disabled' || audio.codec === 'disabled') throw error('source-audio-format-locked');
    this.options.audio = structuredClone(audio); this.audioSelected = true;
  }
  pushVideo(packet: Buffer): void { this.push('video', packet); }
  pushAudio(packet: Buffer): void { this.push('audio', packet); }
  pushVideoRtcp(packet: Buffer): void { this.pushRtcp('video', packet); }
  pushAudioRtcp(packet: Buffer): void { this.pushRtcp('audio', packet); }
  private pushRtcp(kind: 'video' | 'audio', packet: Buffer): void {
    if (this.closed || kind === 'audio' && this.options.audio.codec === 'disabled') return;
    const senderReport = validateRtcp(packet), data = Buffer.from(packet);
    // Latest bounded source-clock metadata is useful to a newly joined decoder. It is not media history.
    if (senderReport) this.clocks[kind] = {data, at: performance.now()};
    if (senderReport && this.liveClock) {
      try {this.liveClock.observe(kind, data);} catch (failure) {
        this.liveClockError ??= mediaFailureReason(failure);
        for (const branch of this.branches) branch.liveClockFailed(this.liveClockError);
      }
    }
    for (const branch of this.branches) branch.send(kind, data, true);
  }
  private push(kind: 'video' | 'audio', packet: Buffer): void {
    if (this.closed) return;
    const payloadType = this.options[kind].payloadType;
    if (payloadType === undefined) return; // rejected microphone
    validateRtp(packet, payloadType);
    const identity = {ssrc: packet.readUInt32BE(8), timestamp: packet.readUInt32BE(4)}, previous = this.identities[kind];
    const rate = kind === 'video' ? 90000 : this.options.audio.codec === 'opus' ? 48000 : 8000;
    const discontinuity = previous && (previous.ssrc !== identity.ssrc || Math.abs((identity.timestamp - previous.timestamp) | 0) > rate * 10);
    if (discontinuity) {
      const clock = this.clocks[kind];
      if (clock && (previous.ssrc === identity.ssrc || reportSsrc(clock.data) !== identity.ssrc)) delete this.clocks[kind];
      this.startup = this.startup.filter(packet => packet.kind !== kind); this.startupBytes = this.startup.reduce((sum, packet) => sum + packet.data.length, 0);
      if (kind === 'video') { this.parameters.clear(); this.observed = new H264Bounds(); }
      for (const branch of this.branches) branch.sourceChanged();
    }
    this.identities[kind] = identity;
    if (discontinuity || this.origins[kind] === undefined) this.origins[kind] = identity.timestamp;
    if (kind === 'audio') this.audioLocked = true;
    else this.parameters.pushRtp(packet);
    const data = Buffer.from(packet), now = performance.now();
    this.startup.push({kind, data, at: now}); this.startupBytes += data.length;
    while (this.startup.length > 256 || this.startupBytes > 2 * 1024 * 1024 || now - this.startup[0].at > 250) {
      this.startupBytes -= this.startup.shift()!.data.length;
    }
    if (kind === 'video' && !this.options.video.source) {
      this.observed.observe(packet, this.parameterSets(), () => {
        const frame = this.startup.filter(item => item.kind === 'video' && item.data.readUInt32BE(4) === identity.timestamp);
        return !!firstCompleteIdr(frame.map(item => item.data), this.parameters.ppsId);
      });
      const bounds = this.observed.source;
      for (const branch of this.branches) branch.verifyObservedSource(bounds);
    }
    for (const branch of this.branches) branch.send(kind, data);
  }
  private sdp(ports: Ports): string {
    const v = this.options.video, a = this.options.audio;
    const lines = ['v=0', 'o=- 0 0 IN IP4 127.0.0.1', 's=Halo bounded received RTP', 'c=IN IP4 127.0.0.1', 't=0 0',
      `m=video ${ports.video} RTP/AVP ${v.payloadType}`, `a=rtpmap:${v.payloadType} H264/90000`,
      `a=fmtp:${v.payloadType} packetization-mode=1${this.parameterSets() ? `;sprop-parameter-sets=${this.parameterSets()}` : ''}`];
    if (ports.audio) lines.push(`m=audio ${ports.audio} RTP/AVP ${a.payloadType}`,
      `a=rtpmap:${a.payloadType} ${a.codec === 'opus' ? `opus/48000/${a.channels}` : 'PCMU/8000/1'}`);
    return lines.join('\r\n') + '\r\n';
  }
  private inputArgs(audio: boolean, preserveClock: boolean, refreshing: boolean): string[] {
    return ['-hide_banner', '-loglevel', 'error', '-nostdin', ...(preserveClock ? ['-copyts'] : []), '-protocol_whitelist', 'pipe,udp,rtp',
      '-threads', '1', // A delayed scheduler can deliver 500+ ms of genuine RTP in one turn.
      // Probe longer only on refresh so FFmpeg sees the new IDR and its
      // following picture. The original absolute deadline still applies.
      '-analyzeduration', refreshing ? '1000000' : '500000', '-probesize', '131072', '-max_delay', '100000', '-reorder_queue_size', '128',
      ...(audio ? ['-c:a', this.options.audio.codec === 'opus' ? 'libopus' : 'pcm_mulaw'] : []), '-f', 'sdp', '-i', 'pipe:0'];
  }
  private parameterSets(): string | undefined { return this.parameters.spropParameterSets; }
  get observedVideoBounds(): SourceVideoParameters | undefined { return this.observed.source; }
  private videoDecision(v: VideoSelection, requiredAdaptation?: string) {
    const declared = this.options.video.source, source = declared ?? this.observed.source;
    const reason = requiredAdaptation ?? (!this.parameterSets() ? 'missing-parameters'
      : !source ? this.observed.reason : adaptationReason(source, v));
    if (reason) return {copy: false, videoReason: reason};
    return {copy: true, videoReason: declared ? 'declared-bounds' : 'observed-bounds',
      observedSelection: declared ? undefined : v};
  }
  private copyStart() {
    const now = performance.now(), packets = this.startup.filter(packet => now - packet.at <= 250);
    const video = packets.filter(packet => packet.kind === 'video'), idr = firstCompleteIdr(video.map(packet => packet.data), this.parameters.ppsId);
    if (!idr) return;
    const first = video[idr.startIndex];
    return {packets: packets.filter(packet => packet.kind === 'audio' || packet.at >= first.at), idr};
  }
  private clockSnapshot(audio: boolean): SourceClockSnapshot | undefined {
    const now = performance.now(), video = this.clocks.video, sound = this.clocks.audio;
    if (!video || now - video.at > 10000 || audio && (!sound || now - sound.at > 10000)) return;
    if (!this.identities.video || reportSsrc(video.data) !== this.identities.video.ssrc
        || audio && (!this.identities.audio || reportSsrc(sound!.data) !== this.identities.audio.ssrc)) return;
    // FFmpeg's RTP muxer uses millisecond wall-clock precision. Project both genuine
    // source maps to the same millisecond anchor; whichever UDP RTCP socket is read
    // first establishes exactly the same source epoch. No media timestamp is changed.
    const milliseconds = reportNtp(video.data) * 1000n / NTP_SCALE;
    if (milliseconds <= 2208988800000n || audio && reportNtp(sound!.data) * 1000n / NTP_SCALE <= 2208988800000n) return;
    const anchor = milliseconds * NTP_SCALE / 1000n;
    return {video: projectReports(video.data, anchor, 90000),
      ...(audio ? {audio: projectReports(sound!.data, anchor, this.options.audio.codec === 'opus' ? 48000 : 8000)} : {}),
      epochUs: String((milliseconds - 2208988800000n) * 1000n)};
  }
  private async waitForClocks(signal: AbortSignal, liveDeadline?: number): Promise<SourceClockSnapshot> {
    if (this.options.audio.codec === 'disabled') throw error('source-audio-unavailable');
    // Both real RTP identities and matching sender reports are mandatory. Live
    // shares the original 2 s audio + 1 s clock budget in either arrival order.
    const deadline = liveDeadline === undefined ? performance.now() + 1000 : Math.min(liveDeadline, performance.now() + 3000);
    while (!this.closed && !signal.aborted && performance.now() < deadline) {
      const clocks = this.clockSnapshot(true); if (clocks) return clocks;
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    if (this.closed || signal.aborted) throw error('media-branch-canceled');
    if (liveDeadline !== undefined && !this.identities.audio) throw error('source-audio-unavailable');
    throw error('source-sender-clock-not-ready');
  }
  private async start(outputArgs: string[], options: {videoReason: string; observedSelection?: VideoSelection; refreshing?: boolean; audio: boolean; recording: boolean; copy: boolean; durationMs: number; signal: AbortSignal; sourceClocks?: SourceClockSnapshot; expected?: Mp4Expectation; onFailure?: (code: string) => void; liveClock?: LiveSourceClock}): Promise<Branch> {
    if (this.closed || options.signal.aborted || this.branches.size + this.pending >= (this.options.maximumBranches ?? 3)) throw error('media-branch-denied');
    if (!Number.isFinite(options.durationMs) || options.durationMs <= 0 || options.durationMs > 120000) throw error('invalid-media-deadline');
    const deadline = performance.now() + options.durationMs;
    if (options.audio) this.audioLocked = true;
    this.pending++;
    let ports: Ports | undefined, branch: Branch | undefined;
    try {
      const clocks = options.sourceClocks ?? this.clockSnapshot(options.audio);
      ports = await reserveInputs(options.audio);
      if (this.closed || options.signal.aborted) throw error('media-branch-canceled');
      await Promise.all(ports.sockets.map(socketClose));
      if (clocks && (reportSsrc(clocks.video) !== this.identities.video?.ssrc
          || options.audio && reportSsrc(clocks.audio!) !== this.identities.audio?.ssrc)) throw error('source-clock-identity-mismatch');
      // A copy branch pins only its existing bounded startup snapshot while the
      // decoder opens. Its first missing parser PTS can then be repaired from the
      // exact admitted source RTP/SR map, never an assumed frame cadence.
      const snapshotAt = performance.now();
      const admitted = options.recording && options.copy ? this.copyStart() : undefined;
      const startup = admitted?.packets;
      if (options.recording && options.copy && !admitted) throw error('copied-source-complete-idr-unavailable');
      if (startup) {
        if (!clocks || admitted!.idr.ssrc !== reportSsrc(clocks.video)) throw error('copied-source-start-timestamp-missing');
        const firstPts = (admitted!.idr.timestamp - reportTimestamp(clocks.video)) | 0;
        outputArgs = ['-bsf:v', `setts=pts='if(eq(N,0)*eq(PTS,NOPTS),${firstPts},PTS)':dts='if(eq(N,0)*eq(PTS,NOPTS),${firstPts},DTS)'`, ...outputArgs];
      }
      if (options.observedSelection && !canCopyVideo(this.observed.source, options.observedSelection))
        throw error('media-source-identity-changed');
      const remaining = deadline - performance.now();
      if (remaining <= 0) throw error('invalid-media-deadline');
      branch = new Branch(this, ports, [...this.inputArgs(options.audio, !!clocks, !!options.refreshing), ...outputArgs], this.sdp(ports),
        {...options, durationMs: remaining});
      this.branches.add(branch); await branch.waitReady();
      if (this.closed || options.signal.aborted) throw error('media-branch-canceled');
      if (clocks) {
        branch.prime('video', clocks.video); if (clocks.audio) branch.prime('audio', clocks.audio);
      }
      if (this.closed || options.signal.aborted) throw error('media-branch-canceled');
      const now = performance.now();
      if (now >= deadline) throw error('invalid-media-deadline');
      if (startup && now - snapshotAt > 250) throw error('copied-source-startup-expired');
      branch.releaseMedia();
      for (const packet of startup ?? []) branch.send(packet.kind, packet.data);
      for (const packet of this.startup) if (now - packet.at <= 250 && (!startup || packet.at > snapshotAt)) branch.send(packet.kind, packet.data);
      try { this.options.requestKeyFrame(); } catch { /* a source may already have a fresh IDR */ }
      return branch;
    } catch (failure) {
      await branch?.close(); if (ports) await Promise.all(ports.sockets.map(socketClose)); throw failure;
    } finally { this.pending--; }
  }
  async recording(request: RecordingSourceRequest, maximumDurationMs = 30000): Promise<RecordingBranch> {
    if (!Number.isFinite(maximumDurationMs) || maximumDurationMs <= 0 || maximumDurationMs > 120000)
      throw error('invalid-media-deadline');
    const deadline = performance.now() + maximumDurationMs;
    const c = request.configuration;
    const {video: v, rate, channels} = recordingMediaSelection(c, request.audioActive);
    if (request.audioActive) this.audioLocked = true;
    const sourceClocks = request.audioActive ? await this.waitForClocks(request.signal) : this.clockSnapshot(false);
    // Baseline forbids B-pictures, so an undefined first PTS has the same exact
    // source-derived DTS. Other profiles remain on the qualified encoder path.
    const headers = this.parameterSets(), initial = this.copyStart()?.idr;
    const decision = this.videoDecision(v, v.profile !== 0 ? 'recording-reorder-risk'
      : !sourceClocks ? 'missing-clock' : !initial ? 'incomplete-keyframe' : undefined);
    const {copy} = decision;
    // Mono-coded Opus frequently arrives negotiated as stereo. FFmpeg's
    // default floating-point downmix raises duplicated channels by 3 dB.
    // Average L/R at unity for this specific stereo -> mono conversion.
    const mix = this.options.audio.channels === 2 && channels === 1 ? ['-af', 'pan=mono|c0=0.5*c0+0.5*c1'] : [];
    const output = ['-map', '0:v:0', ...videoArgs(v, copy, true), ...(request.audioActive ?
      ['-map', '0:a:0', ...mix, '-c:a', 'aac', '-profile:a', 'aac_low', '-ac', String(channels), '-ar', String(rate), '-b:a', `${c.audioCodec.bitrate}k`] : ['-an']),
      '-movflags', 'empty_moov+delay_moov+default_base_moof+frag_keyframe', '-f', 'mp4', 'pipe:1'];
    const open = (clocks?: SourceClockSnapshot, refreshing = false) => this.start(output, {refreshing, audio: request.audioActive, recording: true, ...decision,
      durationMs: deadline - performance.now(), signal: request.signal, sourceClocks: clocks,
      expected: {video: {...v, fragmentLengthMs: c.mediaContainerConfiguration.fragmentLength},
        ...(request.audioActive ? {audio: {sampleRate: rate, channels}} : {})}});
    try { return await open(sourceClocks); }
    catch (failure) {
      if (!copy || !(failure instanceof Error) || !['copied-source-startup-expired',
        'copied-source-complete-idr-unavailable'].includes(failure.message)) throw failure;
      // The first decoder has already been reaped. Its timestamp filter was
      // specific to one IDR. Replace it only once, using a new complete IDR
      // and a genuine matching report on this same source and deadline.
      if (this.closed || request.signal.aborted) throw error('media-branch-canceled');
      try { this.options.requestKeyFrame(); } catch { /* the next periodic IDR may suffice */ }
      const until = Math.min(deadline, performance.now() + Math.min(2000, v.gopMs + 250));
      while (performance.now() < until) {
        if (this.closed || request.signal.aborted) throw error('media-branch-canceled');
        if (headers !== this.parameterSets() || this.identities.video?.ssrc !== initial!.ssrc)
          throw error('media-source-identity-changed');
        const fresh = this.copyStart()?.idr, clocks = this.clockSnapshot(request.audioActive);
        if (fresh && ((fresh.timestamp - initial!.timestamp) | 0) > 0 && clocks) {
          const branch = await open(clocks, true); branch.markRefreshed(); return branch;
        }
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      throw failure;
    }
  }
  async live(request: LiveMediaRequest, signal: AbortSignal): Promise<LiveBranch> {
    validateLive(request);
    if (this.options.audio.codec === 'disabled') throw error('source-audio-unavailable');
    if (this.closed || signal.aborted) throw error('media-branch-denied');
    const live = new LiveSession(this, request, signal); this.lives.add(live);
    try { await live.start(); return live; } catch (failure) { await live.close(); throw failure; }
  }
  async liveGeneration(request: LiveMediaRequest, ports: {videoPort: number; audioPort: number}, signal: AbortSignal,
    onFailure: (code: string) => void): Promise<Branch> {
    const v = validateLive(request);
    const s = request.selected, a = s.audio;
    const deadline = performance.now() + (request.maximumDurationMs ?? 30000);
    const freshClocks = await this.waitForClocks(signal, deadline);
    if (this.liveClockError) throw error(this.liveClockError);
    this.liveClock ??= new LiveSourceClock(freshClocks, this.options.audio.codec === 'opus' ? 48000 : 8000);
    const sourceClocks = this.liveClock.snapshot(), outputEpochUs = sourceClocks.epochUs;
    const output = (kind: 'video' | 'audio') => ['-payload_type', String(s[kind].pt), '-avoid_negative_ts', 'disabled',
      '-start_time_realtime', outputEpochUs,
      '-f', 'rtp', `rtp://127.0.0.1:${kind === 'video' ? ports.videoPort : ports.audioPort}?rtcpport=${kind === 'video' ? ports.videoPort : ports.audioPort}&localrtcpport=0&pkt_size=${kind === 'video' ? s.video.mtu - 10 : 1190}`];
    const decision = this.videoDecision(v);
    return this.start(['-map', '0:v:0', ...videoArgs(v, decision.copy), ...output('video'), '-map', '0:a:0',
      '-c:a', 'libopus', '-application', 'lowdelay', '-ac', '1', '-ar', String(a.sample_rate * 1000), '-frame_duration', String(a.packet_time),
      '-b:a', `${a.max_bit_rate}k`, ...output('audio')],
    {audio: true, recording: false, ...decision, durationMs: deadline - performance.now(), signal, sourceClocks, onFailure, liveClock: this.liveClock});
  }
  liveRetired(live: LiveSession): void { this.lives.delete(live); }
  retired(branch: Branch): void { this.branches.delete(branch); }
  async close(): Promise<void> {
    this.closed = true; this.startup = []; this.startupBytes = 0; this.clocks = {}; this.liveClock = undefined; this.liveClockError = undefined; this.identities = {}; this.origins = {}; this.parameters.clear(); this.observed = new H264Bounds();
    await Promise.all([...this.lives].map(live => live.close()));
    await Promise.all([...this.branches].map(branch => branch.close()));
  }
  proveClosed(): boolean { return this.closed && !this.branches.size && !this.lives.size && this.pending === 0; }
}

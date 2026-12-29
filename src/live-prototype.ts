import {createSocket} from 'node:dgram';
import {readFileSync} from 'node:fs';
import {randomInt} from 'node:crypto';
import {spawn} from 'node:child_process';
import type {CameraStreamingDelegate, PrepareStreamRequest, PrepareStreamResponse,
  PrepareStreamCallback, StreamRequestCallback, StreamingRequest, StartStreamRequest,
  SnapshotRequest, SnapshotRequestCallback} from '@homebridge/hap-nodejs';
import {SafetyError, systemClock} from './safety.ts';
import type {Clock} from './safety.ts';
import type {SessionDirector, ConsumerHandle} from './sessions.ts';

export interface LiveSender { close(): Promise<void>; proveClosed(): boolean | Promise<boolean> }
export interface LivePorts { video: number; audio: number; close(): Promise<void> }
export interface LiveSendRequest {
  prepared: PrepareStreamRequest; selected: StartStreamRequest;
  local: {video: number; audio: number}; ssrc: {video: number; audio: number};
}
export interface LiveSenderFactory {
  reserve(): Promise<LivePorts>;
  start(request: LiveSendRequest, signal: AbortSignal): Promise<LiveSender>;
}
interface Prepared {
  request: PrepareStreamRequest; ports: LivePorts; ssrc: {video: number; audio: number};
  abort: AbortController; timer: unknown; owner?: ConsumerHandle;
  sender?: LiveSender; starting?: Promise<void>; stopping?: Promise<void>;
}
const port = (v: number) => Number.isInteger(v) && v >= 1024 && v <= 65535;
function validatePrepare(request: PrepareStreamRequest): void {
  if (!request.sessionID || request.sessionID.length > 128 || request.addressVersion !== 'ipv4'
      || request.targetAddress !== '127.0.0.1' || request.sourceAddress !== '127.0.0.1')
    throw new SafetyError('synthetic-loopback-required');
  for (const channel of [request.video, request.audio]) {
    if (!port(channel.port) || channel.srtpCryptoSuite !== 0 || !Buffer.isBuffer(channel.srtp_key)
      || channel.srtp_key.length !== 16 || !Buffer.isBuffer(channel.srtp_salt) || channel.srtp_salt.length !== 14)
      throw new SafetyError('invalid-live-transport');
  }
}
function validateStart(request: StartStreamRequest): void {
  const v = request.video, a = request.audio;
  if (![[320, 180], [1280, 720]].some(([w, h]) => v.width === w && v.height === h)
      || ![15, 30].includes(v.fps) || v.codec !== 0 || v.profile !== 0 || v.packetizationMode !== 0
      || !Number.isInteger(v.max_bit_rate) || v.max_bit_rate < 64 || v.max_bit_rate > 2000
      || !Number.isInteger(v.mtu) || v.mtu < 256 || v.mtu > 1378
      || a.codec !== 'OPUS' || a.channel !== 1 || ![16, 24].includes(a.sample_rate)
      || a.packet_time !== 20 || !Number.isInteger(a.max_bit_rate) || a.max_bit_rate < 16 || a.max_bit_rate > 64
      || a.comfortNoiseEnabled || ![v.pt, a.pt].every(n => Number.isInteger(n) && n >= 96 && n <= 127))
    throw new SafetyError('unsupported-synthetic-selection');
}

/** Synthetic-only live delegate. Prepare reserves local ports, never source demand.
 * This proves ownership and encrypted media, not Apple RTCP feedback/intercom or dynamic adaptation. */
export class SyntheticLiveDelegate implements CameraStreamingDelegate {
  private director: SessionDirector;
  private cameraId: string;
  private clock: Clock;
  private factory: LiveSenderFactory;
  private duration: number;
  private pending = new Set<string>();
  private preparing = new Map<string, Promise<PrepareStreamResponse>>();
  private cleanupMs: number;
  private sessions = new Map<string, Prepared>();
  private closed = false;
  private quarantined = false;
  constructor(options: {director: SessionDirector; cameraId: string; clock?: Clock;
    factory?: LiveSenderFactory; maximumSessionMs?: number; cleanupTimeoutMs?: number}) {
    this.director = options.director; this.cameraId = options.cameraId; this.clock = options.clock ?? systemClock;
    this.factory = options.factory ?? new FFmpegSyntheticSender();
    this.duration = options.maximumSessionMs ?? 30_000;
    this.cleanupMs = options.cleanupTimeoutMs ?? 3000;
    if (!Number.isFinite(this.cleanupMs) || this.cleanupMs <= 0 || this.cleanupMs > 3000) throw new SafetyError("invalid-live-cleanup-limit");
    if (!Number.isFinite(this.duration) || this.duration <= 0 || this.duration > 120_000) throw new SafetyError('invalid-live-duration');
  }
  handleSnapshotRequest(_request: SnapshotRequest, callback: SnapshotRequestCallback): void {
    callback(new Error('synthetic-snapshot-unavailable'));
  }
  prepareStream(request: PrepareStreamRequest, callback: PrepareStreamCallback): void {
    void this.prepare(request).then(response => callback(undefined, response), () => callback(new Error('live-prepare-rejected')));
  }
  async prepare(request: PrepareStreamRequest): Promise<PrepareStreamResponse> {
    validatePrepare(request);
    if (this.closed || this.quarantined || this.sessions.size || this.pending.size) throw new SafetyError('live-unavailable');
    const operation = this.prepareNow(request);
    this.preparing.set(request.sessionID, operation);
    try { return await operation; } finally { this.preparing.delete(request.sessionID); }
  }
  private async prepareNow(request: PrepareStreamRequest): Promise<PrepareStreamResponse> {
    this.pending.add(request.sessionID);
    try {
      const ports = await this.factory.reserve();
      if (this.closed || !this.pending.has(request.sessionID)) { await ports.close(); throw new SafetyError('live-cancelled'); }
      const copy = structuredClone(request);
      copy.video.srtp_key = Buffer.from(request.video.srtp_key); copy.video.srtp_salt = Buffer.from(request.video.srtp_salt);
      copy.audio.srtp_key = Buffer.from(request.audio.srtp_key); copy.audio.srtp_salt = Buffer.from(request.audio.srtp_salt);
      const prepared: Prepared = {request: copy, ports, ssrc: {video: randomInt(1, 0x7fffffff), audio: randomInt(1, 0x7fffffff)},
        abort: new AbortController(), timer: undefined};
      this.sessions.set(request.sessionID, prepared);
      prepared.timer = this.clock.setTimeout(() => { void this.stop(request.sessionID).catch(() => {}); }, 10_000);
      return {video: {port: ports.video, ssrc: prepared.ssrc.video, srtp_key: request.video.srtp_key, srtp_salt: request.video.srtp_salt},
        audio: {port: ports.audio, ssrc: prepared.ssrc.audio, srtp_key: request.audio.srtp_key, srtp_salt: request.audio.srtp_salt}};
    } finally { this.pending.delete(request.sessionID); }
  }
  handleStreamRequest(request: StreamingRequest, callback: StreamRequestCallback): void {
    const operation = request.type === 'start' ? this.start(request) : request.type === 'stop'
      ? this.stop(request.sessionID) : Promise.reject(new Error('synthetic-reconfigure-unavailable'));
    void operation.then(() => callback(), () => callback(new Error('live-request-rejected')));
  }
  async start(request: StartStreamRequest): Promise<void> {
    validateStart(request);
    const run = this.sessions.get(request.sessionID);
    if (!run || run.starting || run.abort.signal.aborted || this.closed || this.quarantined) throw new SafetyError('live-not-prepared');
    this.clock.clearTimeout(run.timer);
    try {
      run.owner = this.director.request({id: `live-${request.sessionID}`, cameraId: this.cameraId, purpose: 'viewer',
        expiresAtMs: this.clock.now() + this.duration, policyAllowed: true});
    } catch (error) { await this.stop(request.sessionID); throw error; }
    run.owner.signal.addEventListener('abort', () => { void this.stop(request.sessionID).catch(() => {}); }, {once: true});
    run.starting = (async () => {
      await run.owner!.ready;
      if (run.abort.signal.aborted) throw new SafetyError('live-cancelled');
      await run.ports.close();
      if (run.abort.signal.aborted) throw new SafetyError('live-cancelled');
      run.sender = await this.factory.start({prepared: run.request, selected: request,
        local: {video: run.ports.video, audio: run.ports.audio}, ssrc: run.ssrc}, run.abort.signal);
      if (run.abort.signal.aborted) throw new SafetyError('live-cancelled');
    })();
    try { await run.starting; } catch (error) { await this.stop(request.sessionID); throw error; }
  }
  async stop(id: string): Promise<void> {
    this.pending.delete(id);
    const run = this.sessions.get(id);
    if (!run) {
      const preparing = this.preparing.get(id);
      if (preparing) {
        try { await this.bounded(preparing); }
        catch (error) {
          if (!(error instanceof SafetyError && error.code === 'live-cancelled')) { this.quarantined = true; throw error; }
        }
      }
      return;
    }
    if (run.stopping) return run.stopping;
    run.abort.abort(); this.clock.clearTimeout(run.timer);
    const retirement = Promise.resolve().then(async () => {
      // Release also cancels an unresolved acquire; no circular wait on readiness.
      const released = run.owner?.release();
      void released?.catch(() => {});
      try {
        await run.starting?.catch(() => {});
        await run.ports.close();
        if (run.sender) {
          await run.sender.close();
          if (!await run.sender.proveClosed()) throw new SafetyError('live-cleanup-unproved');
        }
        await released;
        this.sessions.delete(id);
      } catch (error) { this.quarantined = true; throw error; }
    });
    run.stopping = this.bounded(retirement).catch(error => { this.quarantined = true; throw error; });
    return run.stopping;
  }
  async close(): Promise<void> {
    this.closed = true; this.pending.clear();
    const results = await Promise.allSettled([...new Set([...this.sessions.keys(), ...this.preparing.keys()])].map(id => this.stop(id)));
    if (results.some(r => r.status === 'rejected')) throw new SafetyError('live-cleanup-unproved');
  }
  private bounded<T>(operation: Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const timer = this.clock.setTimeout(() => reject(new SafetyError('live-cleanup-timeout')), this.cleanupMs);
      operation.then(value => { this.clock.clearTimeout(timer); resolve(value); },
        error => { this.clock.clearTimeout(timer); reject(error); });
    });
  }
  status() { return {sessions: this.sessions.size, pending: this.pending.size, quarantined: this.quarantined}; }
}

export function assertPrivateLoopback(): void {
  const names = readFileSync('/proc/net/dev', 'utf8').split('\n').filter(line => line.includes(':')).map(line => line.split(':')[0].trim());
  if (process.env.HALO_PROTOTYPE_OFFLINE !== '1' || names.length !== 1 || names[0] !== 'lo')
    throw new SafetyError('private-offline-namespace-required');
}
async function reservePort() {
  const socket = createSocket('udp4');
  await new Promise<void>((resolve, reject) => { socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve); });
  const address = socket.address();
  let closed = false;
  return {port: address.port, close: async () => { if (closed) return; closed = true;
    await new Promise<void>(resolve => socket.close(() => resolve())); }};
}
/** Generates only testsrc2 + sine. No URL/file/camera/microphone inputs are accepted. */
export class FFmpegSyntheticSender implements LiveSenderFactory {
  async reserve(): Promise<LivePorts> {
    assertPrivateLoopback();
    const video = await reservePort();
    try { const audio = await reservePort(); return {video: video.port, audio: audio.port,
      close: async () => { await video.close(); await audio.close(); }}; }
    catch (error) { await video.close(); throw error; }
  }
  async start(request: LiveSendRequest, signal: AbortSignal): Promise<LiveSender> {
    assertPrivateLoopback(); validatePrepare(request.prepared); validateStart(request.selected);
    if (signal.aborted) throw new SafetyError('live-cancelled');
    const v = request.selected.video, a = request.selected.audio;
    const output = (kind: 'video' | 'audio') => {
      const remote = request.prepared[kind];
      return ['-srtp_out_suite', 'AES_CM_128_HMAC_SHA1_80', '-srtp_out_params',
        Buffer.concat([remote.srtp_key, remote.srtp_salt]).toString('base64'),
        `srtp://127.0.0.1:${remote.port}?rtcpport=${remote.port}&localrtpport=${request.local[kind]}&pkt_size=${kind === 'video' ? v.mtu : 1200}`];
    };
    const child = spawn('/usr/bin/ffmpeg', ['-hide_banner', '-loglevel', 'error', '-nostdin',
      '-re', '-f', 'lavfi', '-i', `testsrc2=size=${v.width}x${v.height}:rate=${v.fps}`,
      '-re', '-f', 'lavfi', '-i', `sine=frequency=440:sample_rate=${a.sample_rate * 1000}`,
      '-map', '0:v', '-c:v', 'libx264', '-threads', '1', '-profile:v', 'baseline', '-level:v', '3.1',
      '-pix_fmt', 'yuv420p', '-preset', 'ultrafast', '-tune', 'zerolatency', '-bf', '0', '-g', String(v.fps),
      '-b:v', `${v.max_bit_rate}k`, '-payload_type', String(v.pt), '-ssrc', String(request.ssrc.video), '-f', 'rtp', ...output('video'),
      '-map', '1:a', '-c:a', 'libopus', '-ac', '1', '-ar', String(a.sample_rate * 1000), '-application', 'audio',
      '-frame_duration', '20', '-b:a', `${a.max_bit_rate}k`, '-payload_type', String(a.pt), '-ssrc', String(request.ssrc.audio),
      '-f', 'rtp', ...output('audio')], {stdio: ['ignore', 'ignore', 'ignore']});
    let exited = false, stopping: Promise<void> | undefined;
    const exit = new Promise<void>(resolve => { child.once('close', () => { exited = true; resolve(); }); });
    const close = () => stopping ??= (async () => {
      if (exited) return;
      child.kill('SIGTERM');
      const timer = setTimeout(() => child.kill('SIGKILL'), 500);
      try { await exit; } finally { clearTimeout(timer); signal.removeEventListener('abort', onAbort); }
    })();
    const onAbort = () => { void close(); };
    signal.addEventListener('abort', onAbort, {once: true});
    try { await new Promise<void>((resolve, reject) => { child.once('spawn', resolve); child.once('error', reject); }); }
    catch { await close(); throw new SafetyError('synthetic-sender-failed'); }
    if (signal.aborted) { await close(); throw new SafetyError('live-cancelled'); }
    return {close, proveClosed: () => exited};
  }
}

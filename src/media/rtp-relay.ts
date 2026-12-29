import {liveMediaSelection} from './capabilities.ts';
import { createSocket } from 'node:dgram';
import type { Socket, RemoteInfo } from 'node:dgram';
import { randomInt } from 'node:crypto';
import { isIP } from 'node:net';
import { RtpPacket, RtpHeader, SrtpSession, SrtcpSession, ProtectionProfileAes128CmHmacSha1_80 } from 'werift-rtp';
import type { PrepareStreamRequest, StartStreamRequest } from '@homebridge/hap-nodejs';

type Kind = 'video' | 'audio';
type DropReason = 'invalidIngress' | 'incompleteVideoFrame' | 'invalidVideoFrame' | 'awaitingKeyframe' | 'nonmonotonicTimestamp';
type DropCounts = Record<DropReason, number>;
const emptyDrops = (): DropCounts => ({invalidIngress: 0, incompleteVideoFrame: 0, invalidVideoFrame: 0, awaitingKeyframe: 0, nonmonotonicTimestamp: 0});
/** Optional private observation only; it cannot authorize or delay a media owner. */
export interface DeliveryRtpProbe {
  pushRtp(kind: Kind, packet: Buffer): void;
  observeClock(kind: Kind, report: Buffer): void;
}
interface SenderClock { ntp: number; timestamp: number; ssrc: number }
interface Frame { timestamp: number; packets: RtpPacket[]; bytes: number; idr: boolean; valid: boolean; fu?: number; at: number }
interface Generation {
  id: string; selected: StartStreamRequest; sockets: Record<Kind, Socket>;
  sr: Partial<Record<Kind, SenderClock>>; sequence: Partial<Record<Kind, number>>; ssrc: Partial<Record<Kind, number>>;
  frame?: Frame; frames: Frame[]; audio: RtpPacket[]; stagedBytes: number; needsKeyframe: boolean;
  drops: DropCounts;
  audioRangeRelativeVideoMs?: [number, number];
  activation?: { resolve(): void; reject(error: Error): void; timer: ReturnType<typeof setTimeout> };
}
interface Channel {
  socket: Socket; rtp: SrtpSession; rtcp: SrtcpSession; sequence: number; base: number;
  lastTime?: number; lastReportAt?: number; packets: number; octets: number;
}
interface ReceiverReportObservation {
  // RFC 3550 wire units: fractionLost is out of 256; DLSR is in 1/65536 s.
  atMs: number; fractionLost: number; cumulativePacketsLost: number;
  extendedHighestSequence: number; jitterTicks: number; jitterMs: number;
  lastSenderReport: number; delaySinceLastSenderReport: number;
}
interface ReceiverFeedbackStats {
  reports: number; emptyReports: number; matchingBlocks: number; unmatchedBlocks: number;
  first?: ReceiverReportObservation; latest?: ReceiverReportObservation;
}
const emptyReceiverFeedback = (): ReceiverFeedbackStats => ({reports: 0, emptyReports: 0, matchingBlocks: 0, unmatchedBlocks: 0});
export interface HomeKitRelayStats {
  videoPackets: number; audioPackets: number; senderReports: number; receiverReports: number;
  audioRtpClockRateHz: number;
  keyFrameRequests: number; generationSwitches: number; droppedPackets: number;
  /** Fixed-size, payload-free attribution. Generation entries exist only while owned (at most two). */
  dropsByRole: {active: DropCounts; staged: DropCounts; invalidFeedback: number};
  generationDrops: {id: string; active: boolean; counts: DropCounts}[];
  /** Authenticated receiver observations about our own outgoing SSRC only, never rendering proof. */
  receiverFeedback: Record<Kind, ReceiverFeedbackStats>;
  activeGeneration?: string; closed: boolean; error?: string;
  handoverBarriers: number; handoverBarrierTimeouts: number; maximumHandoverBarrierMs: number;
  lastHandoverAudioGapMs?: number; lastHandoverVideoGapMs?: number; lastHandoverAudioOffsetMs?: number;
  blockedHandoverAudioGapMs?: number; blockedHandoverVideoGapMs?: number; blockedHandoverAudioOffsetMs?: number;
  lastActivationFailure?: { videoClock: boolean; audioClock: boolean; stagedFrames: number; stagedAudioPackets: number; stagedVideoAgeMs?: number; audioRangeRelativeVideoMs?: [number, number] };
  generationCount: number; clockReadyGenerations: number; stagedVideoBytes: number; incompleteVideoBytes: number; stagedAudioPackets: number; stagedAudioBytes: number; pendingDatagrams: number;
}
const kinds: Kind[] = ['video', 'audio'];
const rate = (kind: Kind) => kind === 'video' ? 90000 : 48000;
const delta32 = (to: number, from: number) => (to - from) | 0;
const port = (p: number) => Number.isInteger(p) && p >= 1024 && p <= 65535;
const closeSocket = async (socket: Socket) => new Promise<void>(resolve => { try { socket.close(() => resolve()); } catch { resolve(); } });
function validSelection(selected: StartStreamRequest): boolean {
  try { liveMediaSelection(selected); }
  catch { return false; }
  return !!selected.sessionID && selected.sessionID.length <= 128;
}
const bind = async (socket: Socket, p: number, address: string) => new Promise<void>((resolve, reject) => {
  const failure = (error: Error) => { socket.off('listening', ready); reject(error); };
  const ready = () => { socket.off('error', failure); resolve(); };
  socket.once('error', failure); socket.once('listening', ready); socket.bind(p, address);
});
function rtcpBlocks(bytes: Buffer): Buffer[] {
  const result: Buffer[] = [];
  for (let at = 0; at < bytes.length;) {
    if (bytes.length - at < 4 || bytes[at] >> 6 !== 2) throw new Error('invalid-rtcp');
    const length = (bytes.readUInt16BE(at + 2) + 1) * 4;
    if (length < 4 || at + length > bytes.length) throw new Error('invalid-rtcp');
    const padding = bytes[at] & 32 ? bytes[at + length - 1] : 0;
    if (bytes[at] & 32 && (!padding || padding > length - 4 || at + length !== bytes.length)) throw new Error('invalid-rtcp');
    const body = length - padding, count = bytes[at] & 31, type = bytes[at + 1];
    if (type === 200 && body < 28 + count * 24 || type === 201 && body < 8 + count * 24 || type === 206 && body < 12)
      throw new Error('invalid-rtcp');
    result.push(bytes.subarray(at, at + body)); at += length;
  }
  return result;
}
function readPacket(bytes: Buffer): RtpPacket {
  if (bytes.length < 13 || bytes.length > 65507 || bytes[0] >> 6 !== 2) throw new Error('invalid-rtp');
  let offset = 12 + (bytes[0] & 15) * 4;
  if (bytes.length < offset) throw new Error('invalid-rtp');
  if (bytes[0] & 16) { if (bytes.length < offset + 4) throw new Error('invalid-rtp'); offset += 4 + bytes.readUInt16BE(offset + 2) * 4; }
  const padding = bytes[0] & 32 ? bytes[bytes.length - 1] : 0;
  if ((bytes[0] & 32 && !padding) || offset + padding >= bytes.length) throw new Error('invalid-rtp');
  const packet = RtpPacket.deSerialize(bytes);
  // Clone only the actual payload; outbound headers are constructed afresh.
  packet.payload = Buffer.from(bytes.subarray(offset, bytes.length - padding)); return packet;
}
function h264(frame: Frame, payload: Buffer): void {
  if (!payload.length || payload[0] & 128) { frame.valid = false; return; }
  const type = payload[0] & 31;
  if (type >= 1 && type <= 23) { if (frame.fu !== undefined) frame.valid = false; if (type === 5) frame.idr = true; }
  else if (type === 24) {
    if (frame.fu !== undefined || payload.length === 1) frame.valid = false;
    let at = 1;
    while (at < payload.length) {
      if (at + 2 > payload.length) { frame.valid = false; return; }
      const size = payload.readUInt16BE(at); at += 2;
      if (!size || at + size > payload.length) { frame.valid = false; return; }
      const nal = payload[at] & 31; if (nal < 1 || nal > 23 || payload[at] & 128) frame.valid = false;
      if (nal === 5) frame.idr = true; at += size;
    }
  } else if (type === 28 && payload.length >= 3) {
    const nal = payload[1] & 31, start = !!(payload[1] & 128), end = !!(payload[1] & 64);
    if (!nal || nal > 23 || start && end || payload[1] & 32) frame.valid = false;
    const identity = (payload[0] & 224) | nal;
    if (start) { if (frame.fu !== undefined) frame.valid = false; frame.fu = identity; if (nal === 5) frame.idr = true; }
    else if (frame.fu !== identity) frame.valid = false;
    if (end) frame.fu = undefined;
  } else frame.valid = false;
}

/**
 * Stable SRTP/SRTCP ownership across replaceable, private-loopback encoder generations.
 * Each FFmpeg generation must supply audio/video Sender Reports on one common clock.
 * The outbound reports use a shared monotonic epoch; their NTP origin is a local
 * wall-clock observation, not evidence of the original Ring sensor's capture time.
 */
export class HomeKitRtpRelay {
  readonly failure: Promise<never>;
  private rejectFailure!: (error: Error) => void;
  private options: { prepared: PrepareStreamRequest; selected: StartStreamRequest; local: Record<Kind, number>; ssrc: Record<Kind, number>; requestKeyFrame(): void; deliveryProbe?: DeliveryRtpProbe };
  private channels?: Record<Kind, Channel>;
  private generations = new Map<string, Generation>();
  private active?: Generation;
  private barrier?: {generation: Generation; frames: Frame[]; audio: RtpPacket[]; bytes: number; at: number; timer: ReturnType<typeof setTimeout>};
  private started = false; private stopped = false; private retired = false; private closing?: Promise<void>;
  private epochMs?: number; private epochNtp?: number; private sourceEpoch?: number; private lastKeyframeRequest = -Infinity;
  private srTimer?: ReturnType<typeof setTimeout>;
  private reportIntervals: Record<Kind, number>;
  private pendingSends = 0;
  private counters: HomeKitRelayStats = { videoPackets: 0, audioPackets: 0, senderReports: 0, receiverReports: 0, audioRtpClockRateHz: 0,
    keyFrameRequests: 0, generationSwitches: 0, droppedPackets: 0, closed: false,
    dropsByRole: {active: emptyDrops(), staged: emptyDrops(), invalidFeedback: 0}, generationDrops: [],
    receiverFeedback: {video: emptyReceiverFeedback(), audio: emptyReceiverFeedback()},
    handoverBarriers: 0, handoverBarrierTimeouts: 0, maximumHandoverBarrierMs: 0,
    generationCount: 0, clockReadyGenerations: 0, stagedVideoBytes: 0, incompleteVideoBytes: 0, stagedAudioPackets: 0, stagedAudioBytes: 0, pendingDatagrams: 0 };
  constructor(options: HomeKitRtpRelay['options']) {
    const { prepared: p, selected: s } = options;
    if (p.addressVersion !== 'ipv4' || isIP(p.sourceAddress) !== 4 || isIP(p.targetAddress) !== 4 ||
        p.sessionID !== s.sessionID || !validSelection(s) || options.local.video === options.local.audio || options.ssrc.video === options.ssrc.audio)
      throw new Error('relay-transport-invalid');
    for (const kind of kinds) {
      const t = p[kind];
      if (!port(t.port) || !port(options.local[kind]) || t.srtpCryptoSuite !== 0 || !Buffer.isBuffer(t.srtp_key) || t.srtp_key.length !== 16 ||
          !Buffer.isBuffer(t.srtp_salt) || t.srtp_salt.length !== 14 || !Number.isInteger(options.ssrc[kind]) || options.ssrc[kind] < 1 || options.ssrc[kind] > 0xffffffff ||
          s[kind].pt < 96 || s[kind].pt > 127) throw new Error('relay-transport-invalid');
    }
    this.options = { ...options, selected: structuredClone(s), local: { ...options.local }, ssrc: { ...options.ssrc },
      prepared: { ...p, video: { ...p.video, srtp_key: Buffer.from(p.video.srtp_key), srtp_salt: Buffer.from(p.video.srtp_salt) },
        audio: { ...p.audio, srtp_key: Buffer.from(p.audio.srtp_key), srtp_salt: Buffer.from(p.audio.srtp_salt) } } };
    this.reportIntervals = { video: s.video.rtcp_interval * 1000, audio: s.audio.rtcp_interval * 1000 };
    this.counters.audioRtpClockRateHz = s.audio.sample_rate * 1000;
    this.failure = new Promise<never>((_resolve, reject) => { this.rejectFailure = reject; }); void this.failure.catch(() => {});
  }
  async start(): Promise<void> {
    if (this.started || this.stopped) throw new Error('relay-already-started'); this.started = true;
    const channels = {} as Record<Kind, Channel>;
    for (const kind of kinds) {
      const t = this.options.prepared[kind];
      const config = { profile: ProtectionProfileAes128CmHmacSha1_80, keys: { localMasterKey: t.srtp_key, localMasterSalt: t.srtp_salt,
        remoteMasterKey: t.srtp_key, remoteMasterSalt: t.srtp_salt } };
      const socket = createSocket('udp4');
      channels[kind] = { socket, rtp: new SrtpSession(config), rtcp: new SrtcpSession(config),
        sequence: randomInt(0, 65536), base: randomInt(0, 0x100000000), packets: 0, octets: 0 };
      socket.on('error', () => this.fail('relay-socket-failed'));
      socket.on('message', (bytes, remote) => this.feedback(kind, bytes, remote));
    }
    this.channels = channels;
    try { await Promise.all(kinds.map(kind => bind(channels[kind].socket, this.options.local[kind], this.options.prepared.sourceAddress))); }
    catch { await this.close(); throw new Error('relay-bind-failed'); }
    if (this.stopped) throw new Error('relay-closed');
  }
  async addGeneration(id: string, selected = this.options.selected): Promise<{ videoPort: number; audioPort: number }> {
    if (!this.channels || this.stopped || !id || id.length > 64 || this.generations.has(id) || this.generations.size >= 2 || !validSelection(selected) ||
        selected.sessionID !== this.options.selected.sessionID || selected.audio.packet_time !== this.options.selected.audio.packet_time ||
        selected.audio.channel !== this.options.selected.audio.channel || selected.audio.sample_rate !== this.options.selected.audio.sample_rate ||
        selected.audio.pt !== this.options.selected.audio.pt || selected.video.pt !== this.options.selected.video.pt)
      throw new Error('relay-generation-denied');
    const sockets = { video: createSocket('udp4'), audio: createSocket('udp4') };
    const generation: Generation = { id, selected: structuredClone(selected), sockets, sr: {}, sequence: {}, ssrc: {}, frames: [], audio: [], stagedBytes: 0, needsKeyframe: true, drops: emptyDrops() };
    this.generations.set(id, generation);
    for (const kind of kinds) {
      sockets[kind].on('error', () => this.fail('relay-generation-socket-failed'));
      sockets[kind].on('message', (bytes, remote) => {
        if (remote.address !== '127.0.0.1' || this.stopped || this.generations.get(id) !== generation) return;
        try { this.ingress(generation, kind, bytes); } catch { this.drop(generation, 'invalidIngress'); }
      });
    }
    try { await Promise.all(kinds.map(kind => bind(sockets[kind], 0, '127.0.0.1'))); }
    catch { await this.removeGeneration(id); throw new Error('relay-generation-bind-failed'); }
    if (this.stopped) { await this.removeGeneration(id); throw new Error('relay-closed'); }
    return { videoPort: sockets.video.address().port, audioPort: sockets.audio.address().port };
  }
  activateGeneration(id: string): Promise<void> {
    const generation = this.generations.get(id);
    if (!generation || this.stopped || generation.activation) return Promise.reject(new Error('relay-generation-unavailable'));
    if (this.active === generation) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.counters.lastActivationFailure = { videoClock: !!generation.sr.video, audioClock: !!generation.sr.audio,
          stagedFrames: generation.frames.length, stagedAudioPackets: generation.audio.length,
          ...(generation.audioRangeRelativeVideoMs ? { audioRangeRelativeVideoMs: generation.audioRangeRelativeVideoMs } : {}),
          ...(generation.frames.length ? { stagedVideoAgeMs: performance.now() - generation.frames[0].at } : {}) };
        generation.activation = undefined; reject(new Error('relay-generation-keyframe-clock-timeout'));
      }, 4000);
      generation.activation = { resolve, reject, timer }; this.keyframe(); this.maybeActivate(generation);
    });
  }
  private ingress(g: Generation, kind: Kind, bytes: Buffer): void {
    if (bytes.length < 4) throw new Error('relay-packet-too-short');
    if (bytes[1] >= 192 && bytes[1] <= 223) {
      for (const block of rtcpBlocks(bytes)) if (block[1] === 200 && block.length >= 28 && !g.sr[kind]) {
        const ssrc = block.readUInt32BE(4);
        if (g.ssrc[kind] !== undefined && g.ssrc[kind] !== ssrc) throw new Error('relay-clock-ssrc-mismatch');
        g.sr[kind] = { ntp: block.readUInt32BE(8) + block.readUInt32BE(12) / 0x100000000, timestamp: block.readUInt32BE(16), ssrc };
      }
      this.maybeActivate(g); return;
    }
    const p = readPacket(bytes);
    if (p.header.payloadType !== g.selected[kind].pt) throw new Error('relay-payload-type');
    if (g.ssrc[kind] !== undefined && g.ssrc[kind] !== p.header.ssrc || g.sr[kind] && g.sr[kind]!.ssrc !== p.header.ssrc) throw new Error('relay-generation-ssrc-changed');
    g.ssrc[kind] = p.header.ssrc;
    const previous = g.sequence[kind]; g.sequence[kind] = p.header.sequenceNumber;
    const discontinuity = previous !== undefined && p.header.sequenceNumber !== (previous + 1) % 65536;
    if (kind === 'audio') {
      if (this.active === g) {
        if (this.barrier && performance.now() - this.barrier.at >= 100) this.endBarrier(true);
        if (this.barrier?.generation === g) {
          this.barrier.audio.push(p); this.barrier.bytes += p.payload.length;
          if (this.barrier.audio.length > 30 || this.barrier.bytes > 2 * 1024 * 1024) this.endBarrier(true);
        } else this.forward(g, kind, p);
        // A ready replacement can wait for the old audio packet boundary while
        // the active generation keeps flowing. Re-evaluate on that boundary;
        // do not depend on a coincident packet from the candidate encoder.
        for (const candidate of this.generations.values()) if (candidate !== g && candidate.activation) this.maybeActivate(candidate);
      }
      else {
        g.audio.push(p);
        while (g.audio.length > 30 || g.audio.length > 1 && delta32(p.header.timestamp, g.audio[0].header.timestamp) > 24000) g.audio.shift();
        this.maybeActivate(g);
      }
      return;
    }
    if (discontinuity) { if (g.frame) g.frame.valid = false; g.needsKeyframe = true; this.keyframe(); }
    if (!g.frame || g.frame.timestamp !== p.header.timestamp) {
      if (g.frame) { g.needsKeyframe = true; this.drop(g, 'incompleteVideoFrame', g.frame.packets.length); }
      g.frame = { timestamp: p.header.timestamp, packets: [], bytes: 0, idr: false, valid: !discontinuity, at: performance.now() };
    }
    const frame = g.frame; frame.packets.push(p); frame.bytes += p.payload.length;
    if (frame.bytes > 2 * 1024 * 1024 || frame.packets.length > 4096) { g.frame = undefined; g.needsKeyframe = true; this.keyframe(); return; }
    h264(frame, p.payload);
    if (!p.header.marker) return;
    g.frame = undefined;
    if (!frame.valid || frame.fu !== undefined || g.needsKeyframe && !frame.idr) {
      this.drop(g, !frame.valid || frame.fu !== undefined ? 'invalidVideoFrame' : 'awaitingKeyframe', frame.packets.length); return;
    }
    if (frame.idr) g.needsKeyframe = false;
    if (this.active === g) {
      if (this.barrier && performance.now() - this.barrier.at >= 100) this.endBarrier(true);
      // A copy encoder can finish the same source IDR just before its replacement
      // transcoder. Reserve that single boundary briefly instead of rebasing an
      // obsolete picture or buffering steady playback. A stalled candidate can
      // hold at most 100 ms of actual active media before it is flushed intact.
      if (!this.barrier && frame.idr && [...this.generations.values()].some(candidate =>
          candidate !== g && candidate.activation && candidate.sr.video && candidate.sr.audio)) {
        const at = performance.now();
        this.barrier = {generation: g, frames: [], audio: [], bytes: 0, at,
          timer: setTimeout(() => { this.counters.handoverBarrierTimeouts++; this.endBarrier(true); }, 100)};
        this.counters.handoverBarriers++;
      }
      if (this.barrier?.generation === g) {
        this.barrier.frames.push(frame); this.barrier.bytes += frame.bytes;
        if (this.barrier.frames.length > 30 || this.barrier.bytes > 2 * 1024 * 1024) this.endBarrier(true);
      } else for (const packet of frame.packets) this.forward(g, 'video', packet);
    }
    else {
      if (frame.idr) { g.frames = []; g.stagedBytes = 0; }
      if (!g.frames.length && !frame.idr) return;
      g.frames.push(frame); g.stagedBytes += frame.bytes;
      if (g.stagedBytes > 2 * 1024 * 1024 || g.frames.length > 30 || frame.at - g.frames[0].at > 500) { g.frames = []; g.stagedBytes = 0; g.needsKeyframe = true; }
      this.maybeActivate(g);
    }
  }
  private time(g: Generation, kind: Kind, timestamp: number): number | undefined {
    const sr = g.sr[kind]; return sr && sr.ntp + delta32(timestamp, sr.timestamp) / rate(kind);
  }
  private position(g: Generation, kind: Kind, timestamp: number): number {
    const sr = g.sr[kind]!;
    // Integer media ticks keep an equal source access unit equal even when NTP
    // floating-point precision is coarser than a fraction of an RTP clock tick.
    return Math.round((sr.ntp - this.sourceEpoch!) * rate(kind)) + delta32(timestamp, sr.timestamp);
  }
  private maybeActivate(g: Generation): void {
    if (!g.activation || !g.frames.length || !g.sr.video || !g.sr.audio || this.stopped) return;
    const first = g.frames[0];
    if (!first.idr || performance.now() - first.at > 500) return;
    const origin = this.time(g, 'video', first.timestamp)!;
    if (g.audio.length) g.audioRangeRelativeVideoMs = [this.time(g, 'audio', g.audio[0].header.timestamp)! - origin,
      this.time(g, 'audio', g.audio.at(-1)!.header.timestamp)! - origin].map(seconds => seconds * 1000) as [number, number];
    if (!g.audio.length) return;
    const now = performance.now();
    this.epochMs ??= now; this.epochNtp ??= Date.now() / 1000 + 2208988800;
    // One authoritative source clock survives every encoder replacement. A new
    // process must not shift old content forward to whichever output packet was
    // most recently delivered. Signed source A/V phase is retained unchanged.
    this.sourceEpoch ??= origin;
    const videoTime = this.position(g, 'video', first.timestamp) / rate('video');
    const previousVideoTime = this.channels!.video.lastTime;
    if (previousVideoTime !== undefined && videoTime <= previousVideoTime) {
      // Never replay a candidate IDR behind a picture already delivered. Keep
      // the current encoder running while waiting for a genuinely newer IDR.
      this.counters.blockedHandoverVideoGapMs = (videoTime - previousVideoTime) * 1000;
      g.frames = []; g.stagedBytes = 0; g.needsKeyframe = true; this.keyframe(); return;
    }
    const previousAudioTime = this.channels!.audio.lastTime;
    const audio = g.audio.filter(packet => previousAudioTime === undefined ||
      this.position(g, 'audio', packet.header.timestamp) / rate('audio') > previousAudioTime);
    if (!audio.length) return;
    const audioTime = this.position(g, 'audio', audio[0].header.timestamp) / rate('audio');
    if (previousAudioTime !== undefined && audioTime - previousAudioTime > 2 * g.selected.audio.packet_time / 1000) {
      this.counters.blockedHandoverAudioGapMs = (audioTime - previousAudioTime) * 1000;
      this.counters.blockedHandoverVideoGapMs = (videoTime - (previousVideoTime ?? videoTime)) * 1000;
      this.counters.blockedHandoverAudioOffsetMs = (audioTime - videoTime) * 1000; return;
    }
    this.counters.lastHandoverAudioOffsetMs = (audioTime - videoTime) * 1000;
    if (previousVideoTime !== undefined) this.counters.lastHandoverVideoGapMs = (videoTime - previousVideoTime) * 1000;
    if (previousAudioTime !== undefined) this.counters.lastHandoverAudioGapMs = (audioTime - previousAudioTime) * 1000;
    this.endBarrier(false);
    this.active = g; this.counters.activeGeneration = g.id; this.counters.generationSwitches++;
    this.reportIntervals = { video: g.selected.video.rtcp_interval * 1000, audio: g.selected.audio.rtcp_interval * 1000 };
    const activation = g.activation; g.activation = undefined; clearTimeout(activation.timer);
    const frames = g.frames; g.frames = []; g.stagedBytes = 0; g.audio = [];
    for (const frame of frames) for (const packet of frame.packets) this.forward(g, 'video', packet);
    for (const packet of audio) this.forward(g, 'audio', packet);
    // Send the initial clock pair immediately instead of making a receiver wait
    // up to its selected periodic interval. Subsequent reports honor each track's
    // selected cadence; a replacement's interval takes effect at this boundary.
    this.senderReports(true); activation.resolve();
  }
  private endBarrier(replay: boolean): void {
    const barrier = this.barrier; if (!barrier) return;
    this.barrier = undefined; clearTimeout(barrier.timer);
    this.counters.maximumHandoverBarrierMs = Math.max(this.counters.maximumHandoverBarrierMs, performance.now() - barrier.at);
    if (replay && this.active === barrier.generation) {
      for (const frame of barrier.frames) for (const packet of frame.packets) this.forward(barrier.generation, 'video', packet);
      for (const packet of barrier.audio) this.forward(barrier.generation, 'audio', packet);
    }
  }
  private forward(g: Generation, kind: Kind, packet: RtpPacket): void {
    if (this.stopped || this.active !== g || this.sourceEpoch === undefined) return;
    const sourceTime = this.time(g, kind, packet.header.timestamp);
    if (sourceTime === undefined) return;
    const ticks = this.position(g, kind, packet.header.timestamp), presentation = ticks / rate(kind), c = this.channels![kind];
    if (c.lastTime !== undefined && presentation < c.lastTime - 0.00001 || kind === 'audio' && c.lastTime !== undefined && presentation <= c.lastTime) {
      this.drop(g, 'nonmonotonicTimestamp'); return;
    }
    // Round the generation's origin once, then preserve exact source tick deltas.
    // Repeated conversion through floating-point NTP must not turn 960 Opus ticks
    // into alternating 959/961-tick packet durations.
    // This relay serves classic CameraRTPStreamManagement. Its negotiated audio
    // sample rate is the outgoing wire clock, unlike the encoder's RFC 7587
    // 48 kHz clock. Rescale the actual source position, retaining real gaps and
    // signed A/V phase across generations instead of inventing packet-count time.
    const wireTicks = Math.round(ticks * this.outputRate(kind) / rate(kind));
    const timestamp = (c.base + wireTicks) >>> 0;
    const header = new RtpHeader({ ssrc: this.options.ssrc[kind], payloadType: this.options.selected[kind].pt,
      marker: packet.header.marker, sequenceNumber: c.sequence, timestamp });
    const sealed = c.rtp.encrypt(packet.payload, header);
    if (sealed.length > (kind === 'video' ? g.selected.video.mtu : 1500)) { this.fail('relay-output-exceeds-mtu'); return; }
    // Observe the exact final RTP header and encoded payload. The observer gets
    // an independent plaintext copy, never transport keys or a mutable send buffer.
    // It is synchronous and best effort; disk pressure cannot stall this path.
    if (this.options.deliveryProbe) {
      try { this.options.deliveryProbe.pushRtp(kind, new RtpPacket(header, packet.payload).serialize()); } catch { /* diagnostics cannot affect media */ }
    }
    c.sequence = (c.sequence + 1) % 65536; c.lastTime = presentation; c.packets++; c.octets += packet.payload.length;
    this.counters[kind === 'video' ? 'videoPackets' : 'audioPackets']++;
    this.send(kind, sealed);
    // If one track starts after activation, its first report must still be
    // immediate even when the other track negotiated a long periodic interval.
    // The normal activation report wins the same-turn race without duplication.
    if (c.packets === 1) queueMicrotask(() => { if (!this.stopped && c.lastReportAt === undefined) this.senderReports(); });
  }
  private send(kind: Kind, bytes: Buffer): void {
    if (this.stopped) return;
    if (this.pendingSends >= 4096) { this.fail('relay-send-backpressure'); return; }
    this.pendingSends++;
    this.channels![kind].socket.send(bytes, this.options.prepared[kind].port, this.options.prepared.targetAddress, error => {
      this.pendingSends--; if (error && !this.stopped) this.fail('relay-send-failed');
    });
  }
  private senderReports(immediate = false): void {
    clearTimeout(this.srTimer);
    if (this.stopped || this.epochMs === undefined || this.epochNtp === undefined) return;
    const now = performance.now(), elapsed = (now - this.epochMs) / 1000, ntp = this.epochNtp + elapsed;
    for (const kind of kinds) {
      const c = this.channels![kind]; if (!c.packets) continue;
      if (!immediate && c.lastReportAt !== undefined && now - c.lastReportAt < this.reportIntervals[kind]) continue;
      const sr = Buffer.alloc(28); sr[0] = 0x80; sr[1] = 200; sr.writeUInt16BE(6, 2); sr.writeUInt32BE(this.options.ssrc[kind], 4);
      sr.writeUInt32BE(Math.floor(ntp) >>> 0, 8); sr.writeUInt32BE(Math.floor((ntp % 1) * 0x100000000) >>> 0, 12);
      sr.writeUInt32BE((c.base + Math.round(elapsed * this.outputRate(kind))) >>> 0, 16);
      sr.writeUInt32BE(c.packets >>> 0, 20); sr.writeUInt32BE(c.octets >>> 0, 24);
      const name = Buffer.from('halo-one-camera'); const sdes = Buffer.alloc(Math.ceil((11 + name.length) / 4) * 4);
      sdes[0] = 0x81; sdes[1] = 202; sdes.writeUInt16BE(sdes.length / 4 - 1, 2); sdes.writeUInt32BE(this.options.ssrc[kind], 4);
      sdes[8] = 1; sdes[9] = name.length; name.copy(sdes, 10);
      const report = Buffer.concat([sr, sdes]), sealed = c.rtcp.encrypt(report);
      try { this.options.deliveryProbe?.observeClock(kind, Buffer.from(report)); } catch { /* diagnostics cannot affect media */ }
      this.send(kind, sealed); this.counters.senderReports++;
      c.lastReportAt = now;
    }
    const next = Math.min(...kinds.filter(kind => this.channels![kind].packets).map(kind =>
      this.channels![kind].lastReportAt! + this.reportIntervals[kind] - performance.now()));
    if (Number.isFinite(next)) { this.srTimer = setTimeout(() => this.senderReports(), Math.max(1, next)); this.srTimer.unref(); }
  }
  private feedback(kind: Kind, bytes: Buffer, remote: RemoteInfo): void {
    if (this.stopped || remote.address !== this.options.prepared.targetAddress || remote.port !== this.options.prepared[kind].port) return;
    try {
      const plain = this.channels![kind].rtcp.decrypt(bytes);
      for (const block of rtcpBlocks(plain)) {
        if (block[1] === 201 && block.length >= 8) {
          this.counters.receiverReports++;
          const feedback = this.counters.receiverFeedback[kind], count = block[0] & 31;
          feedback.reports++; if (!count) feedback.emptyReports++;
          for (let index = 0; index < count; index++) {
            const at = 8 + index * 24;
            if (block.readUInt32BE(at) !== this.options.ssrc[kind]) {feedback.unmatchedBlocks++; continue;}
            const jitterTicks = block.readUInt32BE(at + 12);
            const observation: ReceiverReportObservation = {atMs: performance.now(), fractionLost: block[at + 4],
              cumulativePacketsLost: block.readIntBE(at + 5, 3), extendedHighestSequence: block.readUInt32BE(at + 8),
              jitterTicks, jitterMs: jitterTicks * 1000 / this.outputRate(kind),
              lastSenderReport: block.readUInt32BE(at + 16), delaySinceLastSenderReport: block.readUInt32BE(at + 20)};
            feedback.matchingBlocks++; feedback.first ??= observation; feedback.latest = observation;
          }
        }
        const format = block[0] & 31;
        if (kind === 'video' && block[1] === 206 && block.length >= 12 &&
            (format === 1 && block.readUInt32BE(8) === this.options.ssrc.video || format === 4 && block.length >= 20 && block.readUInt32BE(12) === this.options.ssrc.video)) this.keyframe();
      }
    } catch { this.counters.droppedPackets++; this.counters.dropsByRole.invalidFeedback++; }
  }
  private drop(generation: Generation, reason: DropReason, packets = 1): void {
    // Keep the original aggregate semantics. These fixed counters do not retain
    // media, add queues, affect forwarding, or grow with retired generations.
    this.counters.droppedPackets += packets;
    this.counters.dropsByRole[this.active === generation ? 'active' : 'staged'][reason] += packets;
    generation.drops[reason] += packets;
  }
  private outputRate(kind: Kind): number {return kind === 'audio' ? this.options.selected.audio.sample_rate * 1000 : 90000;}
  private keyframe(): void {
    const now = performance.now(); if (now - this.lastKeyframeRequest < 500) return; this.lastKeyframeRequest = now;
    try { this.options.requestKeyFrame(); this.counters.keyFrameRequests++; } catch { /* next genuine IDR can still recover */ }
  }
  async removeGeneration(id: string): Promise<void> {
    const g = this.generations.get(id); if (!g) return;
    if (this.barrier?.generation === g) this.endBarrier(false);
    this.generations.delete(id);
    if (this.active === g) { this.active = undefined; this.counters.activeGeneration = undefined; }
    if (g.activation) { clearTimeout(g.activation.timer); g.activation.reject(new Error('relay-generation-closed')); g.activation = undefined; }
    if (this.barrier && ![...this.generations.values()].some(candidate => candidate !== this.active && candidate.activation && candidate.sr.video && candidate.sr.audio)) this.endBarrier(true);
    g.frame = undefined; g.frames = []; g.audio = [];
    await Promise.all(kinds.map(kind => closeSocket(g.sockets[kind])));
  }
  private fail(code: string): void {
    if (this.stopped) return; this.counters.error = code; this.rejectFailure(new Error(code)); void this.close();
  }
  close(): Promise<void> {
    return this.closing ??= (async () => {
      this.stopped = true; clearTimeout(this.srTimer);
      await Promise.all([...this.generations.keys()].map(id => this.removeGeneration(id)));
      if (this.channels) await Promise.all(kinds.map(kind => closeSocket(this.channels![kind].socket)));
      for (const kind of kinds) { this.options.prepared[kind].srtp_key.fill(0); this.options.prepared[kind].srtp_salt.fill(0); }
      this.retired = true; this.counters.closed = true;
    })();
  }
  proveClosed(): boolean { return this.retired && !this.barrier && this.generations.size === 0 && this.pendingSends === 0; }
  stats(): Readonly<HomeKitRelayStats> {
    const generations = [...this.generations.values()];
    return { ...this.counters,
      dropsByRole: {active: {...this.counters.dropsByRole.active}, staged: {...this.counters.dropsByRole.staged}, invalidFeedback: this.counters.dropsByRole.invalidFeedback},
      generationDrops: generations.map(g => ({id: g.id, active: this.active === g, counts: {...g.drops}})),
      receiverFeedback: Object.fromEntries(kinds.map(kind => {
        const feedback = this.counters.receiverFeedback[kind];
        return [kind, {...feedback, ...(feedback.first ? {first: {...feedback.first}} : {}), ...(feedback.latest ? {latest: {...feedback.latest}} : {})}];
      })) as Record<Kind, ReceiverFeedbackStats>,
      generationCount: generations.length, clockReadyGenerations: generations.filter(g => g.sr.video && g.sr.audio).length,
      stagedVideoBytes: generations.reduce((sum, g) => sum + g.stagedBytes, 0) + (this.barrier?.frames.reduce((sum, f) => sum + f.bytes, 0) ?? 0),
      incompleteVideoBytes: generations.reduce((sum, g) => sum + (g.frame?.bytes ?? 0), 0),
      stagedAudioPackets: generations.reduce((sum, g) => sum + g.audio.length, 0) + (this.barrier?.audio.length ?? 0),
      stagedAudioBytes: generations.reduce((sum, g) => sum + g.audio.reduce((bytes, packet) => bytes + packet.payload.length, 0), 0) + (this.barrier?.audio.reduce((sum, packet) => sum + packet.payload.length, 0) ?? 0),
      pendingDatagrams: this.pendingSends };
  }
}

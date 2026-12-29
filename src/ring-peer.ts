import { RTCPeerConnection, RTCRtpCodecParameters, MediaStreamTrack } from 'werift';
import type { RtpPacket, RtcpPacket, RTCIceCandidate, ConnectionState } from 'werift';
import { Subject, ReplaySubject } from 'rxjs';
import { assertOfflineWorkerBoundary } from './worker-supervisor.ts';

export interface RingSourceDescription {
  video: { payloadType: number; spropParameterSets?: string };
  audio: { codec: 'opus' | 'pcmu'; payloadType: number; channels: 1 | 2 } |
    { codec: 'disabled'; payloadType?: never; channels?: never };
}
/** Audio-bearing outputs require an actual received payload, not an SDP preference. */
export async function waitForObservedAudio(observed:Promise<void>,signal:AbortSignal,timeoutMs=2000):Promise<void> {
  if(signal.aborted)throw new Error('source-audio-cancelled');
  if(!Number.isFinite(timeoutMs)||timeoutMs<=0||timeoutMs>2000)throw new Error('invalid-source-audio-wait');
  let timer:NodeJS.Timeout|undefined;let cancel!:()=>void;
  const cancelled=new Promise<never>((_resolve,reject)=>{cancel=()=>reject(new Error('source-audio-cancelled'));});
  signal.addEventListener('abort',cancel,{once:true});
  try{
    await Promise.race([observed,cancelled,new Promise<never>((_resolve,reject)=>{timer=setTimeout(()=>reject(new Error('source-audio-unavailable')),timeoutMs);})]);
    if(signal.aborted)throw new Error('source-audio-cancelled');
  }finally{clearTimeout(timer);signal.removeEventListener('abort',cancel);}
}
/** Parse the actual negotiated answer, rather than infer payload/channel layout from camera model. */
export function parseRingAnswer(sdp: string, received?: { videoPayloadType: number; audioPayloadType?: number }): RingSourceDescription {
  if (typeof sdp !== 'string' || sdp.length > 128_000) throw new Error('invalid-ring-answer');
  const sections = sdp.replace(/\r/g, '').split(/\nm=/).slice(1).map(section => section.split('\n'));
  const find = (kind: string, codec: string) => {
    const section = sections.find(lines => lines[0].startsWith(`${kind} `));
    if (!section) return;
    const payloads = section[0].split(' ').slice(3).map(Number);
    for (const pt of payloads) {
      const expected = received && (kind === 'video' ? received.videoPayloadType : received.audioPayloadType);
      if (expected !== undefined && pt !== expected) continue;
      const line = section.find(value => value.startsWith(`a=rtpmap:${pt} `));
      const match = line && /^a=rtpmap:\d+ ([^/]+)\/(\d+)(?:\/(\d+))?$/i.exec(line);
      if (match?.[1].toLowerCase() === codec) return { payloadType: pt, rate: Number(match[2]), channels: Number(match[3] ?? 1),
        fmtp: section.find(value => value.startsWith(`a=fmtp:${pt} `))?.split(' ').slice(1).join(' ') };
    }
  };
  const video = find('video', 'h264'), opus = find('audio', 'opus'), pcmu = find('audio', 'pcmu');
  if (!video || video.rate !== 90000 || !Number.isInteger(video.payloadType) || video.payloadType < 0 || video.payloadType > 127 ||
      !video.fmtp?.split(';').some(value => value.trim() === 'packetization-mode=1')) throw new Error('unsupported-ring-video');
  const sprop = /(?:^|;)\s*sprop-parameter-sets=([^;\s]+)/.exec(video.fmtp)?.[1];
  if (sprop && (!/^[A-Za-z0-9+/=]+,[A-Za-z0-9+/=]+$/.test(sprop) || sprop.length > 4096)) throw new Error('invalid-ring-sps');
  const videoTrack = { payloadType: video.payloadType, ...(sprop ? { spropParameterSets: sprop } : {}) };
  const audioSection = sections.find(lines => lines[0].startsWith('audio '));
  // The answer describes the remote peer's direction. An absent, rejected or
  // non-sending microphone is a video-only source, never an inferred Opus track.
  if (!audioSection || audioSection[0].split(' ')[1] === '0' ||
      audioSection.includes('a=inactive') || audioSection.includes('a=recvonly')) {
    if (received?.audioPayloadType !== undefined) throw new Error('unsupported-ring-audio');
    return { video: videoTrack, audio: {codec: 'disabled'} };
  }
  const audio = opus ?? pcmu;
  if (!audio || !Number.isInteger(audio.payloadType) || audio.payloadType < 0 || audio.payloadType > 127 || ![1, 2].includes(audio.channels) ||
      opus && audio.rate !== 48000 || !opus && (audio.rate !== 8000 || audio.channels !== 1)) throw new Error('unsupported-ring-audio');
  return { video: videoTrack,
    audio: { codec: opus ? 'opus' : 'pcmu', payloadType: audio.payloadType, channels: audio.channels as 1 | 2 } };
}

/**
 * Public SDK custom-peer contract, using the same werift release/codecs as Ring's
 * default peer. Retaining RTP+RTCP and answer metadata is the only media-path change.
 * Ring session signalling/activation stays in ring-client-api. No audio DSP exists here.
 */
export class RingMediaPeer {
  readonly onVideoRtp = new Subject<RtpPacket>(); readonly onAudioRtp = new Subject<RtpPacket>();
  readonly onVideoRtcp = new Subject<RtcpPacket>(); readonly onAudioRtcp = new Subject<RtcpPacket>();
  readonly onIceCandidate = new Subject<RTCIceCandidate>(); readonly onConnectionState = new ReplaySubject<ConnectionState>(1);
  readonly speakerTrack = new MediaStreamTrack({ kind: 'audio' });
  private pc: RTCPeerConnection;
  private description?: RingSourceDescription;
  private answerSdp?: string;
  private requestVideoKeyframe?: () => Promise<void>;
  private lastKeyframeAt = -Infinity;
  private closing?: Promise<void>;
  private closed = false;
  private clocks: { video?: Buffer; audio?: Buffer } = {};
  constructor(options: { authorized: true; offline?: boolean }) {
    if (options?.authorized !== true) throw new Error('peer-authorization-required');
    if (options.offline) assertOfflineWorkerBoundary();
    this.pc = new RTCPeerConnection({
      codecs: {
        audio: [new RTCRtpCodecParameters({ mimeType: 'audio/opus', clockRate: 48000, channels: 2 }),
          new RTCRtpCodecParameters({ mimeType: 'audio/PCMU', clockRate: 8000, channels: 1, payloadType: 0 })],
        video: [new RTCRtpCodecParameters({ mimeType: 'video/H264', clockRate: 90000,
          rtcpFeedback: [{ type: 'transport-cc' }, { type: 'ccm', parameter: 'fir' }, { type: 'nack' }, { type: 'nack', parameter: 'pli' }, { type: 'goog-remb' }],
          parameters: 'packetization-mode=1;profile-level-id=640029;level-asymmetry-allowed=1' }),
        new RTCRtpCodecParameters({ mimeType: 'video/rtx', clockRate: 90000 })],
      },
      iceServers: options.offline ? [] : [
        'stun:stun.kinesisvideo.us-east-1.amazonaws.com:443', 'stun:stun.kinesisvideo.us-east-2.amazonaws.com:443',
        'stun:stun.kinesisvideo.us-west-2.amazonaws.com:443', 'stun:stun.l.google.com:19302',
        'stun:stun1.l.google.com:19302', 'stun:stun2.l.google.com:19302', 'stun:stun3.l.google.com:19302', 'stun:stun4.l.google.com:19302',
      ].map(urls => ({ urls })),
      iceTransportPolicy: 'all', bundlePolicy: 'disable',
      ...(options.offline ? { iceUseIpv6: false, iceAdditionalHostAddresses: ['127.0.0.1'] } : {}),
    });
    const audio = this.pc.addTransceiver(this.speakerTrack, { direction: 'sendrecv' });
    const video = this.pc.addTransceiver('video', { direction: 'recvonly' });
    audio.onTrack.subscribe(track => {
      track.onReceiveRtp.subscribe(packet => this.onAudioRtp.next(packet));
      track.onReceiveRtcp.subscribe(packet => {
        const bytes = packet.serialize(); if (bytes[1] === 200) this.clocks.audio = bytes;
        this.onAudioRtcp.next(packet);
      });
    });
    video.onTrack.subscribe(track => {
      track.onReceiveRtp.subscribe(packet => {
        this.requestVideoKeyframe = () => video.receiver.sendRtcpPLI(packet.header.ssrc);
        this.onVideoRtp.next(packet);
      });
      track.onReceiveRtcp.subscribe(packet => {
        const bytes = packet.serialize(); if (bytes[1] === 200) this.clocks.video = bytes;
        this.onVideoRtcp.next(packet);
      });
    });
    this.pc.onIceCandidate.subscribe(candidate => { if (candidate) this.onIceCandidate.next(candidate); });
    this.pc.connectionStateChange.subscribe(state => this.onConnectionState.next(state));
  }
  async createOffer() { const offer = await this.pc.createOffer(); await this.pc.setLocalDescription(offer); return offer; }
  async acceptAnswer(answer: { type: 'answer'; sdp: string }): Promise<void> {
    const description = parseRingAnswer(answer.sdp); await this.pc.setRemoteDescription(answer); this.description = description; this.answerSdp = answer.sdp;
  }
  async addIceCandidate(candidate: Partial<RTCIceCandidate>): Promise<void> { await this.pc.addIceCandidate(candidate); }
  get sourceDescription(): RingSourceDescription { if (!this.description) throw new Error('source-description-not-ready'); return structuredClone(this.description); }
  receivedDescription(videoPayloadType: number, audioPayloadType?: number): RingSourceDescription {
    if (!this.answerSdp) throw new Error('source-description-not-ready');
    return parseRingAnswer(this.answerSdp, { videoPayloadType, audioPayloadType });
  }
  get sourceClocks(): { video?: Buffer; audio?: Buffer } {
    return { video: this.clocks.video && Buffer.from(this.clocks.video), audio: this.clocks.audio && Buffer.from(this.clocks.audio) };
  }
  requestKeyFrame(): void {
    if (this.closed || !this.requestVideoKeyframe || performance.now() - this.lastKeyframeAt < 500) return;
    this.lastKeyframeAt = performance.now(); void this.requestVideoKeyframe().catch(() => {});
  }
  close(): void { void this.closeAndWait().catch(() => {}); }
  closeAndWait(): Promise<void> {
    return this.closing ??= this.pc.close().then(() => {
      this.closed = true;
      for (const stream of [this.onVideoRtp, this.onAudioRtp, this.onVideoRtcp, this.onAudioRtcp, this.onIceCandidate, this.onConnectionState]) stream.complete();
    });
  }
  proveClosed(): boolean { return this.closed; }
}

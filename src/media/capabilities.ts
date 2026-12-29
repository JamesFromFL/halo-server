import type {CameraRecordingConfiguration, StartStreamRequest} from '@homebridge/hap-nodejs';
import {MAX_FRAME} from '../worker-rpc.ts';

// Leave space for the serialized RPC response, iterator and chunk metadata.
// Enforce this also on the actual combined boxes before returning any packet.
export const MAX_RECORDING_CHUNK = MAX_FRAME - 1024;
export const VBV_MS = 2000;
const error = (code: string): Error => new Error(code);
export interface VideoSelection {width: number; height: number; fps: number; profile: number; level: number; bitrate: number; gopMs: number}
const rateMap = [8000, 16000, 24000, 32000, 44100, 48000];
export const profileMap = ['baseline', 'main', 'high'];
export const levelMap = ['3.1', '3.2', '4.0'];
function validateVideo(v: VideoSelection): void {
  if (![v.width, v.height, v.fps, v.profile, v.level, v.bitrate, v.gopMs].every(Number.isInteger)
      || v.width < 16 || v.height < 16 || v.width > 4096 || v.height > 4096 || v.width % 2 || v.height % 2
      || v.fps < 1 || v.fps > 60 || !profileMap[v.profile] || !levelMap[v.level]
      || v.bitrate < 32 || v.bitrate > 20_000 || v.gopMs < 100 || v.gopMs > 10_000) throw error('invalid-media-video-selection');
  const macroblocks = Math.ceil(v.width / 16) * Math.ceil(v.height / 16);
  if (macroblocks > [3600, 5120, 8192][v.level] || macroblocks * v.fps > [108000, 216000, 245760][v.level]
      || v.bitrate > [14000, 20000, 20000][v.level] * (v.profile === 2 ? 1.25 : 1))
    throw error('selected-h264-level-exceeded');
}

/** Validate the selected encoder parameters before negotiating or acquiring a recording. */
export function recordingMediaSelection(c: CameraRecordingConfiguration, audioActive: boolean) {
  if (typeof audioActive !== 'boolean') throw error('invalid-recording-audio-policy');
  const p = c.videoCodec.parameters;
  const v = {
    width: c.videoCodec.resolution[0], height: c.videoCodec.resolution[1], fps: c.videoCodec.resolution[2],
    profile: p.profile, level: p.level, bitrate: p.bitRate,
    // A shorter keyframe interval keeps negotiated fragments independently decodable.
    gopMs: Math.min(p.iFrameInterval, c.mediaContainerConfiguration.fragmentLength),
  };
  validateVideo(v);
  if (c.videoCodec.type !== 0 || c.mediaContainerConfiguration.type !== 0
      || !Number.isInteger(p.iFrameInterval) || p.iFrameInterval < 100 || p.iFrameInterval > 16000
      || !Number.isInteger(c.mediaContainerConfiguration.fragmentLength) || c.mediaContainerConfiguration.fragmentLength < 100
      || c.mediaContainerConfiguration.fragmentLength > 10000)
    throw error('unsupported-recording-container');
  const a = c.audioCodec, rate = rateMap[a.samplerate], channels = a.audioChannels ?? 1;
  if (audioActive && (a.type !== 0 || !Number.isInteger(a.samplerate) || !rate || ![1, 2].includes(channels) || !Number.isInteger(a.bitrate) || a.bitrate < 8 || a.bitrate > 512))
    throw error('unsupported-recording-audio');
  // frag_keyframe cuts on the shorter of the two controller intervals.
  // Include a frame of mux rounding, a full x264 VBV burst, AAC-LC's largest
  // 1024-sample frames (plus two for priming/rounding), and track headers.
  const spanMs = v.gopMs + Math.ceil(1000 / v.fps) + 1;
  const videoBytes = Math.ceil(v.bitrate * (spanMs + VBV_MS) / 8);
  const audioBytes = audioActive ? (Math.ceil(rate * spanMs / 1_024_000) + 2) * 768 * channels : 0;
  if (videoBytes + audioBytes + 64 * 1024 > MAX_RECORDING_CHUNK)
    throw error('recording-fragment-budget');
  return {video: v, rate, channels};
}

/** Common encoder contract for HomeKit admission, worker start and reconfiguration. */
export function liveMediaSelection(s: StartStreamRequest): VideoSelection {
  const {video: v, audio: a} = s;
  const selected = {width: v.width, height: v.height, fps: v.fps, profile: v.profile,
    level: v.level, bitrate: v.max_bit_rate, gopMs: 1000};
  validateVideo(selected);
  if (v.codec !== 0 || v.packetizationMode !== 0 || v.max_bit_rate < 64 ||
      !Number.isInteger(v.mtu) || v.mtu < 256 || v.mtu > 1378 ||
      a.codec !== 'OPUS' || ![16, 24].includes(a.sample_rate) || a.channel !== 1 ||
      ![20, 40, 60].includes(a.packet_time) || a.comfortNoiseEnabled ||
      !Number.isInteger(a.max_bit_rate) || a.max_bit_rate < 8 || a.max_bit_rate > 128 ||
      ![v.pt, a.pt].every(pt => Number.isInteger(pt) && pt >= 96 && pt <= 127) || v.pt === a.pt ||
      ![v.rtcp_interval, a.rtcp_interval].every(n => Number.isFinite(n) && n >= 0.1 && n <= 10))
    throw error('unsupported-live-selection');
  return selected;
}

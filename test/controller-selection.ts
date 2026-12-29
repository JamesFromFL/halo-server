import * as tlv from '@homebridge/hap-nodejs/dist/lib/util/tlv.js';
import {prototypeRecordingConfiguration} from '../src/homekit.ts';

export function selection(options: { fps?: number; profile?: number; width?: number; height?: number;
  level?: number; videoBitrate?: number; keyframeInterval?: number; audioBitrate?: number; audioSampleRateId?: number } = {}): string {
  const selected = tlv.decode(Buffer.from(prototypeRecordingConfiguration(), 'base64'));
  const camera = tlv.decode(selected[1]), container = tlv.decode(camera[3]);
  camera[3] = tlv.encode(1, container[1], 2, tlv.encode(1, tlv.writeUInt32(4000)));
  selected[1] = Buffer.concat(Object.entries(camera).map(([key, value]) => tlv.encode(Number(key), value)));
  const video = tlv.decode(selected[2]), params = tlv.decode(video[2]);
  const attrs = tlv.decode(video[3]);
  params[1] = Buffer.from([options.profile ?? 2]);
  params[2] = Buffer.from([options.level ?? 2]);
  if (options.videoBitrate !== undefined) params[3] = tlv.writeUInt32(options.videoBitrate);
  if (options.keyframeInterval !== undefined) params[4] = tlv.writeUInt32(options.keyframeInterval);
  attrs[1] = tlv.writeUInt16(options.width ?? 1920);
  attrs[2] = tlv.writeUInt16(options.height ?? 1080);
  attrs[3] = Buffer.from([options.fps ?? 15]);
  const encode = (parts: Record<number, Buffer>) => Buffer.concat(Object.entries(parts).map(([key, value]) => tlv.encode(Number(key), value)));
  video[2] = encode(params); video[3] = encode(attrs); selected[2] = encode(video);
  const audio = tlv.decode(selected[3]), audioParams = tlv.decode(audio[2]);
  audioParams[3] = Buffer.from([options.audioSampleRateId ?? 2]); // AAC-LC, mono, default 24 kHz, variable bitrate.
  if (options.audioBitrate !== undefined) audioParams[4] = tlv.writeUInt32(options.audioBitrate);
  audio[2] = encode(audioParams); selected[3] = encode(audio);
  return encode(selected).toString('base64');
}

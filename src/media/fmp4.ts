import {MAX_RECORDING_CHUNK} from './capabilities.ts';

/** Bounded ISO-BMFF parser for FFmpeg's empty_moov/default_base_moof output. */
export interface Mp4Track {
  id: number; kind: 'video' | 'audio'; timescale: number; codec: 'avc1' | 'mp4a';
  width?: number; height?: number; nalLength?: number;
  profileIdc?: number; levelIdc?: number; sampleRate?: number; channels?: number; audioObjectType?: number;
  duration: number; size: number; flags: number;
}
export interface FragmentTrack {
  id: number; kind: 'video' | 'audio'; samples: number; decodeTime: number;
  duration: number; timescale: number; bytes: number; keyframe: boolean;
}
export type ParsedMp4 = {kind: 'init'; data: Buffer; tracks: Mp4Track[]}
  | {kind: 'fragment'; data: Buffer; sequence: number; tracks: FragmentTrack[]};
interface Box {type: string; data: Buffer; payload: Buffer; size: number; header: number; offset: number}
export interface Mp4Expectation {
  video: {width: number; height: number; profile: number; level: number; fps: number; fragmentLengthMs: number};
  audio?: {sampleRate: number; channels: number};
}
function fail(): never { throw new Error('invalid-fragmented-mp4'); }
function need(data: Buffer, at: number, size: number): void {
  if (!Number.isSafeInteger(at) || at < 0 || at + size > data.length) fail();
}
function u32(data: Buffer, at: number) { need(data, at, 4); return data.readUInt32BE(at); }
function u64(data: Buffer, at: number) {
  need(data, at, 8); const value = data.readBigUInt64BE(at);
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) fail(); return Number(value);
}
function boxes(data: Buffer): Box[] {
  const found: Box[] = []; let at = 0;
  while (at < data.length) {
    if (found.length >= 4096) fail(); need(data, at, 8);
    const small = u32(data, at), header = small === 1 ? 16 : 8;
    const size = small === 1 ? u64(data, at + 8) : small;
    if (size < header || size > data.length - at) fail();
    found.push({type: data.toString('ascii', at + 4, at + 8), data: data.subarray(at, at + size),
      payload: data.subarray(at + header, at + size), size, header, offset: at}); at += size;
  }
  return found;
}
function one(data: Buffer, kind: string): Box {
  const values = boxes(data).filter(box => box.type === kind); if (values.length !== 1) fail(); return values[0];
}
function flags(box: Box): number { return u32(box.payload, 0) & 0xffffff; }
function descriptor(data: Buffer, at: number): {tag: number; payload: Buffer; end: number} {
  need(data, at, 2); const tag = data[at++]; let size = 0, count = 0, byte: number;
  do { need(data, at, 1); byte = data[at++]; size = size * 128 + (byte & 127); if (++count > 4) fail(); } while (byte & 128);
  need(data, at, size); return {tag, payload: data.subarray(at, at + size), end: at + size};
}
function aacConfiguration(esds: Buffer): {sampleRate: number; channels: number; audioObjectType: number} {
  // FFmpeg writes MPEG-4 ES_Descriptor -> DecoderConfigDescriptor -> AudioSpecificConfig.
  need(esds, 0, 4); if (u32(esds, 0) !== 0) fail(); const es = descriptor(esds, 4);
  if (es.tag !== 3 || es.end !== esds.length) fail(); need(es.payload, 0, 3);
  let at = 3; const flags = es.payload[2];
  if (flags & 128) at += 2;
  if (flags & 64) { need(es.payload, at, 1); at += 1 + es.payload[at]; }
  if (flags & 32) at += 2;
  const decoder = descriptor(es.payload, at); if (decoder.tag !== 4) fail(); need(decoder.payload, 0, 13);
  if (decoder.payload[0] !== 0x40 || decoder.payload[1] >> 2 !== 5) fail();
  const specific = descriptor(decoder.payload, 13); if (specific.tag !== 5) fail(); need(specific.payload, 0, 2);
  const bits = specific.payload.readUInt16BE(0), audioObjectType = bits >> 11, frequency = (bits >> 7) & 15, channels = (bits >> 3) & 15;
  const sampleRate = [96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350][frequency];
  // The negotiated recording path is AAC-LC. Extended or implicit HE-AAC must never silently pass this check.
  if (audioObjectType !== 2 || !sampleRate || ![1, 2].includes(channels)) fail();
  return {sampleRate, channels, audioObjectType};
}
function parseInit(moov: Buffer, audioActive: boolean): Mp4Track[] {
  const root = one(moov, 'moov'), children = boxes(root.payload);
  const tracks = children.filter(box => box.type === 'trak').map(trak => {
    const tkhd = one(trak.payload, 'tkhd').payload;
    const id = u32(tkhd, tkhd[0] === 1 ? 20 : 12); if (!id || tkhd[0] > 1) fail();
    const mdia = one(trak.payload, 'mdia'), mdhd = one(mdia.payload, 'mdhd').payload;
    const timescale = u32(mdhd, mdhd[0] === 1 ? 20 : 12); if (!timescale || mdhd[0] > 1) fail();
    const handler = one(mdia.payload, 'hdlr').payload.toString('ascii', 8, 12);
    const kind = handler === 'vide' ? 'video' : handler === 'soun' ? 'audio' : fail();
    const stbl = one(one(mdia.payload, 'minf').payload, 'stbl');
    const stsd = one(stbl.payload, 'stsd').payload;
    if (u32(stsd, 4) !== 1) fail();
    const entries = boxes(stsd.subarray(8)); if (entries.length !== 1) fail();
    const entry = entries[0], codec = entry.type;
    const track: Mp4Track = {id, kind, timescale, codec: kind === 'video' ? 'avc1' : 'mp4a', duration: 0, size: 0, flags: 0};
    if (codec !== track.codec) fail();
    if (kind === 'video') {
      need(entry.payload, 24, 4); track.width = entry.payload.readUInt16BE(24); track.height = entry.payload.readUInt16BE(26);
      if (!track.width || !track.height) fail();
      const avc = one(entry.payload.subarray(78), 'avcC').payload;
      need(avc, 0, 6); if (avc[0] !== 1) fail(); track.nalLength = (avc[4] & 3) + 1;
      track.profileIdc = avc[1]; track.levelIdc = avc[3];
    } else Object.assign(track, aacConfiguration(one(entry.payload.subarray(28), 'esds').payload));
    return track;
  });
  if (tracks.length !== (audioActive ? 2 : 1) || tracks.filter(t => t.kind === 'video').length !== 1
      || tracks.filter(t => t.kind === 'audio').length !== Number(audioActive)
      || new Set(tracks.map(t => t.id)).size !== tracks.length) fail();
  const trex = boxes(one(root.payload, 'mvex').payload).filter(box => box.type === 'trex');
  if (trex.length !== tracks.length) fail();
  for (const box of trex) {
    const track = tracks.find(t => t.id === u32(box.payload, 4)); if (!track) fail();
    track.duration = u32(box.payload, 12); track.size = u32(box.payload, 16); track.flags = u32(box.payload, 20);
  }
  return tracks;
}
function containsIdr(sample: Buffer, lengthSize: number): boolean {
  let at = 0, idr = false;
  while (at < sample.length) {
    need(sample, at, lengthSize); const size = sample.readUIntBE(at, lengthSize); at += lengthSize;
    if (!size) fail(); need(sample, at, size); if ((sample[at] & 31) === 5) idr = true; at += size;
  }
  return idr;
}

export class FragmentedMp4Parser {
  private buffered = Buffer.alloc(0);
  private ftyp?: Buffer;
  private tracks?: Mp4Track[];
  private moof?: Buffer;
  private sequence = 0;
  private ends = new Map<number, number>();
  private audioActive: boolean;
  private expected?: Mp4Expectation;
  private videoSamples = 0;
  private videoDurationSeconds = 0;
  readonly maximumBoxBytes: number;
  constructor(options: {audioActive: boolean; maximumBoxBytes?: number; expected?: Mp4Expectation}) {
    this.audioActive = options.audioActive; this.maximumBoxBytes = options.maximumBoxBytes ?? 8 * 1024 * 1024;
    this.expected = options.expected ? structuredClone(options.expected) : undefined;
    if (!Number.isSafeInteger(this.maximumBoxBytes) || this.maximumBoxBytes < 1024 || this.maximumBoxBytes > 32 * 1024 * 1024) fail();
  }
  feed(chunk: Buffer): ParsedMp4[] {
    if (!Buffer.isBuffer(chunk) || chunk.length > this.maximumBoxBytes || this.buffered.length + chunk.length > this.maximumBoxBytes * 2) fail();
    this.buffered = Buffer.concat([this.buffered, chunk]); const result: ParsedMp4[] = [];
    while (this.buffered.length >= 8) {
      const small = u32(this.buffered, 0), header = small === 1 ? 16 : 8;
      if (this.buffered.length < header) break;
      const size = small === 1 ? u64(this.buffered, 8) : small;
      if (size < header || size > this.maximumBoxBytes) fail();
      if (size + (this.moof?.length ?? this.ftyp?.length ?? 0) > MAX_RECORDING_CHUNK)
        throw new Error('invalid-fragmented-mp4:chunk-budget');
      if (this.buffered.length < size) break;
      const data = this.buffered.subarray(0, size); this.buffered = this.buffered.subarray(size);
      const box = boxes(data)[0];
      if (box.type === 'ftyp' && !this.ftyp && !this.tracks) { this.ftyp = Buffer.from(data); continue; }
      if (box.type === 'moov' && this.ftyp && !this.tracks) {
        this.tracks = parseInit(data, this.audioActive);
        if (this.expected) {
          const actual = this.tracks.find(track => track.kind === 'video')!, expected = this.expected.video;
          if (actual.width !== expected.width || actual.height !== expected.height
              || actual.profileIdc !== [66, 77, 100][expected.profile] || actual.levelIdc! > [31, 32, 40][expected.level]) fail();
          const audio = this.tracks.find(track => track.kind === 'audio');
          if (this.audioActive && (!audio || !this.expected.audio || audio.sampleRate !== this.expected.audio.sampleRate
              || audio.channels !== this.expected.audio.channels)) fail();
        }
        result.push({kind: 'init', data: Buffer.concat([this.ftyp, data]), tracks: this.tracks.map(t => ({...t}))}); this.ftyp = undefined; continue;
      }
      if (!this.tracks) fail();
      if (box.type === 'moof' && !this.moof) { this.moof = Buffer.from(data); continue; }
      if (box.type === 'mdat' && this.moof) {
        const moof = this.moof; this.moof = undefined;
        result.push(this.fragment(moof, data)); continue;
      }
      if (box.type === 'mfra' && !this.moof) continue; // Optional terminal random-access index, not media.
      fail();
    }
    return result;
  }
  private fragment(moofBytes: Buffer, mdatBytes: Buffer): ParsedMp4 {
    const moof = one(moofBytes, 'moof'), mdat = one(mdatBytes, 'mdat');
    const sequence = u32(one(moof.payload, 'mfhd').payload, 4);
    if (sequence !== this.sequence + 1 || !mdat.payload.length) fail();
    const tracks: FragmentTrack[] = [], ranges: [number, number][] = [];
    for (const traf of boxes(moof.payload).filter(box => box.type === 'traf')) {
      const tfhd = one(traf.payload, 'tfhd'), f = flags(tfhd), id = u32(tfhd.payload, 4);
      const track = this.tracks!.find(t => t.id === id); if (!track || tracks.some(t => t.id === id)) fail();
      // Require moof-relative offsets. Absolute file offsets are not safe in a streaming branch.
      if (!(f & 0x020000) || f & 1) fail();
      let at = 8; if (f & 2) at += 4;
      const duration = f & 8 ? u32(tfhd.payload, at) : track.duration; if (f & 8) at += 4;
      const size = f & 16 ? u32(tfhd.payload, at) : track.size; if (f & 16) at += 4;
      const sampleFlags = f & 32 ? u32(tfhd.payload, at) : track.flags;
      const tfdt = one(traf.payload, 'tfdt').payload;
      if (tfdt[0] > 1) fail(); const decodeTime = tfdt[0] === 1 ? u64(tfdt, 4) : u32(tfdt, 4);
      if (decodeTime < (this.ends.get(id) ?? 0)) fail();
      let samples = 0, elapsed = 0, bytes = 0, keyframe = track.kind === 'audio';
      for (const trun of boxes(traf.payload).filter(box => box.type === 'trun')) {
        const f = flags(trun), count = u32(trun.payload, 4); if (!count || count > 100_000 || !(f & 1)) fail();
        need(trun.payload, 8, 4); let offset = trun.payload.readInt32BE(8) - moofBytes.length - mdat.header;
        let pos = 12, firstFlags = sampleFlags;
        if (f & 4) { firstFlags = u32(trun.payload, pos); pos += 4; }
        for (let n = 0; n < count; n++) {
          const d = f & 0x100 ? u32(trun.payload, pos) : duration; if (f & 0x100) pos += 4;
          const s = f & 0x200 ? u32(trun.payload, pos) : size; if (f & 0x200) pos += 4;
          const sf = f & 0x400 ? u32(trun.payload, pos) : n === 0 ? firstFlags : sampleFlags; if (f & 0x400) pos += 4;
          if (f & 0x800) { need(trun.payload, pos, 4); pos += 4; }
          if (!d || !s) fail(); need(mdat.payload, offset, s);
          if (samples === 0 && track.kind === 'video') {
            keyframe = !(sf & 0x10000) && containsIdr(mdat.payload.subarray(offset, offset + s), track.nalLength!);
            if (!keyframe) fail();
          }
          if (ranges.length >= 100_000) fail();
          ranges.push([offset, offset + s]); offset += s; elapsed += d; bytes += s; samples++;
        }
        if (pos !== trun.payload.length) fail();
      }
      if (!samples) fail(); this.ends.set(id, decodeTime + elapsed);
      if (track.kind === 'video' && this.expected) {
        const expected = this.expected.video, durationMs = elapsed * 1000 / track.timescale;
        // One frame of mux rounding is allowed; a longer GOP or excessive frame rate is not.
        if (durationMs > expected.fragmentLengthMs + 1000 / expected.fps + 1) throw new Error('invalid-fragmented-mp4:fragment-duration', {cause: {durationMs, samples, decodeTime}});
        this.videoSamples += samples; this.videoDurationSeconds += elapsed / track.timescale;
        // Variable cadence may straddle the last fragment boundary. Check the cumulative
        // sample rate with one boundary sample, rather than misclassifying a short final tail.
        if (this.videoSamples > this.videoDurationSeconds * expected.fps + 1.0001) fail();
      }
      tracks.push({id, kind: track.kind, samples, decodeTime, duration: elapsed, timescale: track.timescale, bytes, keyframe});
    }
    if (tracks.length !== this.tracks!.length) throw new Error('invalid-fragmented-mp4:missing-fragment-track');
    ranges.sort((a, b) => a[0] - b[0]); let end = 0;
    for (const range of ranges) { if (range[0] !== end) fail(); end = range[1]; }
    if (end !== mdat.payload.length) fail();
    this.sequence = sequence;
    return {kind: 'fragment', data: Buffer.concat([moofBytes, mdatBytes]), sequence, tracks};
  }
  end(): void { if (this.buffered.length || this.moof || !this.tracks || this.sequence === 0) fail(); }
}

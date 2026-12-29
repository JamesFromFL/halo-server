/** Bounded H.264 decoding metadata, never a video or pre-event buffer. */
const MAX_PARAMETER_BYTES = 4096;
const MAX_RTP_BYTES = 65507;

interface Parameter { nal: Buffer; id: number; spsId?: number }
interface Fragment {
  header: number;
  timestamp: number;
  nextSequence: number;
  bytes: Buffer;
  length: number;
}

function invalid(): never { throw new Error('invalid-h264-parameter-metadata'); }

export function rbsp(nal: Buffer): Buffer {
  if (nal.length > MAX_PARAMETER_BYTES) invalid();
  const bytes: number[] = [];
  let zeros = 0;
  for (let at = 1; at < nal.length; at++) {
    const value = nal[at];
    if (zeros >= 2 && value === 3) {
      if (at + 1 === nal.length || nal[at + 1] > 3) invalid();
      zeros = 0;
      continue;
    }
    bytes.push(value);
    zeros = value === 0 ? zeros + 1 : 0;
  }
  return Buffer.from(bytes);
}

function parameter(nal: Buffer): Parameter | undefined {
  if (!nal.length || nal[0] & 0x80) invalid();
  const type = nal[0] & 31;
  if (type < 1 || type > 23) invalid();
  if (type !== 7 && type !== 8) return;
  if (nal.length > MAX_PARAMETER_BYTES || !(nal[0] & 0x60)) invalid();
  const data = rbsp(nal);
  let bit = type === 7 ? 24 : 0;
  const ue = (): number => {
    let zeros = 0;
    while (true) {
      if (bit >= data.length * 8 || zeros > 8) invalid();
      const value = (data[bit >> 3] >> (7 - (bit++ & 7))) & 1;
      if (value) break;
      zeros++;
    }
    let value = 0;
    for (let at = 0; at < zeros; at++) {
      if (bit >= data.length * 8) invalid();
      value = value * 2 + ((data[bit >> 3] >> (7 - (bit++ & 7))) & 1);
    }
    return 2 ** zeros - 1 + value;
  };
  const id = ue();
  if (id > (type === 7 ? 31 : 255)) invalid();
  const spsId = type === 8 ? ue() : undefined;
  if (spsId !== undefined && spsId > 31) invalid();
  return {nal: Buffer.from(nal), id, spsId};
}

function payload(packet: Buffer): {data: Buffer; sequence: number; timestamp: number; ssrc: number; pt: number; marker: boolean} {
  if (!Buffer.isBuffer(packet) || packet.length < 13 || packet.length > MAX_RTP_BYTES || packet[0] >> 6 !== 2) invalid();
  let offset = 12 + (packet[0] & 15) * 4;
  if (offset > packet.length) invalid();
  if (packet[0] & 16) {
    if (offset + 4 > packet.length) invalid();
    offset += 4 + packet.readUInt16BE(offset + 2) * 4;
  }
  let end = packet.length;
  if (packet[0] & 32) {
    const padding = packet.at(-1)!;
    if (!padding || padding > end - offset) invalid();
    end -= padding;
  }
  if (offset >= end) invalid();
  return {data: packet.subarray(offset, end), sequence: packet.readUInt16BE(2), timestamp: packet.readUInt32BE(4),
    ssrc: packet.readUInt32BE(8), pt: packet[1] & 127, marker: !!(packet[1] & 128)};
}

/**
 * Keeps only the latest SPS/PPS pair and at most one 4 KiB parameter FU-A assembly.
 * Invalid/truncated packets are ignored and discard the partial assembly. No VCL
 * payload is retained. A different SSRC/PT invalidates the previous source's pair.
 */
export class H264ParameterCache {
  private sps: Parameter | undefined;
  private pps: Parameter | undefined;
  private fragment: Fragment | undefined;
  private source: {ssrc: number; pt: number} | undefined;

  constructor(initialSprop?: string) {
    if (initialSprop === undefined) return;
    try {
      if (typeof initialSprop !== 'string' || initialSprop.length > 2 * Math.ceil(MAX_PARAMETER_BYTES / 3) * 4 + 1) invalid();
      const encoded = initialSprop.split(',');
      if (encoded.length !== 2) invalid();
      const values = encoded.map(value => {
        if (!/^[A-Za-z0-9+/]+={0,2}$/.test(value) || value.length % 4 === 1) invalid();
        const bytes = Buffer.from(value, 'base64');
        const canonical = bytes.toString('base64');
        if (canonical.replace(/=+$/, '') !== value.replace(/=+$/, '') || value.includes('=') && value !== canonical) invalid();
        return parameter(bytes);
      });
      if (!values[0] || (values[0].nal[0] & 31) !== 7 || !values[1] || (values[1].nal[0] & 31) !== 8
          || values[1].spsId !== values[0].id) invalid();
      [this.sps, this.pps] = values;
    } catch { this.clear(); }
  }

  get ppsId(): number | undefined { return this.pps?.id; }

  get spropParameterSets(): string | undefined {
    return this.sps && this.pps && this.pps.spsId === this.sps.id
      ? `${this.sps.nal.toString('base64')},${this.pps.nal.toString('base64')}` : undefined;
  }

  clear(): void { this.sps = undefined; this.pps = undefined; this.fragment = undefined; this.source = undefined; }

  pushRtp(packet: Buffer): void {
    try {
      const rtp = payload(packet);
      if (this.source && (this.source.ssrc !== rtp.ssrc || this.source.pt !== rtp.pt)) this.clear();
      this.source = {ssrc: rtp.ssrc, pt: rtp.pt};
      const {data} = rtp, type = data[0] & 31;
      if (data[0] & 0x80) invalid();
      if (type >= 1 && type <= 23) {
        this.fragment = undefined;
        this.commit(parameter(data));
      } else if (type === 24) {
        this.fragment = undefined;
        const values: Parameter[] = [];
        let at = 1, count = 0;
        while (at < data.length) {
          if (at + 2 > data.length || ++count > 256) invalid();
          const length = data.readUInt16BE(at); at += 2;
          if (!length || at + length > data.length) invalid();
          const value = parameter(data.subarray(at, at + length));
          if (value) values.push(value);
          at += length;
        }
        if (!count) invalid();
        // Validate the whole aggregate before committing any new parameter.
        for (const value of values) this.commit(value);
      } else if (type === 28) {
        if (data.length < 3 || data[1] & 32 || (data[1] & 0xc0) === 0xc0) invalid();
        const nalType = data[1] & 31, start = !!(data[1] & 128), end = !!(data[1] & 64);
        if (nalType < 1 || nalType > 23 || rtp.marker && !end) invalid();
        // VCL and other non-parameter FUs never allocate an assembly.
        if (nalType !== 7 && nalType !== 8) { this.fragment = undefined; return; }
        const header = (data[0] & 0xe0) | nalType;
        if (start) {
          if (data.length - 1 > MAX_PARAMETER_BYTES) invalid();
          const bytes = Buffer.alloc(MAX_PARAMETER_BYTES);
          bytes[0] = header; data.copy(bytes, 1, 2);
          this.fragment = {header, timestamp: rtp.timestamp, nextSequence: (rtp.sequence + 1) & 65535, bytes, length: data.length - 1};
          return;
        }
        const fragment = this.fragment;
        if (!fragment || fragment.header !== header || fragment.timestamp !== rtp.timestamp || fragment.nextSequence !== rtp.sequence) invalid();
        if (fragment.length + data.length - 2 > MAX_PARAMETER_BYTES) invalid();
        data.copy(fragment.bytes, fragment.length, 2); fragment.length += data.length - 2;
        fragment.nextSequence = (rtp.sequence + 1) & 65535;
        if (end) { this.fragment = undefined; this.commit(parameter(fragment.bytes.subarray(0, fragment.length))); }
      } else invalid();
    } catch { this.fragment = undefined; }
  }

  private commit(value: Parameter | undefined): void {
    if (!value) return;
    if ((value.nal[0] & 31) === 7) this.sps = value;
    else this.pps = value;
  }
}

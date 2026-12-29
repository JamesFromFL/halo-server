interface Rtp {
  payload: Buffer; sequence: number; timestamp: number; ssrc: number; pt: number; marker: boolean;
}
interface Fragment { header: number; prefix: Buffer; length: number }
interface AccessUnit {
  startIndex: number; endIndex: number; timestamp: number; ssrc: number; pt: number;
  expectedPps?: number; sequence: number; broken: boolean; ended: boolean; idrSlices: number; fragment?: Fragment;
}
export interface CompleteIdr { startIndex: number; endIndex: number; timestamp: number; ssrc: number }
function invalid(): never { throw new Error('invalid-h264-access-unit'); }

function parseRtp(packet: Buffer): Rtp {
  if (!Buffer.isBuffer(packet) || packet.length < 13 || packet.length > 65507 || packet[0] >> 6 !== 2) invalid();
  let at = 12 + (packet[0] & 15) * 4;
  if (at > packet.length) invalid();
  if (packet[0] & 16) {
    if (at + 4 > packet.length) invalid();
    at += 4 + packet.readUInt16BE(at + 2) * 4;
  }
  let end = packet.length;
  if (packet[0] & 32) {
    const length = packet.at(-1)!;
    if (!length || length > end - at) invalid();
    end -= length;
  }
  if (at >= end) invalid();
  return {payload: packet.subarray(at, end), sequence: packet.readUInt16BE(2), timestamp: packet.readUInt32BE(4),
    ssrc: packet.readUInt32BE(8), pt: packet[1] & 127, marker: !!(packet[1] & 128)};
}

/** Only the slice prefix is inspected; this is not a complete H.264 bitstream validator. */
function slicePrefix(nal: Buffer): {firstMacroblock: number; pps: number} {
  if (nal.length < 2 || (nal[0] & 31) !== 5 || !(nal[0] & 0x60)) invalid();
  const bytes: number[] = []; let zeros = 0;
  for (let at = 1; at < nal.length && bytes.length < 16; at++) {
    const value = nal[at];
    if (zeros >= 2 && value === 3) {
      if (at + 1 >= nal.length || nal[at + 1] > 3) invalid();
      zeros = 0; continue;
    }
    bytes.push(value); zeros = value === 0 ? zeros + 1 : 0;
  }
  let bit = 0;
  const ue = () => {
    let zeros = 0;
    while (true) {
      if (bit >= bytes.length * 8 || zeros > 31) invalid();
      if ((bytes[bit >> 3] >> (7 - (bit++ & 7))) & 1) break;
      zeros++;
    }
    let result = 0;
    for (let at = 0; at < zeros; at++) {
      if (bit >= bytes.length * 8) invalid();
      result = result * 2 + ((bytes[bit >> 3] >> (7 - (bit++ & 7))) & 1);
    }
    return 2 ** zeros - 1 + result;
  };
  const firstMacroblock = ue(), type = ue(), pps = ue();
  if (firstMacroblock > 0x100000 || ![2, 4, 7, 9].includes(type) || pps > 255) invalid();
  return {firstMacroblock, pps};
}

function nal(unit: AccessUnit, data: Buffer): void {
  if (!data.length || data[0] & 128) invalid();
  const type = data[0] & 31;
  if (type < 1 || type > 23) invalid();
  if ([1, 2, 3, 4, 19, 20, 21].includes(type)) invalid(); // Mixed/non-IDR VCL cannot establish an IDR recovery point.
  if (type === 5) {
    const slice = slicePrefix(data);
    if (!unit.idrSlices && slice.firstMacroblock !== 0 || unit.expectedPps !== undefined && unit.expectedPps !== slice.pps) invalid();
    unit.idrSlices++;
  }
}

function ingest(unit: AccessUnit, packet: Rtp): void {
  const data = packet.payload, type = data[0] & 31;
  if (data[0] & 128 || unit.ended) invalid();
  if (type >= 1 && type <= 23) {
    if (unit.fragment) invalid();
    nal(unit, data);
  } else if (type === 24) {
    if (unit.fragment) invalid();
    let at = 1, count = 0;
    while (at < data.length) {
      if (at + 2 > data.length || ++count > 256) invalid();
      const length = data.readUInt16BE(at); at += 2;
      if (!length || at + length > data.length) invalid();
      nal(unit, data.subarray(at, at + length)); at += length;
    }
    if (!count) invalid();
  } else if (type === 28) {
    if (data.length < 3 || data[1] & 32 || (data[1] & 0xc0) === 0xc0) invalid();
    const original = data[1] & 31, start = !!(data[1] & 128), end = !!(data[1] & 64);
    if (original < 1 || original > 23 || packet.marker && !end) invalid();
    const header = (data[0] & 0xe0) | original;
    if (start) {
      if (unit.fragment) invalid();
      const prefix = Buffer.alloc(32); prefix[0] = header;
      const length = Math.min(data.length - 2, 31); data.copy(prefix, 1, 2, 2 + length);
      unit.fragment = {header, prefix, length: length + 1};
    } else {
      const fragment = unit.fragment;
      if (!fragment || fragment.header !== header) invalid();
      const length = Math.min(data.length - 2, 32 - fragment.length);
      data.copy(fragment.prefix, fragment.length, 2, 2 + length); fragment.length += length;
      if (end) { nal(unit, fragment.prefix.subarray(0, fragment.length)); unit.fragment = undefined; }
    }
  } else invalid();
  if (packet.marker) { if (unit.fragment) invalid(); unit.ended = true; }
}

/**
 * Find one complete IDR in an unchanged, bounded input snapshot. No frame bytes
 * escape this call. A first IDR slice must begin at macroblock zero; merely seeing
 * an IDR continuation or a marker is insufficient evidence of a recovery point.
 */
export function firstCompleteIdr(packets: Buffer[], expectedPps?: number): CompleteIdr | undefined {
  if (!Array.isArray(packets) || !packets.length || packets.length > 256) return;
  let unit: AccessUnit | undefined;
  const complete = (): CompleteIdr | undefined => unit && !unit.broken && unit.ended && !unit.fragment && unit.idrSlices > 0
    ? {startIndex: unit.startIndex, endIndex: unit.endIndex, timestamp: unit.timestamp, ssrc: unit.ssrc} : undefined;
  for (let index = 0; index < packets.length; index++) {
    let packet: Rtp;
    try { packet = parseRtp(packets[index]); }
    catch { if (unit) { unit.broken = true; unit.fragment = undefined; } continue; }
    const boundary = !unit || packet.timestamp !== unit.timestamp || packet.ssrc !== unit.ssrc || packet.pt !== unit.pt;
    if (boundary) {
      const found = complete(); if (found) return found;
      const previous = unit;
      unit = {expectedPps, startIndex: index, endIndex: index, timestamp: packet.timestamp, ssrc: packet.ssrc, pt: packet.pt,
        sequence: packet.sequence, broken: !!previous && previous.ssrc === packet.ssrc && previous.pt === packet.pt
          && ((packet.sequence - previous.sequence) & 65535) !== 1, ended: false, idrSlices: 0};
    } else {
      if (((packet.sequence - unit!.sequence) & 65535) !== 1) unit!.broken = true;
      unit!.sequence = packet.sequence; unit!.endIndex = index;
    }
    try { ingest(unit!, packet); }
    catch { unit!.broken = true; unit!.fragment = undefined; }
  }
  return complete();
}

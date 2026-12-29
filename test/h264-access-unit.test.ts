import test from 'node:test';
import assert from 'node:assert/strict';
import { firstCompleteIdr } from '../src/media/h264-access-unit.ts';

function ue(...values: number[]): Buffer {
  const bits = values.map(value => { const code = (value + 1).toString(2); return '0'.repeat(code.length - 1) + code; }).join('') + '1';
  return Buffer.from(bits.padEnd(Math.ceil(bits.length / 8) * 8, '0').match(/.{8}/g)!.map(value => parseInt(value, 2)));
}
const idr = (first = 0) => Buffer.concat([Buffer.from([0x65]), ue(first, 2, 0), Buffer.from([0x22, 0x33])]);
const sps = Buffer.from([0x67, 0x42, 0, 0x1e, 0x80]), pps = Buffer.from([0x68, 0xc0]);
function rtp(payload: Buffer, sequence = 0, timestamp = 3000, marker = true, ssrc = 7, pt = 96): Buffer {
  const header = Buffer.alloc(12); header[0] = 0x80; header[1] = pt | (marker ? 128 : 0);
  header.writeUInt16BE(sequence, 2); header.writeUInt32BE(timestamp, 4); header.writeUInt32BE(ssrc, 8);
  return Buffer.concat([header, payload]);
}
function stap(...nals: Buffer[]): Buffer {
  return Buffer.concat([Buffer.from([0x78]), ...nals.flatMap(nal => { const size = Buffer.alloc(2); size.writeUInt16BE(nal.length); return [size, nal]; })]);
}
function fu(nal: Buffer, at: number, end: number, first: boolean, last: boolean): Buffer {
  return Buffer.concat([Buffer.from([(nal[0] & 0xe0) | 28, (nal[0] & 31) | (first ? 128 : 0) | (last ? 64 : 0)]), nal.subarray(at, end)]);
}

test('single NAL and STAP-A IDRs qualify from the first slice, with inclusive original indices', () => {
  assert.deepEqual(firstCompleteIdr([rtp(idr())]), {startIndex: 0, endIndex: 0, timestamp: 3000, ssrc: 7});
  assert.deepEqual(firstCompleteIdr([rtp(stap(sps, pps, idr()))]), {startIndex: 0, endIndex: 0, timestamp: 3000, ssrc: 7});
  const packets = [rtp(Buffer.from([0x41, 0xe0]), 10, 0), rtp(sps, 11, 9000, false), rtp(pps, 12, 9000, false), rtp(idr(), 13, 9000)];
  assert.deepEqual(firstCompleteIdr(packets), {startIndex: 1, endIndex: 3, timestamp: 9000, ssrc: 7});
});

test('a first slice beginning above macroblock zero cannot pretend a truncated AU is complete', () => {
  assert.equal(firstCompleteIdr([rtp(idr(1))]), undefined);
  assert.equal(firstCompleteIdr([rtp(stap(sps, pps, idr(20)))]), undefined);
  assert.deepEqual(firstCompleteIdr([rtp(idr(), 1, 3000, false), rtp(idr(12), 2)]),
    {startIndex: 0, endIndex: 1, timestamp: 3000, ssrc: 7});
});

test('complete FU-A IDR requires start, contiguous fragments, final end and marker', () => {
  const value = idr();
  const packets = [rtp(fu(value, 1, 2, true, false), 65535, 3000, false), rtp(fu(value, 2, value.length, false, true), 0)];
  assert.deepEqual(firstCompleteIdr(packets), {startIndex: 0, endIndex: 1, timestamp: 3000, ssrc: 7});
  assert.equal(firstCompleteIdr(packets.slice(1)), undefined);
  assert.equal(firstCompleteIdr(packets.slice(0, 1)), undefined);
  const noMarker = Buffer.from(packets[1]); noMarker[1] &= 127;
  assert.equal(firstCompleteIdr([packets[0], noMarker]), undefined);
});

test('FU-A slice header may span packets without retaining full frames', () => {
  const value = idr();
  const packets = [rtp(fu(value, 1, 2, true, false), 1, 3000, false),
    rtp(fu(value, 2, 3, false, false), 2, 3000, false), rtp(fu(value, 3, value.length, false, true), 3)];
  assert.deepEqual(firstCompleteIdr(packets), {startIndex: 0, endIndex: 2, timestamp: 3000, ssrc: 7});
  const missing = [packets[0], packets[2]]; assert.equal(firstCompleteIdr(missing), undefined);
  assert.equal(firstCompleteIdr([packets[0], packets[0], packets[1], packets[2]]), undefined);
});

test('a malformed, unfinished or interleaved FU invalidates its whole AU', () => {
  const value = idr(), start = rtp(fu(value, 1, 2, true, false), 1, 3000, false);
  const end = rtp(fu(value, 2, value.length, false, true), 3);
  for (const middle of [rtp(fu(value, 1, 2, true, false), 2, 3000, false), rtp(sps, 2, 3000, false),
    rtp(stap(pps), 2, 3000, false), rtp(Buffer.from([0x7c, 0xc5, 0xb8]), 2, 3000, false),
    rtp(Buffer.from([0x7c, 0x65, 0xb8]), 2, 3000, false)]) {
    assert.equal(firstCompleteIdr([start, middle, end]), undefined);
  }
  const earlyMarker = Buffer.from(start); earlyMarker[1] |= 128;
  assert.equal(firstCompleteIdr([earlyMarker, rtp(fu(value, 2, value.length, false, true), 2)]), undefined);
  const differentHeader = rtp(Buffer.from([0x5c, 0x45, 0x22]), 2);
  assert.equal(firstCompleteIdr([start, differentHeader]), undefined);
});

test('timestamp, SSRC, payload type and sequence changes cannot combine an AU', () => {
  const value = idr(), start = rtp(fu(value, 1, 2, true, false), 1, 3000, false);
  for (const end of [rtp(fu(value, 2, value.length, false, true), 2, 6000),
    rtp(fu(value, 2, value.length, false, true), 2, 3000, true, 8),
    rtp(fu(value, 2, value.length, false, true), 2, 3000, true, 7, 97),
    rtp(fu(value, 2, value.length, false, true), 3)]) assert.equal(firstCompleteIdr([start, end]), undefined);
  assert.equal(firstCompleteIdr([rtp(idr(), 1, 3000, false), rtp(idr(1), 3)]), undefined);
});

test('damaged or truncated first AU can recover at a later actual complete IDR', () => {
  const value = idr();
  const packets = [rtp(fu(value, 2, value.length, false, true), 40), rtp(Buffer.from([0x41, 1]), 41, 6000),
    rtp(stap(sps, pps, idr()), 42, 9000)];
  assert.deepEqual(firstCompleteIdr(packets), {startIndex: 2, endIndex: 2, timestamp: 9000, ssrc: 7});
  assert.equal(firstCompleteIdr([rtp(idr(), 1, 3000, false), rtp(idr(), 2, 6000, false)]), undefined);
  assert.equal(firstCompleteIdr([rtp(idr(), 1), rtp(sps, 2)]), undefined); // Early marker in the same timestamp is not a complete AU.
});

test('malformed STAP-A, invalid slice prefixes and mixed VCL never establish a recovery point', () => {
  for (const payload of [Buffer.from([0x78]), Buffer.from([0x78, 0, 0]), Buffer.from([0x78, 0, 5, 0x65]),
    stap(idr(), Buffer.from([0x78, 1])), Buffer.concat([stap(idr()), Buffer.from([1])]),
    Buffer.from([0xe5, 0xb8]), Buffer.from([0x65]), Buffer.from([0x65, 0]), Buffer.from([0x65, 0x80]),
    Buffer.concat([Buffer.from([0x65]), ue(0, 0, 0)]), Buffer.concat([Buffer.from([0x65]), ue(0, 2, 256)]),
    stap(idr(), Buffer.from([0x41, 0xe0])), Buffer.from([0x79, 1]), Buffer.from([0, 1])]) {
    assert.equal(firstCompleteIdr([rtp(payload)]), undefined, payload.toString('hex'));
  }
});

test('RTP header, CSRC, extension and padding validation fails closed', () => {
  const source = rtp(idr());
  const extended = Buffer.concat([source.subarray(0, 12), Buffer.from([0, 0, 0, 99, 0xbe, 0xde, 0, 1, 1, 2, 3, 4]), source.subarray(12), Buffer.from([0, 2])]);
  extended[0] = 0xb1;
  assert.deepEqual(firstCompleteIdr([extended]), {startIndex: 0, endIndex: 0, timestamp: 3000, ssrc: 7});
  const malformed = [Buffer.alloc(0), Buffer.alloc(12), Buffer.alloc(65508)];
  for (const flags of [0x40, 0x8f, 0x90, 0xa0]) { const data = Buffer.from(source); data[0] = flags; if (flags === 0xa0) data[data.length - 1] = 0; malformed.push(data); }
  for (const value of malformed) assert.equal(firstCompleteIdr([value]), undefined);
});

test('bounded snapshots remain unchanged, independent and cannot exceed 256 packets', () => {
  const valid = rtp(idr()), before = Buffer.from(valid), packets = [valid];
  assert.ok(firstCompleteIdr(packets)); assert.deepEqual(valid, before); assert.equal(packets.length, 1);
  assert.equal(firstCompleteIdr([]), undefined); assert.equal(firstCompleteIdr(Array.from({length: 257}, () => valid)), undefined);
  assert.equal(firstCompleteIdr([rtp(Buffer.from([0x7c, 0x45, 0xb8]))]), undefined);
  assert.ok(firstCompleteIdr([valid]));
});

test('IDR proof references the parameter pair being qualified', () => {
  assert.ok(firstCompleteIdr([rtp(idr())], 0));
  assert.equal(firstCompleteIdr([rtp(idr())], 1), undefined);
});

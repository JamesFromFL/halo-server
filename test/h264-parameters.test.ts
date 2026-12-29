import test from 'node:test';
import assert from 'node:assert/strict';
import { H264ParameterCache } from '../src/media/h264-parameters.ts';

function ue(...values: number[]): Buffer {
  const bits = values.map(value => { const code = (value + 1).toString(2); return '0'.repeat(code.length - 1) + code; }).join('') + '1';
  return Buffer.from(bits.padEnd(Math.ceil(bits.length / 8) * 8, '0').match(/.{8}/g)!.map(value => parseInt(value, 2)));
}
const sps = (id = 0) => Buffer.concat([Buffer.from([0x67, 0x42, 0, 0x1e]), ue(id)]);
const pps = (id = 0, source = 0) => Buffer.concat([Buffer.from([0x68]), ue(id, source)]);
const pair = (s = sps(), p = pps()) => `${s.toString('base64')},${p.toString('base64')}`;
function rtp(data: Buffer, sequence = 0, timestamp = 1, ssrc = 7, pt = 96, marker = true): Buffer {
  const header = Buffer.alloc(12); header[0] = 0x80; header[1] = pt | (marker ? 128 : 0);
  header.writeUInt16BE(sequence, 2); header.writeUInt32BE(timestamp, 4); header.writeUInt32BE(ssrc, 8);
  return Buffer.concat([header, data]);
}
function stap(...nals: Buffer[]): Buffer {
  return Buffer.concat([Buffer.from([0x78]), ...nals.flatMap(nal => {
    const size = Buffer.alloc(2); size.writeUInt16BE(nal.length); return [size, nal];
  })]);
}
function fu(nal: Buffer, start: number, end: number, first: boolean, last: boolean): Buffer {
  return Buffer.concat([Buffer.from([(nal[0] & 0xe0) | 28, (nal[0] & 31) | (first ? 128 : 0) | (last ? 64 : 0)]), nal.subarray(start, end)]);
}

test('single NALs and STAP-A yield only a matching, independently owned SPS/PPS pair', () => {
  const cache = new H264ParameterCache();
  const source = sps(); cache.pushRtp(rtp(source));
  assert.equal(cache.spropParameterSets, undefined);
  cache.pushRtp(rtp(pps(), 1)); assert.equal(cache.spropParameterSets, pair());
  source.fill(0); assert.equal(cache.spropParameterSets, pair());
  cache.pushRtp(rtp(stap(Buffer.from([0x65, 1]), sps(1), pps(2, 1)), 2));
  assert.equal(cache.spropParameterSets, pair(sps(1), pps(2, 1)));
  cache.pushRtp(rtp(sps(2), 3)); assert.equal(cache.spropParameterSets, undefined);
  cache.pushRtp(rtp(pps(3, 2), 4)); assert.equal(cache.spropParameterSets, pair(sps(2), pps(3, 2)));
});

test('initial SDP metadata requires bounded canonical base64 SPS/PPS with matching IDs', () => {
  assert.equal(new H264ParameterCache(pair()).spropParameterSets, pair());
  assert.equal(new H264ParameterCache(pair().replace(/=+(?=,|$)/g, '')).spropParameterSets, pair());
  const bad = ['', 'abc', `${pair()},${sps().toString('base64')}`, pair(pps(), sps()), pair(sps(), pps(1, 1)),
    pair().replace('=', '==='), pair().replace('=', '=='),
    pair(Buffer.from([0x67]), pps()), pair(Buffer.from([0xe7, 0x42, 0, 0x1e, 0x80]), pps()),
    pair(Buffer.from([0x07, 0x42, 0, 0x1e, 0x80]), pps()),
    `${sps().toString('base64')}!,${pps().toString('base64')}`, pair(Buffer.alloc(4097, 0x67), pps()),
    pair(sps(32), pps()), pair(sps(), pps(256)), pair(sps(), pps(1, 32)),
    pair(Buffer.from([0x67, 0x42, 0, 0x1e, 0, 0, 3, 4]), pps())];
  for (const value of bad) assert.equal(new H264ParameterCache(value).spropParameterSets, undefined, value.slice(0, 80));
});

test('FU-A parameter assembly validates sequence, timestamp, header and sequence wrap', () => {
  const cache = new H264ParameterCache(); const value = sps();
  cache.pushRtp(rtp(fu(value, 1, 3, true, false), 65535, 10, 7, 96, false));
  cache.pushRtp(rtp(fu(value, 3, value.length, false, true), 0, 10));
  cache.pushRtp(rtp(pps(), 1, 10)); assert.equal(cache.spropParameterSets, pair());
  for (const variation of ['sequence', 'timestamp', 'header', 'interrupted', 'duplicate'] as const) {
    cache.clear(); cache.pushRtp(rtp(pps()));
    const first = rtp(fu(value, 1, 3, true, false), 10, 11, 7, 96, false);
    cache.pushRtp(first);
    if (variation === 'interrupted') cache.pushRtp(rtp(Buffer.from([0x41, 1]), 11, 11));
    if (variation === 'duplicate') cache.pushRtp(first);
    const end = fu(value, 3, value.length, false, true);
    if (variation === 'header') end[0] = 0x3c;
    cache.pushRtp(rtp(end, variation === 'sequence' ? 12 : 11, variation === 'timestamp' ? 12 : 11));
    // A duplicate FU start replaces the same partial start, and may complete normally.
    assert.equal(cache.spropParameterSets, variation === 'duplicate' ? pair() : undefined, variation);
  }
});

test('malformed aggregates never partially replace good metadata and malformed FUs never complete', () => {
  const cache = new H264ParameterCache(pair());
  const malformed = Buffer.concat([stap(sps(1)), Buffer.from([0, 5, 0x68])]);
  cache.pushRtp(rtp(malformed)); assert.equal(cache.spropParameterSets, pair());
  for (const data of [Buffer.from([0x78]), Buffer.from([0x78, 0, 0]), stap(Buffer.from([0x78, 1])),
    Buffer.from([0x7c, 0xc7, 1]), Buffer.from([0x7c, 0xa7, 1]), Buffer.from([0x7c, 0x80, 1]),
    Buffer.from([0x7c, 0x87]), Buffer.from([0x7c, 0x87, 1]), Buffer.from([0xfc, 0x87, 1]),
    Buffer.from([0x79, 1]), Buffer.from([0, 1])]) {
    assert.doesNotThrow(() => cache.pushRtp(rtp(data)));
    assert.equal(cache.spropParameterSets, pair());
  }
  cache.clear(); cache.pushRtp(rtp(pps()));
  cache.pushRtp(rtp(Buffer.concat([Buffer.from([0x7c, 0x87]), Buffer.alloc(4095, 1)]), 1, 1, 7, 96, false));
  cache.pushRtp(rtp(Buffer.from([0x7c, 0x47, 1]), 2));
  assert.equal(cache.spropParameterSets, undefined);
});

test('RTP header, extension, CSRC and padding bounds are independently checked', () => {
  const cache = new H264ParameterCache();
  const base = rtp(stap(sps(), pps()));
  const extended = Buffer.concat([base.subarray(0, 12), Buffer.from([0, 0, 0, 99, 0xbe, 0xde, 0, 1, 1, 2, 3, 4]), base.subarray(12), Buffer.from([0, 2])]);
  extended[0] = 0xb1; cache.pushRtp(extended); assert.equal(cache.spropParameterSets, pair());
  const invalid: Buffer[] = [Buffer.alloc(0), Buffer.alloc(12), Buffer.alloc(65508), Buffer.from(base)];
  invalid.at(-1)![0] = 0x40;
  for (const flag of [0x8f, 0x90, 0xa0]) { const value = Buffer.from(base); value[0] = flag; if (flag === 0xa0) value[value.length - 1] = 0; invalid.push(value); }
  for (const value of invalid) { assert.doesNotThrow(() => cache.pushRtp(value)); assert.equal(cache.spropParameterSets, pair()); }
});

test('SSRC/PT changes invalidate old metadata and clear discards a partial assembly', () => {
  const cache = new H264ParameterCache(pair());
  cache.pushRtp(rtp(Buffer.from([0x41, 1]))); assert.equal(cache.spropParameterSets, pair());
  cache.pushRtp(rtp(Buffer.from([0x41, 1]), 1, 1, 8)); assert.equal(cache.spropParameterSets, undefined);
  cache.pushRtp(rtp(stap(sps(), pps()), 2, 1, 8)); assert.equal(cache.spropParameterSets, pair());
  cache.pushRtp(rtp(Buffer.from([0x41, 1]), 3, 1, 8, 97)); assert.equal(cache.spropParameterSets, undefined);
  const value = sps();
  cache.pushRtp(rtp(fu(value, 1, 3, true, false), 4, 1, 8, 97, false)); cache.clear();
  cache.pushRtp(rtp(fu(value, 3, value.length, false, true), 5, 1, 8, 97));
  cache.pushRtp(rtp(pps(), 6, 1, 8, 97)); assert.equal(cache.spropParameterSets, undefined);
});

test('instances cannot exchange parameter fragments or metadata and VCL FUs are never metadata', () => {
  const a = new H264ParameterCache(), b = new H264ParameterCache(); const value = sps();
  a.pushRtp(rtp(fu(value, 1, 3, true, false), 1, 1, 7, 96, false));
  b.pushRtp(rtp(fu(value, 3, value.length, false, true), 2));
  b.pushRtp(rtp(pps(), 3)); assert.equal(b.spropParameterSets, undefined);
  a.pushRtp(rtp(fu(value, 3, value.length, false, true), 2));
  a.pushRtp(rtp(pps(), 3)); assert.equal(a.spropParameterSets, pair());
  a.clear(); assert.equal(b.spropParameterSets, undefined);
  b.pushRtp(rtp(Buffer.concat([Buffer.from([0x7c, 0x85]), Buffer.alloc(60000, 9)]), 4, 1, 7, 96, false));
  b.pushRtp(rtp(Buffer.from([0x7c, 0x45, 9]), 5)); assert.equal(b.spropParameterSets, undefined);
  b.pushRtp(rtp(sps(), 6)); assert.equal(b.spropParameterSets, pair());
});

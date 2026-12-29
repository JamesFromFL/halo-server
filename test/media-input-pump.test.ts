import test from 'node:test';
import assert from 'node:assert/strict';
import {InputPump} from '../src/media/input-pump.ts';

function fixture() {
  const sent: {data: Buffer; port: number}[] = [], callbacks: ((error?: Error | null) => void)[] = [], failures: string[] = [];
  const pump = new InputPump((data, port, done) => {sent.push({data, port}); callbacks.push(done);}, code => failures.push(code));
  const drain = () => {while (callbacks.length) callbacks.shift()!();};
  return {pump, sent, callbacks, failures, drain};
}
test('full 256-packet media snapshot plus two clock reports drains in exact FIFO with one send in flight', () => {
  const f = fixture(); f.pump.push(Buffer.from('video-sr'), 10000, true); f.pump.push(Buffer.from('audio-sr'), 10002, true);
  for (let n = 0; n < 256; n++) assert.equal(f.pump.push(Buffer.from(`packet-${n}`), n % 2 ? 10002 : 10000, false), true);
  assert.equal(f.sent.length, 1); assert.equal(f.pump.stats().pendingPackets, 258); assert.equal(f.pump.stats().inFlight, 1);
  f.drain(); assert.deepEqual(f.sent.map(x => x.data.toString()), ['video-sr', 'audio-sr', ...Array.from({length: 256}, (_, n) => `packet-${n}`)]);
  assert.deepEqual(f.failures, []); assert.equal(f.pump.stats().pendingPackets, 0);
  assert.equal(f.pump.stats().maximumPackets, 258); assert.equal(f.pump.stats().inFlight, 0);
});
test('fresh arriving RTP stays behind the already queued startup packets without payload mutation', () => {
  const f = fixture(), packet = Buffer.from('source-payload'); f.pump.push(Buffer.from('sr'), 10000, true);
  f.pump.push(packet, 10000, false); packet.fill(0); f.callbacks.shift()!();
  f.pump.push(Buffer.from('fresh-packet'), 10000, false); f.drain();
  assert.deepEqual(f.sent.map(x => x.data.toString()), ['sr', 'source-payload', 'fresh-packet']);
});
test('genuine sustained packet pressure fails once, releases queued storage and never resumes', () => {
  const f = fixture(); for (let n = 0; n < 256; n++) assert.equal(f.pump.push(Buffer.alloc(32), 10000, false), true);
  assert.equal(f.pump.push(Buffer.alloc(32), 10000, false), false); assert.deepEqual(f.failures, ['media-input-backpressure']);
  assert.equal(f.pump.stats().queuedPackets, 0); assert.equal(f.pump.stats().pendingPackets, 1);
  f.drain(); assert.equal(f.sent.length, 1); assert.equal(f.pump.stats().pendingBytes, 0);
  assert.equal(f.pump.push(Buffer.alloc(1), 10000, false), false);
});
test('media byte cap fails closed independently of packet count', () => {
  const f = fixture(); for (let n = 0; n < 32; n++) assert.equal(f.pump.push(Buffer.alloc(65507), 10000, false), true);
  assert.equal(f.pump.push(Buffer.alloc(65507), 10000, false), false); assert.deepEqual(f.failures, ['media-input-backpressure']);
  assert.ok(f.pump.stats().maximumBytes <= 2 * 1024 * 1024); f.drain(); assert.equal(f.sent.length, 1);
});
test('clock metadata has its own finite two-datagram and byte cap', () => {
  const f = fixture(); f.pump.push(Buffer.alloc(28), 10000, true); f.pump.push(Buffer.alloc(28), 10002, true);
  assert.equal(f.pump.push(Buffer.alloc(28), 10000, true), false); assert.deepEqual(f.failures, ['media-input-backpressure']); f.drain();
  const g = fixture(); assert.equal(g.pump.push(Buffer.alloc(2 * 65507 + 1), 10000, true), false); assert.equal(g.sent.length, 0);
});
test('cancellation promptly discards waiting datagrams and ignores a late completion failure', () => {
  const f = fixture(); f.pump.push(Buffer.from('in-flight'), 10000, false); f.pump.push(Buffer.from('waiting'), 10000, false);
  f.pump.close(); assert.equal(f.pump.stats().queuedPackets, 0); f.callbacks.shift()!(new Error('late-kernel-close'));
  assert.equal(f.pump.stats().pendingBytes, 0); assert.deepEqual(f.failures, []); assert.equal(f.sent.length, 1);
});
test('send callback error and synchronous send exception each fail closed without exposing raw errors', () => {
  const f = fixture(); f.pump.push(Buffer.from('first'), 10000, false); f.pump.push(Buffer.from('second'), 10000, false);
  f.callbacks.shift()!(new Error('private-error')); assert.deepEqual(f.failures, ['media-input-send-failed']); assert.equal(f.sent.length, 1);
  const failures: string[] = []; const pump = new InputPump(() => {throw new Error('private-error');}, code => failures.push(code));
  assert.equal(pump.push(Buffer.from('packet'), 10000, false), false); assert.deepEqual(failures, ['media-input-send-failed']); assert.equal(pump.stats().pendingBytes, 0);
});

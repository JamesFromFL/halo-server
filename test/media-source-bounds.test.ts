import test from 'node:test';
import assert from 'node:assert/strict';
import {setTimeout as delay} from 'node:timers/promises';
import {H264Bounds} from '../src/media/h264-bounds.ts';
import {H264ParameterCache} from '../src/media/h264-parameters.ts';
import {firstCompleteIdr} from '../src/media/h264-access-unit.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {syntheticRtpSource} from './media-fixture.ts';

test('only continuous, bounded H.264 with two complete IDR intervals qualifies', {timeout: 8000}, async () => {
  assertPrivateLoopback();
  const cache = new H264ParameterCache(), bounds = new H264Bounds();
  let frame: Buffer[] = [], frames = 0;
  const producer = await syntheticRtpSource({
    pushAudio() {},
    pushVideo(packet) {
      cache.pushRtp(packet); frame.push(packet);
      bounds.observe(packet, cache.spropParameterSets, () => !!firstCompleteIdr(frame));
      if (packet[1] & 128) { frame = []; frames++; }
    },
  }, 'opus', false, false, false, 'baseline', false, true);
  try {
    const until = async (count: number) => {
      const deadline = performance.now() + 3000;
      while (frames < count && performance.now() < deadline) await delay(5);
      assert.ok(frames >= count);
    };
    await until(16); assert.equal(bounds.source, undefined);
    await until(31);
    assert.deepEqual(bounds.source, {width: 320, height: 180, fps: 15, profile: 0, level: 0, bitrateKbps: 300, gopMs: 1000}, bounds.reason);
    const packet = Buffer.from(producer.packets[0].at(-1)!);
    packet.writeUInt16BE((packet.readUInt16BE(2) + 2) & 65535, 2);
    bounds.observe(packet, cache.spropParameterSets, () => false);
    assert.equal(bounds.source, undefined, 'loss invalidates measured cadence');
    bounds.observe(packet, 'Zw==,aA==', () => true);
    assert.equal(bounds.source, undefined);
    assert.equal(bounds.reason, 'unproven-source-limits');
  } finally { await producer.close(); }
});

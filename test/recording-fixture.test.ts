import assert from 'node:assert/strict';
import test from 'node:test';
import {setTimeout as delay} from 'node:timers/promises';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {firstCompleteIdr} from '../src/media/h264-access-unit.ts';
import {markers} from './recording-markers.ts';
import {syntheticRtpSource} from './media-fixture.ts';

test('native cold fixture sends a complete bounded IDR and then one every four seconds', {timeout: 8000}, async () => {
  assertPrivateLoopback();
  const arrivals: number[] = [];
  const producer = await syntheticRtpSource({pushVideo(bytes) { if (bytes[1] & 128) arrivals.push(performance.now()); }, pushAudio() {}}, 'opus', false, false, false, 'baseline', true);
  try {
    const deadline = performance.now() + 6500;
    while (producer.packets[0].filter(packet => packet[1] & 128).length < 62) {
      assert.ok(performance.now() < deadline);
      await delay(20);
    }
    const [pictures, sound] = producer.packets;
    assert.ok(sound.length >= 180);
    const starts = pictures.filter(packet => packet[1] & 128).map(packet => packet.readUInt32BE(4));
    const complete = starts.slice(0, 62).filter(t => firstCompleteIdr(pictures.filter(packet => packet.readUInt32BE(4) === t)));
    // The native timeline test must advance with wall time, never pre-generate
    // half a second of future media as a zero FFmpeg readrate burst can do.
    assert.ok(arrivals[60] - arrivals[0] > 3750, String(arrivals[60] - arrivals[0]));
    assert.deepEqual(complete, [starts[0], starts[60]]);
    assert.equal((complete[1] - complete[0]) >>> 0, 4 * 90_000);
  } finally { await producer.close(); }
});

test('a four-second picture loss with intact sound cannot pass the cold media check', () => {
  const size = 256 * 128, video = Buffer.alloc(size * 18 * 15), audio = Buffer.alloc(2 * 18 * 48000);
  for (const second of [1, 5, 9, 13, 17]) {
    audio.writeInt16LE(4000, 2 * second * 48000);
    video[second * 15 * size + 24 * 256 + 24] = 255;
  }
  assert.equal(markers(video, audio).flashes.length, 5);
  assert.throws(() => markers(video.subarray(4 * 15 * size), audio), /all five reference flashes/);
});

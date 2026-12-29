import assert from 'node:assert/strict';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import {RtpPacket} from 'werift-rtp';
import {annexB, opusOgg} from './media-fixture.ts';

const exec = promisify(execFile);
const size = 256 * 128, rate = 48_000;
async function decode(path: string, video: boolean): Promise<Buffer> {
  // Native crop around the synchronized flash, no scaling or frame duplication.
  const format = video ? ['-an', '-vf', 'crop=256:128:832:476', '-fps_mode', 'passthrough', '-pix_fmt', 'gray', '-f', 'rawvideo']
    : ['-vn', '-ac', '1', '-ar', String(rate), '-f', 's16le'];
  const {stdout} = await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '2',
    ...(path.endsWith('.ogg') ? ['-c:a', 'libopus'] : []), '-i', path, ...format, 'pipe:1'],
    {timeout: 8000, maxBuffer: 16 * 1024 * 1024, encoding: 'buffer'});
  return stdout;
}

export function markers(video: Buffer, pcm: Buffer) {
  const flashes: number[] = [], tones: number[] = [];
  let firstSound = -1;
  for (let n = 0; n < video.length / size; n++) {
    if (video[n * size + 24 * 256 + 24] > 180 && n - (flashes.at(-1) ?? -100) > 15) flashes.push(n);
  }
  for (let i = 0; i < pcm.length / 2; i++) {
    const level = Math.abs(pcm.readInt16LE(i * 2));
    if (level > 40 && firstSound < 0) firstSound = i;
    if (level > 2500 && i - (tones.at(-1) ?? -rate * 2) > rate) tones.push(i);
  }
  assert.ok(firstSound >= 0);
  assert.equal(tones.length, 5, 'all five reference sounds must be present');
  assert.equal(flashes.length, 5, 'all five reference flashes must be present');
  const ambientDb = tones.map(at => {
    let power = 0;
    for (let i = at - rate / 2; i < at - rate / 4; i++) power += (pcm.readInt16LE(i * 2) / 32768) ** 2;
    return 10 * Math.log10(power / (rate / 4));
  });
  return {flashes, tones, firstSoundMs: firstSound / rate * 1000, ambientDb};
}

interface Frame {media_type: string; best_effort_timestamp_time: string}
export async function compareColdRecording(dir: string, path: string, source: Buffer[][]) {
  const sourceVideo = join(dir, 'source.h264'), sourceAudio = join(dir, 'source.ogg');
  // Stopping the fixture generator can interrupt its final RTP access unit.
  // Use the last complete source picture, never trim the delivered recording.
  const last = source[0].findLastIndex(packet => !!(packet[1] & 128));
  const videoPackets = source[0].slice(0, last + 1), audioPackets = source[1];
  assert.ok(videoPackets.length && audioPackets.length);
  await writeFile(sourceVideo, annexB(videoPackets));
  await writeFile(sourceAudio, opusOgg(audioPackets.map(bytes => RtpPacket.deSerialize(bytes).payload)));
  const original = await decode(sourceVideo, true), received = await decode(path, true);
  const pictureTimes = videoPackets.filter(packet => packet[1] & 128).map(packet => packet.readUInt32BE(4));
  assert.ok(pictureTimes.every((ticks, n) => n === 0 || ((ticks - pictureTimes[n-1]) >>> 0) === 6000));
  assert.equal(original.length, pictureTimes.length * size, 'decode every complete input access unit');
  const before = markers(original, await decode(sourceAudio, false));
  const after = markers(received, await decode(path, false));
  const {stdout} = await exec('/usr/bin/ffprobe', ['-v', 'error', '-show_frames', '-show_entries',
    'frame=media_type,best_effort_timestamp_time', '-of', 'json', path], {timeout: 5000});
  const frames: Frame[] = JSON.parse(stdout).frames;
  const pts = frames.filter(f => f.media_type === 'video').map(f => Number(f.best_effort_timestamp_time) * 1000);
  const firstSoundMs = Number(frames.find(f => f.media_type === 'audio')!.best_effort_timestamp_time) * 1000 + after.firstSoundMs;
  const firstPictureMs = pts[0];
  assert.equal(pts.length * size, received.length);
  const startsAt = before.flashes[0] - after.flashes[0];
  const offsets = before.flashes.map((n, i) => {
    const src = before.tones[i] / rate * 1000 - ((pictureTimes[n] - pictureTimes[0]) >>> 0) / 90;
    const out = firstSoundMs - after.firstSoundMs + after.tones[i] / rate * 1000 - pts[after.flashes[i]];
    return {sourceMs: src, outputMs: out, errorMs: out - src, ambientDb: after.ambientDb[i],
      ambientChangeDb: after.ambientDb[i] - before.ambientDb[i]};
  });
  assert.ok(startsAt >= 0 && startsAt <= 1, JSON.stringify({before, after, startsAt, firstPictureMs, firstSoundMs}));
  assert.ok(Math.abs(firstPictureMs - firstSoundMs) < 100, 'no long silent or pictureless lead');
  assert.ok(pts.every((t, i) => i === 0 || Math.abs(t - pts[i - 1] - 1000 / 15) < 2), 'continuous 15 fps PTS');
  assert.ok(offsets.every(x => Math.abs(x.errorMs) <= 45 && Math.abs(x.ambientChangeDb) < 0.5 && x.ambientDb > -55),
    JSON.stringify({offsets, firstPictureMs, firstSoundMs}));
  // Compare native detail at the same source position, never upscale a smaller input.
  assert.ok(original.length >= received.length + startsAt * size);
  let sum = 0;
  for (let n = 0; n < received.length; n++) sum += (original[n + startsAt * size] - received[n]) ** 2;
  const cropPsnrDb = 10 * Math.log10(255 ** 2 * received.length / Math.max(1, sum));
  assert.ok(cropPsnrDb >= 24, JSON.stringify({cropPsnrDb, startsAt}));
  return {startsAt, firstPictureMs, firstSoundMs, cropPsnrDb, offsets, pictures: pts.length};
}

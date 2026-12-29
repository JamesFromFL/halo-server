import test from 'node:test';
import assert from 'node:assert/strict';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {mkdtemp, writeFile, readFile, rm, mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import type {CameraRecordingConfiguration} from '@homebridge/hap-nodejs';
import {RtpPacket} from 'werift-rtp';
import {ReceivedMedia} from '../src/media/received-media.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {syntheticRtpSource, annexB, opusOgg} from './media-fixture.ts';
const exec = promisify(execFile);
interface Clock {ntp: number; timestamp: number}
function senderClock(bytes: Buffer): Clock | undefined {
  for (let at = 0; at < bytes.length;) {
    const length = (bytes.readUInt16BE(at + 2) + 1) * 4;
    if (bytes[at + 1] === 200) return {ntp: bytes.readUInt32BE(at + 8) + bytes.readUInt32BE(at + 12) / 0x100000000, timestamp: bytes.readUInt32BE(at + 16)};
    at += length;
  }
}
function shiftedSenderReport(bytes: Buffer, shiftMs: number): Buffer {
  const copy = Buffer.from(bytes);
  for (let at = 0; at < copy.length;) {
    const length = (copy.readUInt16BE(at + 2) + 1) * 4;
    if (copy[at + 1] === 200) copy.writeBigUInt64BE(copy.readBigUInt64BE(at + 8) + BigInt(Math.round(shiftMs / 1000 * 0x100000000)), at + 8);
    at += length;
  }
  return copy;
}
function firstWhiteFrame(bytes: Buffer, minimumFrame = 0): number {
  for (let index = minimumFrame; index < bytes.length / (320 * 180); index++) if (bytes[index * 320 * 180 + 90 * 320 + 160] > 180) return index;
  throw new Error('video-flash-marker-missing');
}
function firstAudioMarker(bytes: Buffer, minimumSample = 0): number {
  for (let index = minimumSample; index < bytes.length / 2; index++) if (Math.abs(bytes.readInt16LE(index * 2)) > 2500) return index;
  throw new Error('audio-impulse-marker-missing');
}
const clockCases = [false, true].flatMap(late => [false, true].flatMap(copy => [0, 250, -250].map(shiftMs => ({late, copy, shiftMs, initialVideoShiftMs: 0}))))
  .concat([25, -25].map(initialVideoShiftMs => ({late: false, copy: true, shiftMs: -250, initialVideoShiftMs})));
for (const {late, copy, shiftMs, initialVideoShiftMs, delayed} of [
  ...clockCases.map(entry => ({...entry, delayed: false})),
  {late: false, copy: true, shiftMs: 0, initialVideoShiftMs: 0, delayed: true},
]) test(`source RTCP A/V clock offset is preserved in recording (${shiftMs} ms, ${copy ? 'copy' : 'transcode'}, ${delayed ? 'stale snapshot' : late ? 'late join' : 'cold'}${initialVideoShiftMs ? `, irregular first frame ${initialVideoShiftMs} ms` : ''})`, {timeout: 15000}, async () => {
  assertPrivateLoopback();
  const config: CameraRecordingConfiguration = {prebufferLength: 4000, eventTriggerTypes: [1], mediaContainerConfiguration: {type: 0, fragmentLength: 1000},
    videoCodec: {type: 0, parameters: {profile: 0, level: 0, bitRate: 500, iFrameInterval: 1000}, resolution: [320, 180, 15]},
    audioCodec: {type: 0, audioChannels: 1, bitrateMode: 0, samplerate: 5, bitrate: 96}};
  const media = new ReceivedMedia({video: {payloadType: 96, ...(copy ? {source: {width: 320, height: 180, fps: 15, profile: 0, level: 0, bitrateKbps: 400, gopMs: 1000}} : {})},
    audio: {codec: 'opus', payloadType: 111, channels: 1}, requestKeyFrame() {}});
  const clocks: Partial<Record<'video' | 'audio', Clock>> = {}, dir = await mkdtemp(join(tmpdir(), 'halo-source-clock-'));
  let firstSourceTimestamp: number | undefined, firstOriginalTimestamp: number | undefined, latestSourceSeconds = 0, minimumSourceVideoFrame = 0, minimumSourceAudioSample = 0;
  const actualSourceVideo: Buffer[] = [];
  let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined;
  try {
    const startProducer = () => syntheticRtpSource({pushVideo(packet) {
      const originalStamp = packet.readUInt32BE(4); firstOriginalTimestamp ??= originalStamp;
      const actual = Buffer.from(packet);
      if (originalStamp === firstOriginalTimestamp && initialVideoShiftMs) actual.writeUInt32BE((originalStamp + initialVideoShiftMs * 90) >>> 0, 4);
      const stamp = actual.readUInt32BE(4); firstSourceTimestamp ??= stamp; actualSourceVideo.push(actual);
      latestSourceSeconds = ((stamp - firstSourceTimestamp) | 0) / 90000; media.pushVideo(actual);
    }, pushAudio: packet => media.pushAudio(packet),
      pushVideoRtcp(packet) {clocks.video ??= senderClock(packet); media.pushVideoRtcp(packet);},
      pushAudioRtcp(packet) {const shifted = shiftedSenderReport(packet, shiftMs); clocks.audio ??= senderClock(shifted); media.pushAudioRtcp(shifted);}}, 'opus', false, false, true);
    // Production acquisition observes source RTP before admitting output branches.
    // This also gives copy mode authoritative SPS/PPS metadata instead of guessing startup timestamps.
    producer = await startProducer();
    if (late) {
      const deadline = performance.now() + 4000;
      while (!(latestSourceSeconds >= 2.2 && latestSourceSeconds % 1 >= 0.2 && latestSourceSeconds % 1 <= 0.24)) {
        assert.ok(performance.now() < deadline, 'generated quiet late-join point must arrive'); await new Promise(resolve => setTimeout(resolve, 5));
      }
      minimumSourceVideoFrame = Math.ceil(latestSourceSeconds * 15); minimumSourceAudioSample = Math.floor(latestSourceSeconds * 48000);
    } else {
      const deadline = performance.now() + 2000;
      while (firstSourceTimestamp === undefined || latestSourceSeconds === 0) {
        assert.ok(performance.now() < deadline, 'first generated source access unit must arrive'); await new Promise(resolve => setTimeout(resolve, 5));
      }
    }
    const joinedAtSourceSeconds = latestSourceSeconds;
    const scheduled = performance.now();
    let maximumSchedulerDelayMs = 0, lastTick = scheduled;
    const monitor = setInterval(() => {
      const now = performance.now(); maximumSchedulerDelayMs = Math.max(maximumSchedulerDelayMs, now - lastTick - 10); lastTick = now;
    }, 10);
    monitor.unref();
    const opening = media.recording({streamId: 8, configuration: config, audioActive: true, signal: new AbortController().signal}, 8000);
    if (delayed) {
      // Stop only the synthetic test scheduler after FFmpeg was spawned and
      // before waitReady can release the original snapshot.
      const internal = media as unknown as {branches: Set<unknown>};
      while (!internal.branches.size && performance.now() - scheduled < 500)
        await new Promise(resolve => setImmediate(resolve));
      assert.equal(internal.branches.size, 1);
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 310);
    }
    const branch = await opening.finally(() => clearInterval(monitor)), schedulerDelayMs = maximumSchedulerDelayMs;
    if (delayed) assert.equal(branch.stats().startupRefreshes, 1);
    const chunks: Buffer[] = []; const collect = (async () => {for await (const chunk of branch) chunks.push(chunk.data);})(); void collect.catch(() => {});
    await new Promise(resolve => setTimeout(resolve, 3800)); await branch.finish(); await collect;
    assert.equal(branch.stats().videoMode, copy ? 'copy' : 'transcode', 'copy cases must never pass through a transcode fallback');
    await producer.close(); const packets = producer.packets; producer = undefined;
    assert.ok(clocks.video && clocks.audio);
    await writeFile(join(dir, 'source.h264'), annexB(packets[0]));
    await writeFile(join(dir, 'source.ogg'), opusOgg(packets[1].map(packet => RtpPacket.deSerialize(packet).payload)));
    await writeFile(join(dir, 'delivered.mp4'), Buffer.concat(chunks));
    for (const input of ['source.h264', 'delivered.mp4']) await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-i', join(dir, input), '-map', '0:v:0', '-fps_mode', 'passthrough', '-pix_fmt', 'gray', '-f', 'rawvideo', join(dir, input + '.gray')], {timeout: 4000});
    for (const input of ['source.ogg', 'delivered.mp4']) await exec('/usr/bin/ffmpeg', ['-v', 'error', ...(input.endsWith('ogg') ? ['-c:a', 'libopus'] : []), '-i', join(dir, input), '-map', '0:a:0', '-ar', '48000', '-ac', '1', '-f', 's16le', join(dir, input + '.pcm')], {timeout: 4000});
    const sourceVideoFrame = firstWhiteFrame(await readFile(join(dir, 'source.h264.gray')), minimumSourceVideoFrame), sourceAudioSample = firstAudioMarker(await readFile(join(dir, 'source.ogg.pcm')), minimumSourceAudioSample);
    const deliveredVideoFrame = firstWhiteFrame(await readFile(join(dir, 'delivered.mp4.gray'))), deliveredAudioSample = firstAudioMarker(await readFile(join(dir, 'delivered.mp4.pcm')));
    // Compare the same flash onset on both sides, even if a late decoder
    // could not retain the preceding startup IDR.
    if (late && !copy) assert.ok(deliveredVideoFrame > 0, 'late transcode must retain a picture before the reference flash');
    const sourceVideoTimestamp = RtpPacket.deSerialize(actualSourceVideo[0]).header.timestamp, sourceAudioTimestamp = RtpPacket.deSerialize(packets[1][0]).header.timestamp;
    const sourceFrameTimestamps = actualSourceVideo.filter(packet => !!(packet[1] & 128)).map(packet => packet.readUInt32BE(4));
    const sourceOffsetMs = ((clocks.audio!.ntp - clocks.video!.ntp) + ((sourceAudioTimestamp - clocks.audio!.timestamp) | 0) / 48000 + sourceAudioSample / 48000
      - ((sourceFrameTimestamps[sourceVideoFrame] - clocks.video!.timestamp) | 0) / 90000) * 1000;
    const frames = JSON.parse((await exec('/usr/bin/ffprobe', ['-v', 'error', '-show_frames', '-show_entries', 'frame=media_type,best_effort_timestamp_time,nb_samples', '-of', 'json', join(dir, 'delivered.mp4')], {timeout: 4000})).stdout).frames;
    const videoFrames = frames.filter((frame: {media_type: string}) => frame.media_type === 'video'), audioFrames = frames.filter((frame: {media_type: string}) => frame.media_type === 'audio');
    const deliveredOffsetMs = (Number(audioFrames[0].best_effort_timestamp_time) + deliveredAudioSample / 48000 - Number(videoFrames[deliveredVideoFrame].best_effort_timestamp_time)) * 1000;
    const errorMs = deliveredOffsetMs - sourceOffsetMs;
    const firstCopiedFrame = sourceFrameTimestamps.findIndex(stamp =>
      ((stamp - sourceVideoTimestamp) | 0) === branch.stats().firstVideoInputOffsetTicks);
    if (copy) assert.ok(firstCopiedFrame >= 0);
    if (delayed) assert.ok(firstCopiedFrame > 0, 'the stale IDR cannot be replayed');
    const firstFrameSpanErrorMs = copy && !late ? ((Number(videoFrames[deliveredVideoFrame].best_effort_timestamp_time) - Number(videoFrames[0].best_effort_timestamp_time))
      - ((sourceFrameTimestamps[sourceVideoFrame] - sourceFrameTimestamps[firstCopiedFrame]) | 0) / 90000) * 1000 : undefined;
    const result = {synthetic: true, mode: copy ? 'copy' : 'transcode', lateJoin: late, joinedAtSourceSeconds, schedulerDelayMs, delayed,
      deliberateAudioNtpShiftMs: shiftMs, initialVideoShiftMs, sourceOffsetMs, deliveredOffsetMs, errorMs, firstFrameSpanErrorMs,
      sourceVideoFrame, sourceAudioSample, deliveredVideoFrame, deliveredAudioSample, clocks,
      firstDeliveredAudioPts: audioFrames[0].best_effort_timestamp_time, firstDeliveredVideoPts: videoFrames[0].best_effort_timestamp_time,
      firstDeliveredVideoFramePts: videoFrames.slice(0, 18).map((frame: {best_effort_timestamp_time: string}) => Number(frame.best_effort_timestamp_time)),
      firstSourceVideoMarkerTimes: packets[0].filter(packet => !!(packet[1] & 128)).slice(0, 18)
        .map(packet => ((RtpPacket.deSerialize(packet).header.timestamp - sourceVideoTimestamp) | 0) / 90000),
      stats: branch.stats(), toleranceMs: 45, passed: Math.abs(errorMs) <= 45,
      limitation: 'Generated RTP/SR clocks and flashes/impulses only; no actual Ring or Apple validation.'};
    await mkdir(new URL('../evidence/received-media/', import.meta.url), {recursive: true});
    await writeFile(new URL(`../evidence/received-media/av-clock-${delayed ? 'refreshed-' : late ? 'late-' : ''}${copy ? 'copy-' : ''}${shiftMs}${initialVideoShiftMs ? `-initial-${initialVideoShiftMs}` : ''}.json`, import.meta.url), JSON.stringify(result, null, 2) + '\n');
    assert.ok(Math.abs(errorMs) <= 45, JSON.stringify(result));
    if (firstFrameSpanErrorMs !== undefined) assert.ok(Math.abs(firstFrameSpanErrorMs) <= 0.02, 'first copied frame must retain its actual irregular source RTP timestamp');
  } finally {await media.close(); await producer?.close(); await rm(dir, {recursive: true, force: true});}
});

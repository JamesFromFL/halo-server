import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {spawn, execFile} from 'node:child_process';
import {randomBytes} from 'node:crypto';
import {setTimeout as delay} from 'node:timers/promises';
import {mkdir, writeFile, mkdtemp, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {promisify} from 'node:util';
import type {PrepareStreamRequest, StartStreamRequest} from '@homebridge/hap-nodejs';
import {RtpPacket, SrtpSession, ProtectionProfileAes128CmHmacSha1_80} from 'werift-rtp';
import {ReceivedMedia} from '../src/media/received-media.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {annexB} from './media-fixture.ts';
const exec = promisify(execFile);

async function udp(): Promise<Socket> {const socket = createSocket('udp4'); await new Promise<void>((resolve, reject) => {
  socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve);
}); return socket;}
async function close(socket: Socket) {await new Promise<void>(resolve => {try {socket.close(() => resolve());} catch {resolve();}});}
async function until(check: () => boolean, limit = 7000) {const deadline = performance.now() + limit;
  while (!check()) {assert.ok(performance.now() < deadline, 'bounded generated condition'); await delay(5);}
}

test('a permitted full high-resolution RTP startup cache survives Live View and quality replacement', {timeout: 20000}, async () => {
  assertPrivateLoopback();
  const input = {video: await udp(), audio: await udp()}, output = {video: await udp(), audio: await udp()};
  const reserve = {video: await udp(), audio: await udp()};
  const local = {video: reserve.video.address().port, audio: reserve.audio.address().port}; await Promise.all(Object.values(reserve).map(close));
  const prepared: PrepareStreamRequest = {sessionID: 'full-input-cache', sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
    video: {port: output.video.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)},
    audio: {port: output.audio.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)}};
  const selected: StartStreamRequest = {sessionID: prepared.sessionID, type: 'start' as StartStreamRequest['type'],
    video: {codec: 0, profile: 2, level: 2, packetizationMode: 0, width: 1280, height: 720, fps: 15, pt: 99, ssrc: 1, max_bit_rate: 1500, rtcp_interval: 0.5, mtu: 1200},
    audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20, pt: 110, ssrc: 2,
      max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}};
  const media = new ReceivedMedia({video: {payloadType: 96}, audio: {codec: 'opus', payloadType: 111, channels: 2}, requestKeyFrame() {}});
  const history: {track: 'video' | 'audio'; bytes: Buffer}[] = [], clocks: Partial<Record<'video' | 'audio', Buffer>> = {};
  let forwarding = false, sourcePackets = 0, sourceBytes = 0, frames = 0, audioPackets = 0;
  let previousVideoSequence: number | undefined, sourceMissingVideoPackets = 0, framePackets = 0, maximumFramePackets = 0;
  const errors: unknown[] = [], samples: object[] = [];
  const deliveredVideo: Buffer[] = [];
  for (const track of ['video', 'audio'] as const) {
    input[track].setRecvBufferSize(4 * 1024 * 1024);
    const key = prepared[track], crypto = new SrtpSession({profile: ProtectionProfileAes128CmHmacSha1_80, keys: {
      localMasterKey: key.srtp_key, localMasterSalt: key.srtp_salt, remoteMasterKey: key.srtp_key, remoteMasterSalt: key.srtp_salt}});
    output[track].on('message', bytes => {if (bytes[1] >= 192 && bytes[1] <= 223) return; try {
      const raw = crypto.decrypt(bytes), packet = RtpPacket.deSerialize(raw);
      if (track === 'video') {deliveredVideo.push(raw); if (packet.header.marker) frames++;} else audioPackets++;
    } catch (failure) {errors.push(failure);}});
    input[track].on('message', bytes => {
      const rtcp = bytes[1] >= 192 && bytes[1] <= 223;
      if (rtcp) {clocks[track] = Buffer.from(bytes); if (forwarding) track === 'video' ? media.pushVideoRtcp(bytes) : media.pushAudioRtcp(bytes); return;}
      if (track === 'video') {
        const packet = RtpPacket.deSerialize(bytes);
        if (previousVideoSequence !== undefined) sourceMissingVideoPackets += ((packet.header.sequenceNumber - previousVideoSequence) & 65535) - 1;
        previousVideoSequence = packet.header.sequenceNumber; framePackets++;
        if (packet.header.marker) {maximumFramePackets = Math.max(maximumFramePackets, framePackets); framePackets = 0;}
      }
      sourcePackets++; sourceBytes += bytes.length; history.push({track, bytes: Buffer.from(bytes)}); if (history.length > 256) history.shift();
      if (forwarding) track === 'video' ? media.pushVideo(bytes) : media.pushAudio(bytes);
    });
  }
  const original = media.liveGeneration.bind(media);
  media.liveGeneration = async (...args) => {
    // Inspection is deliberately count/byte/age only: the source stimulus uses
    // actual generated packets and the public ingestion API without injected RTP.
    const cache = (media as unknown as {startup: {data: Buffer; at: number}[]}).startup;
    samples.push({packets: cache.length, bytes: cache.reduce((sum, p) => sum + p.data.length, 0), oldestMs: performance.now() - cache[0].at});
    const branch = await original(...args); samples.push({inputPump: branch.stats().inputPump}); return branch;
  };
  const producer = spawn('/usr/bin/ffmpeg', ['-hide_banner', '-loglevel', 'error', '-nostdin',
    '-re', '-f', 'lavfi', '-i', 'testsrc2=size=2560x1440:rate=15', '-re', '-f', 'lavfi', '-i', 'sine=frequency=697:sample_rate=48000',
    '-map', '0:v', '-c:v', 'libx264', '-threads:v', '2', '-preset', 'ultrafast', '-tune', 'zerolatency', '-profile:v', 'high', '-level:v', '5.0',
    '-8x8dct', '1', '-coder:v', '1', '-bf', '0', '-pix_fmt', 'yuv420p', '-g', '15', '-sc_threshold', '0', '-b:v', '4000k', '-maxrate', '4000k', '-bufsize', '8000k',
    '-payload_type', '96', '-f', 'rtp', `rtp://127.0.0.1:${input.video.address().port}?rtcpport=${input.video.address().port}&pkt_size=256`,
    '-map', '1:a', '-c:a', 'libopus', '-application', 'lowdelay', '-ac', '1', '-ar', '16000', '-frame_duration', '20', '-b:a', '32k',
    '-payload_type', '111', '-f', 'rtp', `rtp://127.0.0.1:${input.audio.address().port}?rtcpport=${input.audio.address().port}&pkt_size=1100`],
    {stdio: ['ignore', 'ignore', 'pipe'], detached: false});
  let stderr = ''; producer.stderr.on('data', bytes => {stderr = (stderr + bytes.toString()).slice(-8192);});
  const producerClosed = new Promise<void>(resolve => producer.once('close', () => resolve()));
  try {
    await until(() => sourcePackets > 300 && !!clocks.video && !!clocks.audio && history.some(p => p.track === 'audio'));
    media.pushVideoRtcp(clocks.video!); media.pushAudioRtcp(clocks.audio!);
    for (const packet of history) packet.track === 'video' ? media.pushVideo(packet.bytes) : media.pushAudio(packet.bytes);
    forwarding = true;
    assert.equal((media as unknown as {startup: unknown[]}).startup.length, 256, 'exactly the already-permitted cache is populated');
    const live = await media.live({prepared, selected, local, ssrc: {video: 12345, audio: 54321}, maximumDurationMs: 15000}, new AbortController().signal);
    await until(() => frames >= 10 && audioPackets >= 30);
    await live.reconfigure({sessionID: selected.sessionID, type: 'reconfigure' as import('@homebridge/hap-nodejs').ReconfigureStreamRequest['type'],
      video: {width: 640, height: 360, fps: 15, max_bit_rate: 600, rtcp_interval: 0.5}});
    const before = frames; await until(() => frames >= before + 10);
    assert.deepEqual(errors, []); assert.equal(live.stats().error, undefined); assert.equal(live.stats().relay!.generationSwitches, 2);
    assert.ok(maximumFramePackets >= 264, 'fresh source access units also exceed the physical 264-datagram burst');
    assert.equal(sourceMissingVideoPackets, 0, 'generated source input has no omitted RTP datagrams');
    const stats = live.stats();
    assert.ok(Object.values(stats.relay!.dropsByRole.active).every(count => count === 0), 'no active encoder media is discarded by the relay');
    assert.equal(stats.relay!.dropsByRole.invalidFeedback, 0);
    assert.equal(stats.relay!.droppedPackets, stats.relay!.dropsByRole.staged.awaitingKeyframe,
      'any counted drops are exclusively inactive candidate frames before a usable keyframe');
    await live.close(); assert.equal(live.proveClosed(), true);
    const dir = await mkdtemp(join(tmpdir(), 'halo-input-pump-'));
    let decodedFrames: {width: number; height: number}[];
    try {
      await writeFile(join(dir, 'delivered.h264'), annexB(deliveredVideo));
      await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', join(dir, 'delivered.h264'), '-f', 'null', '-'], {timeout: 5000});
      decodedFrames = JSON.parse((await exec('/usr/bin/ffprobe', ['-v', 'error', '-show_frames', '-show_entries', 'frame=width,height', '-of', 'json', join(dir, 'delivered.h264')], {timeout: 5000})).stdout).frames;
      assert.ok(decodedFrames.filter(f => f.width === 1280 && f.height === 720).length >= 5);
      assert.ok(decodedFrames.filter(f => f.width === 640 && f.height === 360).length >= 5);
    } finally {await rm(dir, {recursive: true, force: true});}
    await mkdir(new URL('../evidence/received-media/', import.meta.url), {recursive: true});
    await writeFile(new URL('../evidence/received-media/input-backpressure.json', import.meta.url), JSON.stringify({synthetic: true,
      source: {width: 2560, height: 1440, profile: 'High', level: '5.0', maximumDatagramBytes: 256, sourcePackets, sourceBytes, maximumFramePackets, sourceMissingVideoPackets},
      startupCaches: samples, frames, audioPackets, decodedFrames, stats, closed: live.proveClosed()}, null, 2) + '\n');
  } catch (failure) {
    await mkdir(new URL('../evidence/received-media/', import.meta.url), {recursive: true});
    await writeFile(new URL('../evidence/received-media/input-backpressure-failure.json', import.meta.url), JSON.stringify({synthetic: true,
      error: failure instanceof Error ? failure.message : 'test-failed', startupCaches: samples, sourcePackets, sourceBytes, frames, audioPackets}, null, 2) + '\n');
    throw failure;
  } finally {
    forwarding = false; await media.close(); producer.kill('SIGKILL'); await producerClosed;
    await Promise.all([...Object.values(input), ...Object.values(output)].map(close)); assert.equal(stderr, '');
  }
});

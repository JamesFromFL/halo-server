import test from 'node:test';
import assert from 'node:assert/strict';
import { createSocket } from 'node:dgram';
import type { Socket } from 'node:dgram';
import { randomBytes } from 'node:crypto';
import { spawn, execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { mkdtemp, writeFile, readFile, rm, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RtpPacket, SrtpSession, SrtcpSession, ProtectionProfileAes128CmHmacSha1_80 } from 'werift-rtp';
import type { PrepareStreamRequest, StartStreamRequest } from '@homebridge/hap-nodejs';
import { ReceivedMedia } from '../src/media/received-media.ts';
import { assertPrivateLoopback } from '../src/live-prototype.ts';
import { annexB, opusOgg } from './media-fixture.ts';
import { opusSamples } from '../scripts/analyze-source.ts';

type Kind = 'video' | 'audio';
interface SenderClock { ntp: number; timestamp: number }
interface ContentMarker { id: number; ntp: number; position: number }
const exec = promisify(execFile);
const wait = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));
async function udp(): Promise<Socket> { const socket = createSocket('udp4'); await new Promise<void>((resolve, reject) => { socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve); }); return socket; }
async function close(socket: Socket) { await new Promise<void>(resolve => { try { socket.close(() => resolve()); } catch { resolve(); } }); }
function senderClock(bytes: Buffer): SenderClock | undefined {
  for (let at = 0; at < bytes.length;) {
    const length = (bytes.readUInt16BE(at + 2) + 1) * 4;
    if (bytes[at + 1] === 200) return { ntp: bytes.readUInt32BE(at + 8) + bytes.readUInt32BE(at + 12) / 0x100000000, timestamp: bytes.readUInt32BE(at + 16) };
    at += length;
  }
}
function shiftedReport(bytes: Buffer, shiftMs: number): Buffer {
  const result = Buffer.from(bytes);
  for (let at = 0; at < result.length;) {
    const length = (result.readUInt16BE(at + 2) + 1) * 4;
    if (result[at + 1] === 200) result.writeBigUInt64BE(result.readBigUInt64BE(at + 8) + BigInt(Math.round(shiftMs / 1000 * 0x100000000)), at + 8);
    at += length;
  }
  return result;
}
const clockTime = (clock: SenderClock, timestamp: number, rate: number) => clock.ntp + ((timestamp - clock.timestamp) | 0) / rate;
async function source(media: ReceivedMedia, clocks: Partial<Record<Kind, SenderClock>>, audioShiftMs: number) {
  const sockets = { video: await udp(), audio: await udp() }, packets: Record<Kind, Buffer[]> = { video: [], audio: [] };
  for (const kind of ['video', 'audio'] as const) sockets[kind].on('message', raw => {
    if (raw[1] >= 192 && raw[1] <= 223) {
      const report = kind === 'audio' ? shiftedReport(raw, audioShiftMs) : raw;
      clocks[kind] ??= senderClock(report);
      if (kind === 'video') media.pushVideoRtcp(report); else media.pushAudioRtcp(report);
    } else {
      packets[kind].push(Buffer.from(raw));
      if (kind === 'video') media.pushVideo(raw); else media.pushAudio(raw);
    }
  });
  // Marker identities differ in both modalities, so a whole-second timestamp
  // error cannot accidentally pass by matching a different repeated event.
  const picture = "color=c=black:s=320x180:r=15,drawbox=x=0:y=0:w=iw:h=ih:color=gray:t=fill:enable='between(t,1,1.12)',drawbox=x=0:y=0:w=iw:h=ih:color=silver:t=fill:enable='between(t,2,2.12)',drawbox=x=0:y=0:w=iw:h=ih:color=white:t=fill:enable='between(t,3,3.12)'";
  const sound = "aevalsrc='if(between(t,1,1.12),0.35*sin(2*PI*697*t),if(between(t,2,2.12),0.35*sin(2*PI*997*t),if(between(t,3,3.12),0.35*sin(2*PI*1499*t),0)))':s=48000";
  const child = spawn('/usr/bin/ffmpeg', ['-hide_banner', '-loglevel', 'error', '-nostdin', '-re', '-readrate_initial_burst', '0', '-f', 'lavfi', '-i', picture,
    '-re', '-readrate_initial_burst', '0', '-f', 'lavfi', '-i', sound, '-map', '0:v', '-c:v', 'libx264', '-threads', '1', '-profile:v', 'baseline', '-level:v', '3.1',
    '-preset', 'ultrafast', '-tune', 'zerolatency', '-pix_fmt', 'yuv420p', '-bf', '0', '-g', '15', '-sc_threshold', '0', '-b:v', '300k', '-maxrate', '300k', '-bufsize', '600k',
    '-t', '8', '-payload_type', '96', '-f', 'rtp', `rtp://127.0.0.1:${sockets.video.address().port}?rtcpport=${sockets.video.address().port}&pkt_size=1100`,
    '-map', '1:a', '-c:a', 'libopus', '-application', 'audio', '-frame_duration', '20', '-ac', '1', '-ar', '48000', '-b:a', '32k', '-t', '8', '-payload_type', '111', '-f', 'rtp',
    `rtp://127.0.0.1:${sockets.audio.address().port}?rtcpport=${sockets.audio.address().port}&pkt_size=1100`], { stdio: ['ignore', 'ignore', 'pipe'] });
  let stderr = ''; child.stderr.on('data', bytes => { stderr += bytes; });
  const exited = new Promise<void>(resolve => child.once('close', () => resolve()));
  await new Promise<void>((resolve, reject) => { child.once('spawn', resolve); child.once('error', reject); });
  return { packets, async close() { child.kill('SIGKILL'); await exited; await Promise.all(Object.values(sockets).map(close)); assert.equal(stderr, ''); } };
}
function completedVideo(packets: Buffer[]): Buffer[] {
  const last = packets.findLastIndex(raw => RtpPacket.deSerialize(raw).header.marker); assert.ok(last >= 0); return packets.slice(0, last + 1);
}
function pictureMarkers(gray: Buffer, packets: Buffer[], clock: SenderClock): ContentMarker[] {
  const timestamps = packets.filter(raw => RtpPacket.deSerialize(raw).header.marker).map(raw => RtpPacket.deSerialize(raw).header.timestamp);
  assert.equal(gray.length, timestamps.length * 320 * 180, 'every decoded frame is mapped to its actual RTP access-unit timestamp');
  const markers: ContentMarker[] = []; let previous = 0;
  for (let frame = 0; frame < timestamps.length; frame++) {
    const value = gray[frame * 320 * 180 + 90 * 320 + 160];
    const id = value < 80 ? 0 : value < 160 ? 1 : value < 225 ? 2 : 3;
    if (id && id !== previous) markers.push({ id, position: frame, ntp: clockTime(clock, timestamps[frame], 90000) });
    previous = id;
  }
  return markers;
}
function soundMarkers(pcm: Buffer, raw: Buffer[], clock: SenderClock, rtpClockHz: number): ContentMarker[] {
  const packets = raw.map(bytes => RtpPacket.deSerialize(bytes));
  const durations = packets.map(packet => opusSamples(packet.payload)), ends: number[] = []; let total = 0;
  for (const duration of durations) { total += duration; ends.push(total); }
  assert.equal(pcm.length / 2, total, 'decoder output is mapped through each packet duration without filling RTP timestamp gaps');
  const markers: ContentMarker[] = []; let previous = -48000;
  for (let sample = 0; sample < total - 2880; sample++) {
    if (Math.abs(pcm.readInt16LE(sample * 2)) <= 2500 || sample - previous < 24000) continue;
    const energies = [697, 997, 1499].map(frequency => {
      let sine = 0, cosine = 0;
      for (let at = sample + 480; at < sample + 2400; at++) { const value = pcm.readInt16LE(at * 2); sine += value * Math.sin(2 * Math.PI * frequency * at / 48000); cosine += value * Math.cos(2 * Math.PI * frequency * at / 48000); }
      return sine ** 2 + cosine ** 2;
    });
    const id = energies.indexOf(Math.max(...energies)) + 1, index = ends.findIndex(end => sample < end), start = index ? ends[index - 1] : 0;
    markers.push({ id, position: sample, ntp: clockTime(clock, packets[index].header.timestamp, rtpClockHz) + (sample - start) / 48000 }); previous = sample;
  }
  return markers;
}
for (const copy of [true, false]) for (const shiftMs of [0, 250, -250]) for (const qualityChanges of shiftMs === 0 ? [false, true] : [true]) {
  const mode = copy ? qualityChanges ? 'copy/transcode/copy' : 'copy' : 'transcode';
  test(`live SR/RTP content sync through late join and ${qualityChanges ? 'two quality changes' : 'a steady encoder'} (${mode}, source audio ${shiftMs} ms)`, { timeout: 20000 }, async () => {
    assertPrivateLoopback(); const receivers = { video: await udp(), audio: await udp() }, reservations = { video: await udp(), audio: await udp() };
    const local = { video: reservations.video.address().port, audio: reservations.audio.address().port }; await Promise.all(Object.values(reservations).map(close));
    const sessionID = `live-clock-${copy}-${shiftMs}`;
    const prepared: PrepareStreamRequest = { sessionID, sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
      video: { port: receivers.video.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14) },
      audio: { port: receivers.audio.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14) } };
    const selected: StartStreamRequest = { sessionID, type: 'start' as StartStreamRequest['type'],
      video: { codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99, ssrc: 1, max_bit_rate: 500, rtcp_interval: 0.5, mtu: 1200 },
      audio: { codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20, pt: 110, ssrc: 2, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false } };
    const media = new ReceivedMedia({ video: { payloadType: 96, ...(copy ? { source: { width: 320, height: 180, fps: 15, profile: 0, level: 0, bitrateKbps: 400, gopMs: 1000 } } : {}) },
      audio: { codec: 'opus', payloadType: 111, channels: 1 }, requestKeyFrame() {} });
    const sourceClocks: Partial<Record<Kind, SenderClock>> = {}, outputClocks: Partial<Record<Kind, SenderClock>> = {};
    const output: Record<Kind, Buffer[]> = { video: [], audio: [] }, errors: unknown[] = [];
    for (const kind of ['video', 'audio'] as const) {
      const key = prepared[kind], config = { profile: ProtectionProfileAes128CmHmacSha1_80, keys: { localMasterKey: key.srtp_key, localMasterSalt: key.srtp_salt,
        remoteMasterKey: key.srtp_key, remoteMasterSalt: key.srtp_salt } };
      const rtp = new SrtpSession(config), rtcp = new SrtcpSession(config);
      receivers[kind].on('message', bytes => {
        try { if (bytes[1] >= 192 && bytes[1] <= 223) outputClocks[kind] ??= senderClock(rtcp.decrypt(bytes)); else output[kind].push(rtp.decrypt(bytes)); }
        catch (error) { errors.push(error); }
      });
    }
    const directory = await mkdtemp(join(tmpdir(), 'halo-live-clock-')); const began = performance.now();
    let producer: Awaited<ReturnType<typeof source>> | undefined;
    let branch: Awaited<ReturnType<ReceivedMedia['live']>> | undefined, phase = 'source-start';
    const receiptUrl = new URL(`../evidence/received-media/live-av-clock-${copy ? 'copy' : 'transcode'}-${shiftMs}${qualityChanges ? '' : '-steady'}.json`, import.meta.url);
    try {
      producer = await source(media, sourceClocks, shiftMs); await wait(350);
      phase = 'initial-live'; branch = await media.live({ prepared, selected, local, ssrc: { video: 12345, audio: 54321 }, maximumDurationMs: 10000 }, new AbortController().signal);
      await wait(150);
      for (const resolution of qualityChanges ? [[160, 90], [320, 180]] : []) {
        phase = `quality-${resolution[0]}x${resolution[1]}`;
        await branch.reconfigure({ sessionID, type: 'reconfigure' as import('@homebridge/hap-nodejs').ReconfigureStreamRequest['type'],
          video: { width: resolution[0], height: resolution[1], fps: 15, max_bit_rate: 500, rtcp_interval: 0.5 } }); await wait(150);
      }
      await wait(Math.max(0, 3800 - (performance.now() - began))); const stats = branch.stats(); await branch.close(); await media.close(); await producer.close();
      const original = producer.packets; producer = undefined; assert.deepEqual(errors, []);
      assert.ok(sourceClocks.video && sourceClocks.audio && outputClocks.video && outputClocks.audio); assert.equal(stats.relay!.generationSwitches, qualityChanges ? 3 : 1);
      const markers: Record<string, { video: ContentMarker[]; audio: ContentMarker[] }> = {};
      phase = 'decode-and-map';
      for (const [name, packets, clocks] of [['source', original, sourceClocks], ['output', output, outputClocks]] as const) {
        const video = completedVideo(packets.video);
        await writeFile(join(directory, `${name}.h264`), annexB(video)); await writeFile(join(directory, `${name}.ogg`), opusOgg(packets.audio.map(raw => RtpPacket.deSerialize(raw).payload)));
        await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', join(directory, `${name}.h264`), '-fps_mode', 'passthrough', '-vf', 'scale=320:180', '-pix_fmt', 'gray', '-f', 'rawvideo', join(directory, `${name}.gray`)], { timeout: 5000 });
        await exec('/usr/bin/ffmpeg', ['-v', 'error', '-c:a', 'libopus', '-i', join(directory, `${name}.ogg`), '-ar', '48000', '-ac', '1', '-f', 's16le', join(directory, `${name}.pcm`)], { timeout: 5000 });
        markers[name] = { video: pictureMarkers(await readFile(join(directory, `${name}.gray`)), video, clocks.video!),
          audio: soundMarkers(await readFile(join(directory, `${name}.pcm`)), packets.audio, clocks.audio!, name === 'source' ? 48000 : selected.audio.sample_rate * 1000) };
      }
      const comparisons = [1, 2, 3].flatMap(id => {
        const sv = markers.source.video.filter(marker => marker.id === id), sa = markers.source.audio.filter(marker => marker.id === id);
        const ov = markers.output.video.filter(marker => marker.id === id), oa = markers.output.audio.filter(marker => marker.id === id);
        if (sv.length !== 1 || sa.length !== 1 || ov.length !== 1 || oa.length !== 1) return [];
        const sourceOffsetMs = (sa[0].ntp - sv[0].ntp) * 1000, deliveredOffsetMs = (oa[0].ntp - ov[0].ntp) * 1000;
        return [{ id, sourceOffsetMs, deliveredOffsetMs, errorMs: deliveredOffsetMs - sourceOffsetMs }];
      });
      const receipt = { synthetic: true, sourceAudioNtpShiftMs: shiftMs, mode, qualityChanges, lateJoinMs: 350,
        sourceClocks, outputClocks, sourceAudioRtpClockHz: 48000, homeKitAudioWireClockHz: selected.audio.sample_rate * 1000, markers, comparisons, stats, toleranceMs: 45,
        closed: branch.proveClosed() && media.proveClosed(), limitation: 'Generated uniquely identified flashes/tones and actual source/receiver SR/RTP mappings. Does not measure Ring clocks, physical lip-sync or Apple rendering.' };
      await mkdir(new URL('../evidence/received-media/', import.meta.url), { recursive: true });
      await writeFile(receiptUrl, JSON.stringify(receipt, null, 2) + '\n');
      phase = 'content-sync-gate';
      for (const id of [1, 2, 3]) {
        assert.equal(markers.source.video.filter(marker => marker.id === id).length, 1); assert.equal(markers.source.audio.filter(marker => marker.id === id).length, 1);
        assert.ok(markers.output.video.filter(marker => marker.id === id).length <= 1, 'quality changes must not replay an old uniquely identified video event');
        assert.ok(markers.output.audio.filter(marker => marker.id === id).length <= 1);
      }
      assert.ok(comparisons.some(pair => pair.id === 2) && comparisons.some(pair => pair.id === 3), JSON.stringify(receipt));
      assert.ok(comparisons.every(pair => Math.abs(pair.errorMs) <= 45), JSON.stringify(receipt)); assert.equal(receipt.closed, true);
    } catch (error) {
      if (phase !== 'content-sync-gate') {
        const failure = { synthetic: true, failedPhase: phase, error: error instanceof Error ? error.message : 'test-failed', sourceAudioNtpShiftMs: shiftMs,
          mode, qualityChanges, sourceClocks, outputClocks, stats: branch?.stats(),
          sourcePacketCounts: producer ? { video: producer.packets.video.length, audio: producer.packets.audio.length } : undefined,
          outputPacketCounts: { video: output.video.length, audio: output.audio.length } };
        await mkdir(new URL('../evidence/received-media/', import.meta.url), { recursive: true }); await writeFile(receiptUrl, JSON.stringify(failure, null, 2) + '\n');
        throw new Error(JSON.stringify(failure));
      }
      throw error;
    } finally { await media.close(); await producer?.close(); await Promise.all(Object.values(receivers).map(close)); await rm(directory, { recursive: true, force: true }); }
  });
}

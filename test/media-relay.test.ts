import test from 'node:test';
import assert from 'node:assert/strict';
import { createSocket } from 'node:dgram';
import type { Socket } from 'node:dgram';
import { randomBytes, createHash } from 'node:crypto';
import { spawn, execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { mkdtemp, writeFile, readFile, rm, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RtpPacket, RtpHeader, SrtpSession, SrtcpSession, ProtectionProfileAes128CmHmacSha1_80 } from 'werift-rtp';
import type { PrepareStreamRequest, StartStreamRequest } from '@homebridge/hap-nodejs';
import { HomeKitRtpRelay } from '../src/media/rtp-relay.ts';
import { assertPrivateLoopback } from '../src/live-prototype.ts';
import { annexB, opusOgg } from './media-fixture.ts';

const exec = promisify(execFile);
const hash = (bytes: Buffer) => createHash('sha256').update(bytes).digest('hex');
const wait = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));
async function until(check: () => boolean, timeout = 5000): Promise<void> {
  const deadline = performance.now() + timeout;
  while (!check() && performance.now() < deadline) await wait(10);
  assert.ok(check(), 'bounded condition did not become true');
}
async function udp(): Promise<Socket> {
  const socket = createSocket('udp4');
  await new Promise<void>((resolve, reject) => { socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve); });
  return socket;
}
async function close(socket: Socket): Promise<void> { await new Promise<void>(resolve => { try { socket.close(() => resolve()); } catch { resolve(); } }); }
async function send(socket: Socket, bytes: Buffer, port: number): Promise<void> {
  await new Promise<void>((resolve, reject) => socket.send(bytes, port, '127.0.0.1', error => error ? reject(error) : resolve()));
}
async function setup(intervals = { video: 0.5, audio: 0.5 }) {
  assertPrivateLoopback();
  const receiver = { video: await udp(), audio: await udp() };
  const reservations = { video: await udp(), audio: await udp() };
  const local = { video: reservations.video.address().port, audio: reservations.audio.address().port };
  await Promise.all(Object.values(reservations).map(close));
  const prepared: PrepareStreamRequest = { sessionID: 'stable-relay', sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
    video: { port: receiver.video.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14) },
    audio: { port: receiver.audio.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14) } };
  const selected: StartStreamRequest = { sessionID: prepared.sessionID, type: 'start' as StartStreamRequest['type'],
    video: { codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99, ssrc: 1, max_bit_rate: 400, rtcp_interval: 0.5, mtu: 1200 },
    audio: { codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20,
      pt: 110, ssrc: 2, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false } };
  selected.video.rtcp_interval = intervals.video; selected.audio.rtcp_interval = intervals.audio;
  const packets: Record<'video' | 'audio', Buffer[]> = { video: [], audio: [] };
  const reports: Record<'video' | 'audio', { bytes: Buffer; at: number }[]> = { video: [], audio: [] };
  const errors: unknown[] = [];
  const contexts = {} as Record<'video' | 'audio', { rtp: SrtpSession; rtcp: SrtcpSession }>;
  const arrival: Record<'video' | 'audio', number[]> = { video: [], audio: [] };
  for (const kind of ['video', 'audio'] as const) {
    const key = prepared[kind];
    const config = { profile: ProtectionProfileAes128CmHmacSha1_80, keys: { localMasterKey: key.srtp_key, localMasterSalt: key.srtp_salt,
      remoteMasterKey: key.srtp_key, remoteMasterSalt: key.srtp_salt } };
    contexts[kind] = { rtp: new SrtpSession(config), rtcp: new SrtcpSession(config) };
    receiver[kind].on('message', (bytes, peer) => {
      try {
        assert.equal(peer.port, local[kind], 'HomeKit source is exactly the prepare response endpoint');
        if (bytes[1] >= 192 && bytes[1] <= 223) reports[kind].push({ bytes: contexts[kind].rtcp.decrypt(bytes), at: performance.now() });
        else {
          packets[kind].push(contexts[kind].rtp.decrypt(bytes)); arrival[kind].push(performance.now());
          const packet = RtpPacket.deSerialize(packets[kind].at(-1)!);
          assert.equal(packet.header.payloadType, selected[kind].pt); assert.equal(packet.header.ssrc, kind === 'video' ? 12345 : 54321);
        }
      } catch (error) { errors.push(error); }
    });
  }
  let keyframes = 0;
  const relay = new HomeKitRtpRelay({ prepared, selected, local, ssrc: { video: 12345, audio: 54321 }, requestKeyFrame() { keyframes++; } });
  await relay.start();
  return { relay, receiver, contexts, packets, reports, errors, arrival, local, selected, prepared, keyframes: () => keyframes,
    async close() { await relay.close(); await Promise.all(Object.values(receiver).map(close)); assert.equal(relay.proveClosed(), true); } };
}
function sr(ssrc: number, timestamp: number, ntp: number): Buffer {
  const bytes = Buffer.alloc(28); bytes[0] = 0x80; bytes[1] = 200; bytes.writeUInt16BE(6, 2); bytes.writeUInt32BE(ssrc, 4);
  bytes.writeUInt32BE(Math.floor(ntp), 8); bytes.writeUInt32BE(Math.floor(ntp % 1 * 0x100000000), 12); bytes.writeUInt32BE(timestamp, 16); return bytes;
}
function rtp(sequenceNumber: number, timestamp: number, payload: Buffer, audio = false, marker = true): Buffer {
  return new RtpPacket(new RtpHeader({ sequenceNumber, timestamp, payloadType: audio ? 110 : 99, ssrc: audio ? 200 : 100, marker }), payload).serialize();
}
async function startEncoder(ports: { videoPort: number; audioPort: number }, width: number, height: number, frequency: number) {
  const sockets = { video: await udp(), audio: await udp() };
  const source: Record<'video' | 'audio', Buffer[]> = { video: [], audio: [] };
  for (const kind of ['video', 'audio'] as const) sockets[kind].on('message', bytes => {
    if (!(bytes[1] >= 192 && bytes[1] <= 223)) source[kind].push(Buffer.from(bytes));
    sockets[kind].send(bytes, kind === 'video' ? ports.videoPort : ports.audioPort, '127.0.0.1');
  });
  const child = spawn('/usr/bin/ffmpeg', ['-hide_banner', '-loglevel', 'error', '-nostdin',
    '-re', '-readrate_initial_burst', '0', '-f', 'lavfi', '-i', `testsrc2=size=${width}x${height}:rate=15`,
    '-re', '-readrate_initial_burst', '0', '-f', 'lavfi', '-i', `sine=frequency=${frequency}:sample_rate=48000`,
    '-map', '0:v', '-c:v', 'libx264', '-threads', '1', '-profile:v', 'baseline', '-level:v', '3.1', '-preset', 'ultrafast', '-tune', 'zerolatency',
    '-pix_fmt', 'yuv420p', '-bf', '0', '-g', '15', '-sc_threshold', '0', '-b:v', '300k', '-maxrate', '300k', '-bufsize', '600k',
    '-payload_type', '99', '-f', 'rtp', `rtp://127.0.0.1:${sockets.video.address().port}?rtcpport=${sockets.video.address().port}&localrtcpport=0&pkt_size=1100`,
    '-map', '1:a', '-c:a', 'libopus', '-application', 'audio', '-frame_duration', '20', '-ac', '1', '-ar', '24000', '-b:a', '32k',
    '-payload_type', '110', '-f', 'rtp', `rtp://127.0.0.1:${sockets.audio.address().port}?rtcpport=${sockets.audio.address().port}&localrtcpport=0&pkt_size=1100`], { stdio: ['ignore', 'ignore', 'pipe'] });
  let stderr = ''; child.stderr.on('data', bytes => { stderr += bytes; });
  const done = new Promise<void>(resolve => child.once('close', () => resolve()));
  await new Promise<void>((resolve, reject) => { child.once('spawn', resolve); child.once('error', reject); });
  return { source, async close() { child.kill('SIGKILL'); await done; await Promise.all(Object.values(sockets).map(close)); assert.equal(stderr, ''); } };
}

test('stable SRTP generations independently authenticate and decode complete video and natural audio through resolution handover', { timeout: 20000 }, async () => {
  const state = await setup(); const encoders: Awaited<ReturnType<typeof startEncoder>>[] = [];
  const sources: Awaited<ReturnType<typeof startEncoder>>['source'][] = [];
  const dir = await mkdtemp(join(tmpdir(), 'halo-relay-handover-'));
  try {
    const first = await state.relay.addGeneration('first');
    encoders.push(await startEncoder(first, 320, 180, 523)); sources.push(encoders.at(-1)!.source); await state.relay.activateGeneration('first');
    await until(() => state.packets.video.filter(bytes => RtpPacket.deSerialize(bytes).header.marker).length >= 20);
    const nextSelection = structuredClone(state.selected); nextSelection.video.width = 160; nextSelection.video.height = 90;
    const second = await state.relay.addGeneration('second', nextSelection);
    encoders.push(await startEncoder(second, 160, 90, 659)); sources.push(encoders.at(-1)!.source);
    const transitionAt = performance.now(); await state.relay.activateGeneration('second'); const transitionMs = performance.now() - transitionAt;
    await state.relay.removeGeneration('first'); await encoders[0].close(); encoders.shift();
    const afterActivation = state.packets.video.length;
    await until(() => state.packets.video.slice(afterActivation).filter(bytes => RtpPacket.deSerialize(bytes).header.marker).length >= 20);
    await state.relay.close(); await wait(20);
    assert.deepEqual(state.errors, []);
    assert.equal(state.relay.stats().generationSwitches, 2);
    for (const kind of ['video', 'audio'] as const) {
      const decoded = state.packets[kind].map(bytes => RtpPacket.deSerialize(bytes));
      for (let at = 1; at < decoded.length; at++) {
        assert.equal((decoded[at].header.sequenceNumber - decoded[at - 1].header.sequenceNumber) & 65535, 1, `${kind} SRTP sequence context survives encoder replacement`);
        const step = (decoded[at].header.timestamp - decoded[at - 1].header.timestamp) >>> 0;
        if (kind === 'audio') assert.ok(step > 0 && step <= 4800, `audio timestamp step ${step}`);
        else assert.ok(step <= 90000, `video timestamp step ${step}`);
      }
      assert.ok(state.reports[kind].length >= 2, `${kind} authenticated Sender Reports`);
      const sender = state.reports[kind].map(({ bytes }) => ({ ntp: bytes.readUInt32BE(8) + bytes.readUInt32BE(12) / 0x100000000, timestamp: bytes.readUInt32BE(16), packets: bytes.readUInt32BE(20) }));
      for (let at = 1; at < sender.length; at++) {
        const seconds = sender[at].ntp - sender[at - 1].ntp;
        const ticks = (sender[at].timestamp - sender[at - 1].timestamp) >>> 0;
        assert.ok(Math.abs(ticks / (kind === 'video' ? 90000 : state.selected.audio.sample_rate * 1000) - seconds) < 0.0001, 'Sender Report uses coherent common monotonic epoch and negotiated wire clock');
        assert.ok(sender[at].packets >= sender[at - 1].packets);
      }
    }
    for (const kind of ['video', 'audio'] as const) {
      const originals = new Set(sources.flatMap(source => source[kind]).map(bytes => hash(RtpPacket.deSerialize(bytes).payload)));
      for (const bytes of state.packets[kind]) assert.ok(originals.has(hash(RtpPacket.deSerialize(bytes).payload)), `${kind} encoded payload is identical to its encoder source`);
    }
    await writeFile(join(dir, 'video.h264'), annexB(state.packets.video));
    await writeFile(join(dir, 'audio.ogg'), opusOgg(state.packets.audio.map(bytes => RtpPacket.deSerialize(bytes).payload)));
    const frames = JSON.parse((await exec('/usr/bin/ffprobe', ['-v', 'error', '-select_streams', 'v:0', '-show_frames', '-show_entries', 'frame=width,height,key_frame', '-of', 'json', join(dir, 'video.h264')], { timeout: 5000 })).stdout).frames as { width: number; height: number; key_frame: number }[];
    assert.ok(frames.filter(frame => frame.width === 320 && frame.height === 180).length >= 15);
    assert.ok(frames.filter(frame => frame.width === 160 && frame.height === 90).length >= 15);
    await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', join(dir, 'video.h264'), '-f', 'null', '-'], { timeout: 5000 });
    await exec('/usr/bin/ffmpeg', ['-v', 'error', '-c:a', 'libopus', '-i', join(dir, 'audio.ogg'), '-ac', '1', '-ar', '24000', '-f', 's16le', join(dir, 'audio.pcm')], { timeout: 5000 });
    const audio = await readFile(join(dir, 'audio.pcm')); let sum = 0, clipped = 0;
    for (let at = 0; at < audio.length; at += 2) { const sample = audio.readInt16LE(at); sum += sample ** 2; if (Math.abs(sample) >= 32767) clipped++; }
    const rms = Math.sqrt(sum / (audio.length / 2)); assert.ok(rms > 500); assert.equal(clipped, 0);
    await mkdir(new URL('../evidence/received-media/', import.meta.url), { recursive: true });
    await writeFile(new URL('../evidence/received-media/relay-handover.json', import.meta.url), JSON.stringify({ synthetic: true, network: 'private-loopback-only', transitionMs,
      generationSwitches: 2, encodedVideoPayloadPreserved: true, encodedAudioPayloadPreserved: true, videoFrames: frames.length, resolutions: [...new Set(frames.map(frame => `${frame.width}x${frame.height}`))],
      audioSamples: audio.length / 2, audioRms: rms, audioClippedSamples: clipped, authenticatedSenderReports: { video: state.reports.video.length, audio: state.reports.audio.length },
      closed: state.relay.proveClosed(), limitation: 'Encoder RTCP clocks share the host wall clock; monotonic relay epoch prevents local wall-clock changes after startup from moving outbound Sender Reports. This does not prove Ring source A/V clock accuracy or Apple rendering.' }, null, 2) + '\n');
  } finally { for (const encoder of encoders) await encoder.close(); await state.close(); await rm(dir, { recursive: true, force: true }); }
});

test('replacement preserves one source clock and signed A/V phase while discarding only obsolete audio overlap', { timeout: 5000 }, async () => {
  for (const shiftMs of [-250, 250]) {
    const state = await setup(), sender = await udp();
    try {
      const ntp = Date.now() / 1000 + 2208988800;
      const first = await state.relay.addGeneration('first'); const initial = state.relay.activateGeneration('first');
      await send(sender, sr(100, 0, ntp), first.videoPort); await send(sender, sr(200, 0, ntp + shiftMs / 1000), first.audioPort);
      await send(sender, rtp(0, 0, Buffer.from([0x65, 1, 2, 3])), first.videoPort);
      await send(sender, rtp(0, 0, Buffer.from([0xf8, 0xff, 0xfe]), true), first.audioPort); await initial;
      for (let index = 1; index < 50; index++) await send(sender, rtp(index, index * 960, Buffer.from([0xf8, 0xff, 0xfe]), true), first.audioPort);
      await send(sender, rtp(1, 72000, Buffer.from([0x41, 1, 2, 3])), first.videoPort);
      await until(() => state.packets.audio.length === 50 && state.packets.video.length === 2);
      const next = await state.relay.addGeneration('next'), activation = state.relay.activateGeneration('next');
      // Independent encoder RTP bases, with SRs still describing the same source clock.
      await send(sender, sr(100, 100000, ntp), next.videoPort); await send(sender, sr(200, 200000, ntp + shiftMs / 1000), next.audioPort);
      for (let index = 45; index <= 50; index++) await send(sender, rtp(index - 45, 200000 + index * 960, Buffer.from([0xf8, 0xff, 0xfe]), true), next.audioPort);
      await send(sender, rtp(0, 190000, Buffer.from([0x65, 1, 2, 3])), next.videoPort); await activation;
      await until(() => state.packets.video.length === 3 && state.packets.audio.length === 51);
      const video = state.packets.video.map(bytes => RtpPacket.deSerialize(bytes)), audio = state.packets.audio.map(bytes => RtpPacket.deSerialize(bytes));
      assert.equal((video[2].header.timestamp - video[0].header.timestamp) >>> 0, 90000, 'replacement video keeps its original one-second source position');
      assert.equal((audio.at(-1)!.header.timestamp - audio[0].header.timestamp) >>> 0, 24000, 'overlapping candidate audio is trimmed without rebasing its one-second source position');
      assert.equal((audio.at(-1)!.header.timestamp - audio.at(-2)!.header.timestamp) >>> 0, 480);
      assert.ok(Math.abs(state.relay.stats().lastHandoverAudioOffsetMs! - shiftMs) < 0.01);
      assert.equal(state.relay.stats().generationSwitches, 2); assert.deepEqual(state.errors, []);
    } finally { await close(sender); await state.close(); }
  }
});

test('relay rejects forged and wrong-endpoint SRTCP feedback; authenticated PLI is bounded', { timeout: 5000 }, async () => {
  const state = await setup(), rogue = await udp();
  try {
    const pli = Buffer.alloc(12); pli[0] = 0x81; pli[1] = 206; pli.writeUInt16BE(2, 2); pli.writeUInt32BE(77, 4); pli.writeUInt32BE(12345, 8);
    const before = state.keyframes();
    const forged = state.contexts.video.rtcp.encrypt(pli); forged[forged.length - 1] ^= 1;
    await send(state.receiver.video, forged, state.local.video); await wait(30); assert.equal(state.keyframes(), before);
    await send(rogue, state.contexts.video.rtcp.encrypt(pli), state.local.video); await wait(30); assert.equal(state.keyframes(), before);
    await send(state.receiver.video, state.contexts.video.rtcp.encrypt(pli), state.local.video); await until(() => state.keyframes() === before + 1);
    for (let at = 0; at < 10; at++) await send(state.receiver.video, state.contexts.video.rtcp.encrypt(pli), state.local.video);
    await wait(30); assert.equal(state.keyframes(), before + 1, 'bounded feedback does not repeatedly request source keyframes');
    assert.ok(state.relay.stats().droppedPackets >= 1);
  } finally { await close(rogue); await state.close(); }
});

test('authenticated per-track Sender Reports follow selected intervals after an immediate activation report', { timeout: 8000 }, async () => {
  const state = await setup({ video: 0.12, audio: 0.35 });
  let first: Awaited<ReturnType<typeof startEncoder>> | undefined, second: Awaited<ReturnType<typeof startEncoder>> | undefined;
  try {
    const ports = await state.relay.addGeneration('original'); first = await startEncoder(ports, 320, 180, 523);
    await state.relay.activateGeneration('original');
    await until(() => state.reports.video.length >= 5 && state.reports.audio.length >= 3, 2000);
    for (const kind of ['video', 'audio'] as const) {
      const times = state.reports[kind].map(report => report.at), intervalMs = kind === 'video' ? 120 : 350;
      for (let index = 1; index < times.length; index++) assert.ok(times[index] - times[index - 1] >= intervalMs - 10 && times[index] - times[index - 1] < intervalMs + 100);
    }
    const changed = structuredClone(state.selected); changed.video.rtcp_interval = 0.25;
    const replacement = await state.relay.addGeneration('replacement', changed); second = await startEncoder(replacement, 320, 180, 659);
    await state.relay.activateGeneration('replacement'); await state.relay.removeGeneration('original'); await first.close(); first = undefined;
    const afterActivation = { video: state.reports.video.length, audio: state.reports.audio.length };
    await until(() => state.reports.video.length >= afterActivation.video + 5 && state.reports.audio.length >= afterActivation.audio + 5, 2500);
    for (const kind of ['video', 'audio'] as const) {
      // The generation boundary deliberately emits a fresh immediate clock pair.
      // Only following periodic intervals are compared against the new cadence.
      const times = state.reports[kind].slice(-3).map(report => report.at), intervalMs = kind === 'video' ? 250 : 350;
      for (let index = 1; index < times.length; index++) assert.ok(times[index] - times[index - 1] >= intervalMs - 10 && times[index] - times[index - 1] < intervalMs + 100);
    }
    assert.deepEqual(state.errors, []);
  } finally { await Promise.all([first?.close(), second?.close(), state.close()]); }
});

test('relay never activates incomplete IDR and cancellation rejects pending handover while retiring every socket', { timeout: 5000 }, async () => {
  const state = await setup(), sender = await udp();
  try {
    const ports = await state.relay.addGeneration('broken'); const activation = state.relay.activateGeneration('broken');
    const rejection = assert.rejects(activation, /relay-generation-closed/);
    const ntp = Date.now() / 1000 + 2208988800;
    await send(sender, sr(100, 0, ntp), ports.videoPort); await send(sender, sr(200, 0, ntp), ports.audioPort);
    await send(sender, rtp(1, 0, Buffer.from([0x7c, 0x85, 1, 2]), false, false), ports.videoPort);
    // A missing FU-A middle packet invalidates the whole IDR, including its ending packet.
    await send(sender, rtp(3, 0, Buffer.from([0x7c, 0x45, 3, 4])), ports.videoPort);
    for (let at = 0; at < 50; at++) await send(sender, rtp(at, at * 960, Buffer.from([0xf8, 0xff, 0xfe]), true), ports.audioPort);
    await wait(30); assert.equal(state.packets.video.length, 0); assert.equal(state.packets.audio.length, 0);
    await state.relay.close(); await rejection; assert.equal(state.relay.proveClosed(), true);
  } finally { await close(sender); await state.close(); }
});

test('handover boundary flushes unchanged after 100 ms and cancellation clears a pending boundary', { timeout: 5000 }, async () => {
  const state = await setup(), sender = await udp();
  try {
    const ntp = Date.now() / 1000 + 2208988800;
    const original = await state.relay.addGeneration('playing'), ready = state.relay.activateGeneration('playing');
    await send(sender, sr(100, 0, ntp), original.videoPort); await send(sender, sr(200, 0, ntp), original.audioPort);
    await send(sender, rtp(0, 0, Buffer.from([0x65, 1, 2, 3])), original.videoPort);
    await send(sender, rtp(0, 0, Buffer.from([0xf8, 0xff, 0xfe]), true), original.audioPort); await ready;
    const candidate = await state.relay.addGeneration('waiting'), activation = state.relay.activateGeneration('waiting');
    const rejected = assert.rejects(activation, /relay-generation-closed/);
    await send(sender, sr(100, 0, ntp), candidate.videoPort); await send(sender, sr(200, 0, ntp), candidate.audioPort);
    await until(() => state.relay.stats().clockReadyGenerations === 2);
    await send(sender, rtp(1, 9000, Buffer.from([0x65, 1, 2, 3])), original.videoPort);
    await send(sender, rtp(1, 4800, Buffer.from([0xf8, 0xff, 0xfe]), true), original.audioPort);
    await wait(20); assert.equal(state.packets.video.length, 1); assert.equal(state.packets.audio.length, 1);
    await until(() => state.packets.video.length === 2 && state.packets.audio.length === 2, 300);
    assert.equal(state.relay.stats().handoverBarrierTimeouts, 1);
    const video = state.packets.video.map(bytes => RtpPacket.deSerialize(bytes));
    assert.equal((video[1].header.timestamp - video[0].header.timestamp) >>> 0, 9000, 'timed-out boundary is flushed with its original clock');
    await send(sender, rtp(2, 18000, Buffer.from([0x65, 1, 2, 3])), original.videoPort);
    await until(() => state.relay.stats().handoverBarriers === 2); await state.relay.removeGeneration('waiting'); await rejected;
    await until(() => state.packets.video.length === 3); assert.equal(state.relay.stats().stagedVideoBytes, 0);
    assert.deepEqual(state.errors, []);
  } finally { await close(sender); await state.close(); }
});

test('handover audio staging pressure flushes the active source before its bounded packet queue can grow', { timeout: 5000 }, async () => {
  const state = await setup(), sender = await udp();
  try {
    const ntp = Date.now() / 1000 + 2208988800;
    const original = await state.relay.addGeneration('playing'), ready = state.relay.activateGeneration('playing');
    await send(sender, sr(100, 0, ntp), original.videoPort); await send(sender, sr(200, 0, ntp), original.audioPort);
    await send(sender, rtp(0, 0, Buffer.from([0x65, 1, 2, 3])), original.videoPort);
    await send(sender, rtp(0, 0, Buffer.from([0xf8, 0xff, 0xfe]), true), original.audioPort); await ready;
    const candidate = await state.relay.addGeneration('waiting'), activation = state.relay.activateGeneration('waiting');
    const rejected = assert.rejects(activation, /relay-generation-closed/);
    await send(sender, sr(100, 0, ntp), candidate.videoPort); await send(sender, sr(200, 0, ntp), candidate.audioPort);
    await until(() => state.relay.stats().clockReadyGenerations === 2);
    await send(sender, rtp(1, 9000, Buffer.from([0x65, 1, 2, 3])), original.videoPort);
    await until(() => state.relay.stats().handoverBarriers === 1);
    for (let index = 1; index <= 31; index++) await send(sender, rtp(index, index * 960, Buffer.from([0xf8, 0xff, 0xfe]), true), original.audioPort);
    await until(() => state.packets.audio.length === 32 && state.packets.video.length === 2);
    assert.equal(state.relay.stats().handoverBarrierTimeouts, 0, 'queue pressure retires the boundary before its timer');
    assert.equal(state.relay.stats().stagedAudioPackets, 0); assert.equal(state.relay.stats().stagedVideoBytes, 0);
    const audio = state.packets.audio.map(bytes => RtpPacket.deSerialize(bytes));
    for (let index = 1; index < audio.length; index++) assert.equal((audio[index].header.timestamp - audio[index - 1].header.timestamp) >>> 0, 480);
    await state.relay.removeGeneration('waiting'); await rejected; assert.deepEqual(state.errors, []);
  } finally { await close(sender); await state.close(); }
});

test('relay rejects invalid generations and bounds staging while clocks/keyframe are unavailable', { timeout: 5000 }, async () => {
  const state = await setup(), sender = await udp();
  try {
    const invalid = structuredClone(state.selected); invalid.video.fps = NaN;
    await assert.rejects(state.relay.addGeneration('nan', invalid), /relay-generation-denied/);
    const oversized = structuredClone(state.selected); oversized.video.mtu = 1379;
    await assert.rejects(state.relay.addGeneration('oversized', oversized), /relay-generation-denied/);
    const changedAudio = structuredClone(state.selected); changedAudio.audio.packet_time = 40;
    await assert.rejects(state.relay.addGeneration('audio-change', changedAudio), /relay-generation-denied/);
    const first = await state.relay.addGeneration('waiting'); await state.relay.addGeneration('other');
    await assert.rejects(state.relay.addGeneration('third'), /relay-generation-denied/);
    const audio = Buffer.alloc(60000, 1);
    for (let at = 0; at < 100; at++) await send(sender, rtp(at, at * 960, audio, true), first.audioPort);
    await wait(50);
    const stats = state.relay.stats();
    assert.equal(stats.generationCount, 2); assert.ok(stats.stagedAudioPackets > 0 && stats.stagedAudioPackets <= 30);
    assert.ok(stats.stagedAudioBytes <= 30 * 60000); assert.equal(stats.stagedVideoBytes, 0);
    assert.equal(state.packets.video.length, 0); assert.equal(state.packets.audio.length, 0);
    // RTP that changes SSRC cannot be mixed with a generation's existing clock.
    const mismatch = rtp(101, 101 * 960, audio, true); mismatch.writeUInt32BE(201, 8);
    const dropped = state.relay.stats().droppedPackets;
    await send(sender, mismatch, first.audioPort); await until(() => state.relay.stats().droppedPackets > dropped);
    await state.relay.close();
    assert.equal(state.relay.stats().stagedAudioBytes, 0); assert.equal(state.relay.stats().generationCount, 0);
  } finally { await close(sender); await state.close(); }
});

test('a silent replacement times out while the active generation keeps playing', { timeout: 8000 }, async () => {
  const state = await setup(); let encoder: Awaited<ReturnType<typeof startEncoder>> | undefined;
  try {
    const ports = await state.relay.addGeneration('playing'); encoder = await startEncoder(ports, 320, 180, 523);
    await state.relay.activateGeneration('playing'); const before = state.packets.video.length;
    await state.relay.addGeneration('silent');
    await assert.rejects(state.relay.activateGeneration('silent'), /relay-generation-keyframe-clock-timeout/);
    assert.equal(state.relay.stats().generationSwitches, 1); assert.ok(state.packets.video.length > before + 30); assert.ok(state.packets.audio.length > 100);
    assert.equal(state.relay.stats().activeGeneration, 'playing');
    await state.relay.removeGeneration('silent'); assert.equal(state.relay.stats().generationCount, 1);
    assert.equal(state.relay.stats().error, undefined);
  } finally { await encoder?.close(); await state.close(); }
});

test('one-generation relay retains upstream audio discontinuities in negotiated wire time instead of concealing them', { timeout: 5000 }, async () => {
  const state = await setup(), sender = await udp();
  try {
    const ntp = Date.now() / 1000 + 2208988800;
    const ports = await state.relay.addGeneration('exact-clock'), ready = state.relay.activateGeneration('exact-clock');
    await send(sender, sr(100, 0, ntp), ports.videoPort); await send(sender, sr(200, 0, ntp), ports.audioPort);
    await send(sender, rtp(0, 0, Buffer.from([0x65, 1, 2, 3])), ports.videoPort);
    const timestamps = [0, 960, 1760, 2720, 3820, 4780, 5740];
    await send(sender, rtp(0, timestamps[0], Buffer.from([0xf8, 0xff, 0xfe]), true), ports.audioPort); await ready;
    for (let index = 1; index < timestamps.length; index++) {
      // The relay latches its first clock mapping; later encoder SR corrections
      // cannot independently introduce a changed packet step at this stage.
      if (index === 3) await send(sender, sr(200, 15000, ntp + 0.05), ports.audioPort);
      await send(sender, rtp(index, timestamps[index], Buffer.from([0xf8, 0xff, 0xfe]), true), ports.audioPort);
    }
    await until(() => state.packets.audio.length === timestamps.length);
    const delivered = state.packets.audio.map(bytes => RtpPacket.deSerialize(bytes).header.timestamp);
    assert.deepEqual(delivered.map((timestamp, index) => index ? (timestamp - delivered[index - 1]) >>> 0 : 0),
      timestamps.map((timestamp, index) => index ? (timestamp - timestamps[index - 1]) / 2 : 0));
    assert.equal(state.relay.stats().generationSwitches, 1); assert.equal(state.relay.stats().droppedPackets, 0);
    assert.deepEqual(state.errors, []);
  } finally {await close(sender); await state.close();}
});

test('bounded drop attribution separates staged keyframe suppression from invalid active media and feedback', { timeout: 5000 }, async () => {
  const state = await setup(), sender = await udp();
  try {
    const ntp = Date.now() / 1000 + 2208988800;
    const active = await state.relay.addGeneration('playing'), ready = state.relay.activateGeneration('playing');
    await send(sender, sr(100, 0, ntp), active.videoPort); await send(sender, sr(200, 0, ntp), active.audioPort);
    await send(sender, rtp(0, 0, Buffer.from([0x65, 1, 2, 3])), active.videoPort);
    await send(sender, rtp(0, 0, Buffer.from([0xf8, 0xff, 0xfe]), true), active.audioPort); await ready;
    const staged = await state.relay.addGeneration('candidate');
    await send(sender, rtp(0, 0, Buffer.from([0x41, 1, 2, 3])), staged.videoPort);
    await send(sender, Buffer.from([0x80, 99]), staged.videoPort);
    await send(sender, rtp(1, 9000, Buffer.from([0x7c, 0x85, 1, 2]), false, false), active.videoPort);
    await send(sender, rtp(2, 18000, Buffer.from([0x65, 1, 2, 3])), active.videoPort);
    await send(sender, rtp(3, 27000, Buffer.from([0x7c, 0x45, 3, 4])), active.videoPort);
    await send(sender, rtp(1, 0, Buffer.from([0xf8, 0xff, 0xfe]), true), active.audioPort);
    await send(state.receiver.video, Buffer.from([0x80, 201, 0, 1, 1]), state.local.video);
    await until(() => state.relay.stats().droppedPackets === 6);
    const stats = state.relay.stats();
    assert.deepEqual(stats.dropsByRole, {active: {invalidIngress: 0, incompleteVideoFrame: 1, invalidVideoFrame: 1,
      awaitingKeyframe: 0, nonmonotonicTimestamp: 1}, staged: {invalidIngress: 1, incompleteVideoFrame: 0,
      invalidVideoFrame: 0, awaitingKeyframe: 1, nonmonotonicTimestamp: 0}, invalidFeedback: 1});
    assert.deepEqual(stats.generationDrops.map(g => ({id: g.id, active: g.active})), [{id: 'playing', active: true}, {id: 'candidate', active: false}]);
    assert.equal(stats.generationDrops.find(g => g.id === 'candidate')!.counts.awaitingKeyframe, 1);
    stats.dropsByRole.active.invalidIngress = 999; stats.generationDrops[0].counts.invalidIngress = 999;
    assert.equal(state.relay.stats().dropsByRole.active.invalidIngress, 0);
    assert.equal(state.relay.stats().generationDrops[0].counts.invalidIngress, 0);
    await state.relay.removeGeneration('candidate');
    assert.equal(state.relay.stats().generationDrops.length, 1); assert.equal(state.relay.stats().dropsByRole.staged.awaitingKeyframe, 1);
    await state.relay.close(); assert.equal(state.relay.stats().generationDrops.length, 0);
    assert.equal(state.relay.stats().droppedPackets, 6); assert.deepEqual(state.errors, []);
  } finally {await close(sender); await state.close();}
});

test('receiver feedback separates empty and unrelated reports from authenticated own-source loss and jitter', {timeout: 5000}, async () => {
  const state = await setup();
  function rr(records: {ssrc: number; fractionLost: number; lost: number; highestSequence: number; jitter: number; lsr: number; dlsr: number}[]) {
    const bytes = Buffer.alloc(8 + records.length * 24); bytes[0] = 0x80 | records.length; bytes[1] = 201;
    bytes.writeUInt16BE(bytes.length / 4 - 1, 2); bytes.writeUInt32BE(777, 4);
    records.forEach((record, index) => {
      const at = 8 + index * 24; bytes.writeUInt32BE(record.ssrc, at); bytes[at + 4] = record.fractionLost;
      bytes.writeIntBE(record.lost, at + 5, 3); bytes.writeUInt32BE(record.highestSequence, at + 8);
      bytes.writeUInt32BE(record.jitter, at + 12); bytes.writeUInt32BE(record.lsr, at + 16); bytes.writeUInt32BE(record.dlsr, at + 20);
    });
    return bytes;
  }
  const record = {ssrc: 12345, fractionLost: 64, lost: -2, highestSequence: 0x1234ffff, jitter: 900, lsr: 0xfedcba98, dlsr: 32768};
  try {
    await send(state.receiver.video, state.contexts.video.rtcp.encrypt(rr([])), state.local.video);
    await send(state.receiver.video, state.contexts.video.rtcp.encrypt(rr([{...record, ssrc: 999}])), state.local.video);
    await send(state.receiver.video, state.contexts.video.rtcp.encrypt(rr([{...record, ssrc: 999}, record])), state.local.video);
    await send(state.receiver.video, state.contexts.video.rtcp.encrypt(rr([{...record, lost: 4, highestSequence: 0x12350001, jitter: 1800}])), state.local.video);
    await send(state.receiver.audio, state.contexts.audio.rtcp.encrypt(rr([{...record, ssrc: 54321, jitter: 480}])), state.local.audio);
    await until(() => state.relay.stats().receiverReports === 5);
    const stats = state.relay.stats(), video = stats.receiverFeedback.video, audio = stats.receiverFeedback.audio;
    assert.equal(video.reports, 4); assert.equal(video.emptyReports, 1); assert.equal(video.unmatchedBlocks, 2); assert.equal(video.matchingBlocks, 2);
    assert.equal(video.first!.fractionLost, 64); assert.equal(video.first!.cumulativePacketsLost, -2);
    assert.equal(video.first!.extendedHighestSequence, 0x1234ffff); assert.equal(video.first!.jitterTicks, 900); assert.equal(video.first!.jitterMs, 10);
    assert.equal(video.first!.lastSenderReport, 0xfedcba98); assert.equal(video.first!.delaySinceLastSenderReport, 32768);
    assert.equal(video.latest!.cumulativePacketsLost, 4); assert.equal(video.latest!.extendedHighestSequence, 0x12350001); assert.equal(video.latest!.jitterMs, 20);
    assert.ok(video.latest!.atMs >= video.first!.atMs); assert.equal(audio.matchingBlocks, 1); assert.equal(audio.latest!.jitterMs, 20);
    assert.deepEqual(Object.keys(video.latest!).sort(), ['atMs', 'fractionLost', 'cumulativePacketsLost', 'extendedHighestSequence', 'jitterTicks', 'jitterMs', 'lastSenderReport', 'delaySinceLastSenderReport'].sort());
    video.latest!.cumulativePacketsLost = 999; video.first!.fractionLost = 255;
    assert.equal(state.relay.stats().receiverFeedback.video.latest!.cumulativePacketsLost, 4);
    assert.equal(state.relay.stats().receiverFeedback.video.first!.fractionLost, 64);
    assert.equal(state.relay.stats().droppedPackets, 0); assert.deepEqual(state.errors, []);
  } finally {await state.close();}
});

test('forged and wrong-endpoint receiver reports cannot populate own-source reception evidence', {timeout: 5000}, async () => {
  const state = await setup(), rogue = await udp();
  try {
    const rr = Buffer.alloc(32); rr[0] = 0x81; rr[1] = 201; rr.writeUInt16BE(7, 2); rr.writeUInt32BE(777, 4); rr.writeUInt32BE(12345, 8);
    rr.writeUInt32BE(1000, 16);
    const forged = state.contexts.video.rtcp.encrypt(rr); forged[forged.length - 1] ^= 1;
    await send(state.receiver.video, forged, state.local.video);
    await send(rogue, state.contexts.video.rtcp.encrypt(rr), state.local.video);
    await wait(30);
    assert.equal(state.relay.stats().receiverReports, 0);
    assert.deepEqual(state.relay.stats().receiverFeedback.video, {reports: 0, emptyReports: 0, matchingBlocks: 0, unmatchedBlocks: 0});
    assert.equal(state.relay.stats().dropsByRole.invalidFeedback, 1);
    assert.equal(state.relay.stats().videoPackets, 0); assert.equal(state.relay.stats().audioPackets, 0);
  } finally {await close(rogue); await state.close();}
});

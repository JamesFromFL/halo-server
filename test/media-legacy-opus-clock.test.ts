import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {randomBytes, createHash} from 'node:crypto';
import {setTimeout as delay} from 'node:timers/promises';
import type {PrepareStreamRequest, StartStreamRequest} from '@homebridge/hap-nodejs';
import {RtpPacket, RtpHeader, SrtpSession, SrtcpSession, ProtectionProfileAes128CmHmacSha1_80} from 'werift-rtp';
import {HomeKitRtpRelay} from '../src/media/rtp-relay.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
type Kind = 'video' | 'audio';
async function udp(): Promise<Socket> {const s = createSocket('udp4'); await new Promise<void>((resolve, reject) => {s.once('error', reject); s.bind(0, '127.0.0.1', resolve);}); return s;}
async function close(s: Socket) {await new Promise<void>(resolve => {try {s.close(resolve);} catch {resolve();}});}
async function send(s: Socket, bytes: Buffer, port: number) {await new Promise<void>((resolve, reject) => s.send(bytes, port, '127.0.0.1', failure => failure ? reject(failure) : resolve()));}
async function until(check: () => boolean) {const end = performance.now() + 2000; while (!check()) {assert.ok(performance.now() < end, 'bounded generated receiver condition'); await delay(5);}}
function sr(ssrc: number, timestamp: number, ntp: number) {const b = Buffer.alloc(28); b[0] = 128; b[1] = 200; b.writeUInt16BE(6, 2); b.writeUInt32BE(ssrc, 4);
  b.writeUInt32BE(Math.floor(ntp), 8); b.writeUInt32BE(Math.floor(ntp % 1 * 2 ** 32), 12); b.writeUInt32BE(timestamp >>> 0, 16); return b;}
function rtp(kind: Kind, sequence: number, timestamp: number, payload: Buffer) {return new RtpPacket(new RtpHeader({sequenceNumber: sequence,
  timestamp: timestamp >>> 0, ssrc: kind === 'video' ? 100 : 200, payloadType: kind === 'video' ? 99 : 110, marker: true}), payload).serialize();}
function silence(packetMs: number) {const frames = packetMs / 20; return frames === 1 ? Buffer.from([0xf8, 0xff, 0xfe]) : Buffer.from([0xfb, frames, ...Array(frames).fill([0xff, 0xfe]).flat()]);}
const hash = (b: Buffer) => createHash('sha256').update(b).digest('hex');
async function receiver(rateKhz: 16 | 24, packetMs: 20 | 40 | 60) {
  assertPrivateLoopback();
  const sockets = {video: await udp(), audio: await udp()}, reservations = {video: await udp(), audio: await udp()}, source = await udp();
  const local = {video: reservations.video.address().port, audio: reservations.audio.address().port}; await Promise.all(Object.values(reservations).map(close));
  const prepared: PrepareStreamRequest = {sessionID: 'legacy-opus-clock', sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
    video: {port: sockets.video.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)},
    audio: {port: sockets.audio.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)}};
  const selected: StartStreamRequest = {sessionID: prepared.sessionID, type: 'start' as StartStreamRequest['type'],
    video: {codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 30, pt: 99, ssrc: 1, max_bit_rate: 400, rtcp_interval: 0.1, mtu: 1200},
    audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: rateKhz, packet_time: packetMs,
      pt: 110, ssrc: 2, max_bit_rate: 24, rtcp_interval: 0.1, comfort_pt: 13, comfortNoiseEnabled: false}};
  const packets: Record<Kind, RtpPacket[]> = {video: [], audio: []}, reports: Record<Kind, {timestamp: number; ntp: number}[]> = {video: [], audio: []};
  const errors: unknown[] = [];
  for (const kind of ['video', 'audio'] as const) {
    const key = prepared[kind], config = {profile: ProtectionProfileAes128CmHmacSha1_80, keys: {localMasterKey: key.srtp_key, localMasterSalt: key.srtp_salt,
      remoteMasterKey: key.srtp_key, remoteMasterSalt: key.srtp_salt}}, crypto = new SrtpSession(config), control = new SrtcpSession(config);
    sockets[kind].on('message', bytes => {try {
      if (bytes[1] >= 192 && bytes[1] <= 223) {const plain = control.decrypt(bytes); if (plain[1] === 200) reports[kind].push({timestamp: plain.readUInt32BE(16), ntp: plain.readUInt32BE(8) + plain.readUInt32BE(12) / 2 ** 32});}
      else packets[kind].push(RtpPacket.deSerialize(crypto.decrypt(bytes)));
    } catch (failure) {errors.push(failure);}});
  }
  const relay = new HomeKitRtpRelay({prepared, selected, local, ssrc: {video: 12345, audio: 54321}, requestKeyFrame() {}}); await relay.start();
  // Exercise outbound modulo rollover without depending on a random timestamp
  // landing near it. The receiver oracle below is independent of relay helpers.
  (relay as unknown as {channels: {audio: {base: number}}}).channels.audio.base = 0xffffff00;
  return {relay, selected, source, packets, reports, errors,
    async close() {await relay.close(); await Promise.all([...Object.values(sockets), source].map(close)); assert.equal(relay.proveClosed(), true);}};
}

for (const rateKhz of [16, 24] as const) for (const packetMs of [20, 40, 60] as const)
test(`legacy receiver independently expects ${rateKhz} kHz ${packetMs} ms Opus wire ticks, including a genuine source gap and rollover`, {timeout: 5000}, async () => {
  const f = await receiver(rateKhz, packetMs), ntp = Date.now() / 1000 + 2208988800, payload = silence(packetMs), inputBase = 0xfffffc40;
  try {
    const ports = await f.relay.addGeneration('one'), ready = f.relay.activateGeneration('one');
    await send(f.source, sr(100, 0, ntp), ports.videoPort); await send(f.source, sr(200, inputBase, ntp), ports.audioPort);
    await send(f.source, rtp('video', 0, 0, Buffer.from([0x65, 1, 2, 3])), ports.videoPort);
    await send(f.source, rtp('audio', 0, inputBase, payload), ports.audioPort); await ready;
    const positions = [0, 1, 3, 4];
    for (const position of positions.slice(1)) await send(f.source, rtp('audio', position, inputBase + position * packetMs * 48, payload), ports.audioPort);
    await until(() => f.packets.audio.length === positions.length && f.reports.audio.length >= 2);
    const wireTicksPerPacket = rateKhz * packetMs; // Independent legacy HAP receiver contract, not RFC 7587's 48 kHz encoder clock.
    assert.equal(f.relay.stats().audioRtpClockRateHz, rateKhz * 1000);
    for (let index = 1; index < positions.length; index++) {
      assert.equal((f.packets.audio[index].header.timestamp - f.packets.audio[index - 1].header.timestamp) >>> 0,
        (positions[index] - positions[index - 1]) * wireTicksPerPacket);
      assert.equal((f.packets.audio[index].header.sequenceNumber - f.packets.audio[index - 1].header.sequenceNumber) & 65535, 1);
    }
    assert.ok(f.packets.audio[1].header.timestamp < f.packets.audio[0].header.timestamp, 'actual outbound timestamp wraps');
    for (const packet of f.packets.audio) assert.equal(hash(packet.payload), hash(payload), 'no codec payload/DSP change');
    const first = f.reports.audio[0], last = f.reports.audio.at(-1)!;
    assert.ok(Math.abs(((last.timestamp - first.timestamp) >>> 0) - (last.ntp - first.ntp) * rateKhz * 1000) <= 2,
      'authenticated sender reports use the same independently selected wire clock');
    assert.deepEqual(f.errors, []);
  } finally {await f.close();}
});

for (const shiftMs of [-250, 250]) test(`legacy wire conversion retains ${shiftMs} ms source A/V phase and real audio gaps across quality handoff`, {timeout: 5000}, async () => {
  const f = await receiver(24, 20), ntp = Date.now() / 1000 + 2208988800, payload = silence(20), firstBase = 0xfffffc40;
  try {
    const ports = await f.relay.addGeneration('first'), ready = f.relay.activateGeneration('first');
    await send(f.source, sr(100, 0, ntp), ports.videoPort); await send(f.source, sr(200, firstBase, ntp + shiftMs / 1000), ports.audioPort);
    await send(f.source, rtp('video', 0, 0, Buffer.from([0x65, 1, 2, 3])), ports.videoPort);
    await send(f.source, rtp('audio', 0, firstBase, payload), ports.audioPort); await ready;
    for (const position of [1, 3, 4]) await send(f.source, rtp('audio', position, firstBase + position * 960, payload), ports.audioPort);
    await until(() => f.packets.audio.length === 4);
    const next = await f.relay.addGeneration('next'), changing = f.relay.activateGeneration('next');
    await send(f.source, sr(100, 700000, ntp), next.videoPort); await send(f.source, sr(200, 600000, ntp + shiftMs / 1000), next.audioPort);
    await send(f.source, rtp('audio', 0, 600000 + 5 * 960, payload), next.audioPort);
    await send(f.source, rtp('video', 0, 700000 + 9000, Buffer.from([0x65, 1, 2, 3])), next.videoPort); await changing;
    await f.relay.removeGeneration('first');
    for (const position of [6, 8]) await send(f.source, rtp('audio', position - 5, 600000 + position * 960, payload), next.audioPort);
    await until(() => f.packets.audio.length === 7 && f.packets.video.length === 2 && f.reports.audio.length > 0 && f.reports.video.length > 0);
    const positions = [0, 1, 3, 4, 5, 6, 8];
    for (let i = 1; i < positions.length; i++) assert.equal((f.packets.audio[i].header.timestamp - f.packets.audio[i - 1].header.timestamp) >>> 0, (positions[i] - positions[i - 1]) * 480);
    const signed = (to: number, from: number) => (to - from) | 0, video = f.reports.video[0], audio = f.reports.audio[0];
    const audioSeconds = audio.ntp + signed(f.packets.audio[0].header.timestamp, audio.timestamp) / 24000;
    const videoSeconds = video.ntp + signed(f.packets.video[0].header.timestamp, video.timestamp) / 90000;
    assert.ok(Math.abs((audioSeconds - videoSeconds) * 1000 - shiftMs) < 45, 'unchanged signed source A/V criterion');
    assert.ok(Math.abs(f.relay.stats().lastHandoverAudioOffsetMs! - shiftMs) < 0.1);
    assert.deepEqual(f.errors, []);
  } finally {await f.close();}
});

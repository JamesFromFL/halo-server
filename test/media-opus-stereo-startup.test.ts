import test, {after} from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {spawn} from 'node:child_process';
import {randomBytes, createHash} from 'node:crypto';
import {mkdir, writeFile} from 'node:fs/promises';
import {setTimeout as delay} from 'node:timers/promises';
import type {PrepareStreamRequest, StartStreamRequest} from '@homebridge/hap-nodejs';
import {RtpPacket, SrtpSession, SrtcpSession, ProtectionProfileAes128CmHmacSha1_80} from 'werift-rtp';
import {ReceivedMedia} from '../src/media/received-media.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {opusSamples} from '../scripts/analyze-source.ts';

type Track = 'video' | 'audio';
interface PacketRow {timestamp: number; samples: number; configuration: number; codedChannels: 1 | 2; payloadHash: string; atMs: number}
interface ClockRow {timestamp: number; ntpSeconds: number; ntpFraction: number; atMs: number}
const reports: object[] = [];
const scale = 1n << 32n;
async function udp(): Promise<Socket> {const socket = createSocket('udp4'); await new Promise<void>((resolve, reject) => {
  socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve);
}); return socket;}
async function close(socket: Socket) {await new Promise<void>(resolve => {try {socket.close(() => resolve());} catch {resolve();}});}
async function until(check: () => boolean, limit = 6000) {const deadline = performance.now() + limit;
  while (!check()) {assert.ok(performance.now() < deadline, 'bounded generated condition'); await delay(10);}
}
function row(bytes: Buffer): PacketRow {
  const packet = RtpPacket.deSerialize(bytes);
  return {timestamp: packet.header.timestamp, samples: opusSamples(packet.payload), configuration: packet.payload[0] >> 3, codedChannels: packet.payload[0] & 4 ? 2 : 1,
    payloadHash: createHash('sha256').update(packet.payload).digest('hex'), atMs: performance.now()};
}
function clock(bytes: Buffer): ClockRow | undefined {
  if (bytes[1] !== 200 || bytes.length < 28) return;
  return {timestamp: bytes.readUInt32BE(16), ntpSeconds: bytes.readUInt32BE(8), ntpFraction: bytes.readUInt32BE(12), atMs: performance.now()};
}
function projectClock(bytes: Buffer, track: Track, offsetMs: number): Buffer {
  // Advance both SR reference points along the SAME actual generated RTP/NTP
  // mapping. This changes its admitted origin, never the content's A/V phase.
  const copy = Buffer.from(bytes), delta = BigInt(Math.round(offsetMs * 1e6)) * scale / 1000000000n;
  for (let at = 0; at < copy.length; at += (copy.readUInt16BE(at + 2) + 1) * 4) {
    if (copy[at + 1] !== 200) continue;
    copy.writeBigUInt64BE(copy.readBigUInt64BE(at + 8) + delta, at + 8);
    const ticks = Math.round(offsetMs * (track === 'video' ? 90 : 48));
    copy.writeUInt32BE((copy.readUInt32BE(at + 16) + ticks) >>> 0, at + 16);
  }
  return copy;
}
async function generatedSource(ingest: (track: Track, bytes: Buffer, rtcp: boolean) => void) {
  const sockets = {video: await udp(), audio: await udp()};
  const audio: PacketRow[] = [], videoAt: number[] = [];
  for (const track of ['video', 'audio'] as const) sockets[track].on('message', bytes => {
    const rtcp = bytes[1] >= 192 && bytes[1] <= 223;
    if (!rtcp) {if (track === 'audio') audio.push(row(bytes)); else videoAt.push(performance.now());}
    ingest(track, bytes, rtcp);
  });
  const child = spawn('/usr/bin/ffmpeg', ['-hide_banner', '-loglevel', 'error', '-nostdin',
    '-re', '-readrate_initial_burst', '0', '-f', 'lavfi', '-i', 'testsrc2=size=640x360:rate=15',
    '-re', '-readrate_initial_burst', '0', '-f', 'lavfi', '-i', 'aevalsrc=0.11*sin(2*PI*(203*t+13*t*t))+0.03*sin(2*PI*1103*t):s=48000',
    '-map', '0:v', '-c:v', 'libx264', '-threads', '1', '-preset', 'ultrafast', '-tune', 'zerolatency', '-profile:v', 'high',
    '-level:v', '5.0', '-8x8dct', '1', '-coder:v', '1', '-bf', '0', '-pix_fmt', 'yuv420p', '-g', '15', '-sc_threshold', '0',
    '-b:v', '500k', '-maxrate', '500k', '-bufsize', '1000k', '-payload_type', '96', '-f', 'rtp',
    `rtp://127.0.0.1:${sockets.video.address().port}?rtcpport=${sockets.video.address().port}&pkt_size=1100`,
    // CELT-only low-delay, 16 kHz coded bandwidth, mono/20 ms. Opus RTP always
    // uses a 48 kHz clock and may legitimately negotiate opus/48000/2.
    '-map', '1:a', '-c:a', 'libopus', '-application', 'lowdelay', '-ac', '1', '-ar', '16000', '-frame_duration', '20', '-b:a', '32k',
    '-payload_type', '111', '-f', 'rtp', `rtp://127.0.0.1:${sockets.audio.address().port}?rtcpport=${sockets.audio.address().port}&pkt_size=1100`],
    {stdio: ['ignore', 'ignore', 'pipe'], detached: false});
  let stderr = ''; child.stderr.on('data', bytes => {stderr = (stderr + bytes.toString()).slice(-8192);});
  const ended = new Promise<void>(resolve => child.once('close', () => resolve()));
  await new Promise<void>((resolve, reject) => {child.once('spawn', resolve); child.once('error', reject);});
  return {audio, videoAt, async close() {child.kill('SIGKILL'); await ended; await Promise.all(Object.values(sockets).map(close)); assert.equal(stderr, '');}};
}

interface Scenario {name: string; channels: 1 | 2; lateMs: number; anchorMs: number; burstMs: number; outputRateKHz?: 16 | 24; clockCorrectionTicks?: number}
const cases: readonly Scenario[] = [
  {name: 'mono-control-cold', channels: 1, lateMs: 0, anchorMs: 0, burstMs: 0},
  {name: 'stereo-contract-cold', channels: 2, lateMs: 0, anchorMs: 0, burstMs: 0},
  {name: 'stereo-contract-cold-shifted-sr', channels: 2, lateMs: 0, anchorMs: 369.5, burstMs: 0},
  {name: 'stereo-contract-late', channels: 2, lateMs: 2200, anchorMs: 0, burstMs: 0},
  {name: 'stereo-contract-late-shifted-sr', channels: 2, lateMs: 2200, anchorMs: 369.5, burstMs: 0},
  {name: 'stereo-contract-bursty', channels: 2, lateMs: 0, anchorMs: 369.5, burstMs: 150},
  {name: 'stereo-contract-24khz', channels: 2, lateMs: 0, anchorMs: 369.5, burstMs: 0, outputRateKHz: 24},
  {name: 'deliberately-inconsistent-source-clock', channels: 2, lateMs: 0, anchorMs: 0, burstMs: 0, clockCorrectionTicks: 310},
  {name: 'deliberately-inconsistent-clock-24khz', channels: 2, lateMs: 0, anchorMs: 0, burstMs: 0, outputRateKHz: 24, clockCorrectionTicks: 310},
  {name: 'deliberately-inconsistent-field-sized-clock', channels: 2, lateMs: 0, anchorMs: 0, burstMs: 0, outputRateKHz: 24, clockCorrectionTicks: -678.288},
];
for (const scenario of cases) test(`mono-coded CELT-WB source with ${scenario.name} ${scenario.clockCorrectionTicks ? 'rejects SR jitter without moving continuous media samples' : 'preserves every initial Opus timestamp duration'}`, {timeout: 15000}, async () => {
  assertPrivateLoopback();
  const receiver = {video: await udp(), audio: await udp()}, reservation = {video: await udp(), audio: await udp()};
  const local = {video: reservation.video.address().port, audio: reservation.audio.address().port}; await Promise.all(Object.values(reservation).map(close));
  const prepared: PrepareStreamRequest = {sessionID: scenario.name, sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
    video: {port: receiver.video.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)},
    audio: {port: receiver.audio.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)}};
  const selected: StartStreamRequest = {sessionID: scenario.name, type: 'start' as StartStreamRequest['type'],
    video: {codec: 0, profile: 2, level: 2, packetizationMode: 0, width: 320, height: 180, fps: 30, pt: 99, ssrc: 1, max_bit_rate: 500, rtcp_interval: 0.5, mtu: 1200},
    audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: scenario.outputRateKHz ?? 16, packet_time: 20, pt: 110, ssrc: 2,
      max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}};
  const delivered: PacketRow[] = [], encoded: PacketRow[] = [], encoderClocks: ClockRow[] = [], errors: unknown[] = [];
  const key = prepared.audio, config = {profile: ProtectionProfileAes128CmHmacSha1_80, keys: {
    localMasterKey: key.srtp_key, localMasterSalt: key.srtp_salt, remoteMasterKey: key.srtp_key, remoteMasterSalt: key.srtp_salt}};
  const srtp = new SrtpSession(config), srtcp = new SrtcpSession(config);
  receiver.audio.on('message', bytes => {try {
    if (bytes[1] >= 192 && bytes[1] <= 223) {srtcp.decrypt(bytes); return;}
    delivered.push(row(srtp.decrypt(bytes)));
  } catch (failure) {errors.push(failure);}});
  const media = new ReceivedMedia({video: {payloadType: 96}, audio: {codec: 'opus', payloadType: 111, channels: scenario.channels}, requestKeyFrame() {}});
  // A test-only private UDP observation hop records the actual encoder RTP that
  // the unchanged production relay consumes; no payload/timestamp is rewritten.
  const observe = {video: await udp(), audio: await udp()}, original = media.liveGeneration.bind(media);
  let destination: {videoPort: number; audioPort: number} | undefined, generations = 0, shutting = false;
  let correctionAtEncoderPacket: number | undefined;
  for (const track of ['video', 'audio'] as const) observe[track].on('message', bytes => {
    if (shutting || !destination) return;
    if (track === 'audio') {
      if (bytes[1] >= 192 && bytes[1] <= 223) {const value = clock(bytes); if (value) encoderClocks.push(value);}
      else {
        encoded.push(row(bytes));
        if (scenario.clockCorrectionTicks && correctionAtEncoderPacket === undefined && encoded.length >= 4 && sourceClocks.audio) {
          const correction = Buffer.from(sourceClocks.audio);
          const units = BigInt(Math.round(scenario.clockCorrectionTicks * 1000000)) * scale / 48000000000n;
          for (let at = 0; at < correction.length; at += (correction.readUInt16BE(at + 2) + 1) * 4)
            if (correction[at + 1] === 200) correction.writeBigUInt64BE(correction.readBigUInt64BE(at + 8) - units, at + 8);
          // Intentional fixture fault: unlike projectClock, this changes the
          // audio RTP/NTP mapping without changing any source RTP. NTP precision
          // also permits the fractional field-sized correction under investigation.
          // It is a hypothesis probe, never a claim about Ring's actual clocks.
          correctionAtEncoderPacket = encoded.length; media.pushAudioRtcp(correction);
        }
      }
    }
    observe[track].send(bytes, track === 'video' ? destination.videoPort : destination.audioPort, '127.0.0.1', failure => {if (failure && !shutting) errors.push(failure);});
  });
  media.liveGeneration = async (request, ports, signal, onFailure) => {
    generations++; destination = ports;
    return original(request, {videoPort: observe.video.address().port, audioPort: observe.audio.address().port}, signal, onFailure);
  };
  let source: Awaited<ReturnType<typeof generatedSource>> | undefined, admitted = scenario.lateMs === 0;
  const sourceClocks: Partial<Record<Track, Buffer>> = {}, backlog: {track: Track; data: Buffer}[] = [];
  let burstTimer: ReturnType<typeof setTimeout> | undefined, burstFinished = scenario.burstMs === 0;
  const push = (track: Track, data: Buffer) => track === 'video' ? media.pushVideo(data) : media.pushAudio(data);
  try {
    source = await generatedSource((track, bytes, rtcp) => {
      if (rtcp) {
        const data = projectClock(bytes, track, scenario.anchorMs); sourceClocks[track] = data;
        if (admitted) {if (track === 'video') media.pushVideoRtcp(data); else media.pushAudioRtcp(data);} return;
      }
      if (!admitted) return;
      if (!burstFinished) {
        backlog.push({track, data: Buffer.from(bytes)}); assert.ok(backlog.length <= 256);
        burstTimer ??= setTimeout(() => {burstFinished = true; for (const packet of backlog.splice(0)) push(packet.track, packet.data);}, scenario.burstMs);
      } else push(track, bytes);
    });
    if (scenario.lateMs) {
      await until(() => source!.audio.length >= scenario.lateMs / 20); admitted = true;
      if (sourceClocks.video) media.pushVideoRtcp(sourceClocks.video);
      if (sourceClocks.audio) media.pushAudioRtcp(sourceClocks.audio);
    }
    const startAt = performance.now(), branch = await media.live({prepared, selected, local, ssrc: {video: 12345, audio: 54321}, maximumDurationMs: 10000}, new AbortController().signal);
    const startupMs = performance.now() - startAt; await until(() => delivered.length >= 65);
    const stats = branch.stats(); await branch.close(); await delay(20);
    assert.deepEqual(errors, []); assert.equal(generations, 1); assert.equal(stats.relay?.generationSwitches, 1); assert.equal(stats.relay?.droppedPackets, 0);
    assert.ok(source.audio.length > 0); assert.ok(source.audio.every(packet => packet.configuration === 23 && packet.samples === 960 && packet.codedChannels === 1), 'actual generated source is CELT-WB mono / 20 ms');
    assert.ok(delivered.every(packet => packet.samples === 960 && packet.codedChannels === 1), 'receiver output is actually mono / 20 ms');
    const wireClockHz=selected.audio.sample_rate*1000;
    const mismatch = (packets: PacketRow[], clockHz=48000) => packets.slice(1).flatMap((packet, index) => {
      const previous = packets[index], delta = (packet.timestamp - previous.timestamp) >>> 0, expected=previous.samples*clockHz/48000;
      return delta === expected ? [] : [{index: index + 1, expectedTicks: expected, actualTicks: delta, errorTicks: delta - expected}];
    });
    const encoderMismatch = mismatch(encoded), deliveredMismatch = mismatch(delivered,wireClockHz);
    assert.deepEqual(mismatch(source.audio), [], 'the source audio RTP remains contiguous even in the injected SR fault cases');
    // Payload hashes identify actual corresponding packets without retaining
    // generated audio in the evidence receipt or confusing RTP random bases.
    let search = 0; const mapped = delivered.map(packet => {
      const index = encoded.findIndex((value, index) => index >= search && value.payloadHash === packet.payloadHash);
      assert.ok(index >= search); search = index + 1; return {encoderIndex: index, encoded: encoded[index].timestamp, delivered: packet.timestamp};
    });
    for(let i=1;i<mapped.length;i++)assert.equal(mapped[i].encoderIndex,mapped[i-1].encoderIndex+1,'no encoder audio packet may be skipped inside the delivered span');
    // Use actual corresponding payloads and encoder RTP differences, never a
    // packet counter: genuine source timestamp gaps must survive wire conversion.
    assert.ok(mapped.every(packet => ((packet.delivered-mapped[0].delivered)|0)===Math.round(((packet.encoded-mapped[0].encoded)|0)*wireClockHz/48000)),
      'legacy wire timeline preserves actual encoder-time differences at the selected clock rate');
    const receipt = {scenario, syntheticOnly: true, inputRtpClockHz: 48000, encoderRtpClockHz: 48000, homeKitAudioWireClockHz: wireClockHz, inputCodedChannels: 1, sourceConfigurations: [...new Set(source.audio.map(packet => packet.configuration))],
      outputConfigurations: [...new Set(delivered.map(packet => packet.configuration))], outputPayloadSamples48kPerPacket: [...new Set(delivered.map(packet => packet.samples))],
      startupMs, encoderPackets: encoded.length, deliveredPackets: delivered.length, initialEncoderPacketsNotDelivered: mapped[0].encoderIndex, encoderMismatch, deliveredMismatch, correctionAtEncoderPacket,
      firstEncoderSteps: encoded.slice(1, 13).map((packet, index) => (packet.timestamp - encoded[index].timestamp) >>> 0),
      firstDeliveredSteps: delivered.slice(1, 13).map((packet, index) => (packet.timestamp - delivered[index].timestamp) >>> 0),
      deliveredFirst560MsArrivalSpanMs: delivered.length >= 28 ? delivered[27].atMs - delivered[0].atMs : null,
      encoderClocks: encoderClocks.slice(0, 3), generationCount: generations, relayDrops: stats.relay?.droppedPackets,
      note: 'Generated transport regression only. It does not reproduce Ring DSP, Apple buffering or sensor capture timestamps.'};
    reports.push(receipt);
    if (scenario.clockCorrectionTicks) assert.ok(correctionAtEncoderPacket !== undefined, 'the explicit source clock-map jitter was injected');
    assert.deepEqual(encoderMismatch, [], JSON.stringify(receipt)); assert.deepEqual(deliveredMismatch, [], JSON.stringify(receipt));
    assert.equal(branch.proveClosed(), true);
  } finally {
    clearTimeout(burstTimer); await media.close(); shutting = true; await source?.close();
    await Promise.all([...Object.values(observe), ...Object.values(receiver)].map(close));
  }
});
after(async () => {
  await mkdir(new URL('../evidence/received-media/', import.meta.url), {recursive: true});
  await writeFile(new URL('../evidence/received-media/opus-stereo-startup-live-repaired.json', import.meta.url), JSON.stringify({
    scope: 'Offline generated stereo-negotiated / mono-coded Opus startup regression; no private captures, Ring account, LAN or camera access', reports,
  }, null, 2) + '\n');
});

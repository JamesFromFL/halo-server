import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {randomBytes} from 'node:crypto';
import {mkdtemp, readFile, writeFile, rm, stat} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {setTimeout as delay} from 'node:timers/promises';
import {RtpPacket, SrtpSession, SrtcpSession, ProtectionProfileAes128CmHmacSha1_80} from 'werift-rtp';
import type {PrepareStreamRequest, StartStreamRequest, CameraRecordingConfiguration} from '@homebridge/hap-nodejs';
import type {CameraData} from 'ring-client-api';
import {DeliveryProbe} from '../src/delivery-probe.ts';
import {ReceivedMedia} from '../src/media/received-media.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {SafetyGate} from '../src/safety.ts';
import {launchCaptureProcess} from '../src/capture-process.ts';
import type {RecordingChunk} from '../src/homekit.ts';
import {syntheticRtpSource, annexB, opusOgg} from './media-fixture.ts';

const exec = promisify(execFile);
async function udp(): Promise<Socket> {
  const socket = createSocket('udp4');
  await new Promise<void>((resolve, reject) => {socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve);});
  return socket;
}
async function close(socket: Socket): Promise<void> {await new Promise<void>(resolve => {try {socket.close(() => resolve());} catch {resolve();}});}
async function until(check: () => boolean, maximumMs = 5000): Promise<void> {
  const deadline = performance.now() + maximumMs;
  while (!check() && performance.now() < deadline) await delay(10);
  assert.ok(check(), 'bounded fixture condition');
}
function readDump(data: Buffer): Record<'video' | 'audio', Buffer[]> {
  assert.equal(data.subarray(0, 8).toString(), 'HALORTP1');
  const result: Record<'video' | 'audio', Buffer[]> = {video: [], audio: []};
  for (let offset = 8; offset < data.length;) {
    assert.ok(offset + 13 <= data.length); const kind = data[offset] === 1 ? 'video' : data[offset] === 2 ? 'audio' : undefined;
    assert.ok(kind); const size = data.readUInt32BE(offset + 9); offset += 13; assert.ok(offset + size <= data.length);
    result[kind].push(data.subarray(offset, offset + size)); offset += size;
  }
  return result;
}

test('actual delivered RTP diagnostic equals independently authenticated SRTP through a quality change; observers cannot corrupt delivery', {timeout: 18000}, async context => {
  assertPrivateLoopback(); const directory = await mkdtemp(join(tmpdir(), 'halo-delivery-live-'));
  const receiver = {video: await udp(), audio: await udp()}, reserve = {video: await udp(), audio: await udp()};
  context.after(async () => {await Promise.all([...Object.values(receiver), ...Object.values(reserve)].map(close)); await rm(directory, {recursive: true, force: true});});
  const local = {video: reserve.video.address().port, audio: reserve.audio.address().port}; await Promise.all(Object.values(reserve).map(close));
  const prepared: PrepareStreamRequest = {sessionID: 'delivery-proof', sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
    video: {port: receiver.video.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)},
    audio: {port: receiver.audio.address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)}};
  const selected: StartStreamRequest = {sessionID: prepared.sessionID, type: 'start' as StartStreamRequest['type'],
    video: {codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99, ssrc: 1, max_bit_rate: 500, rtcp_interval: 0.5, mtu: 1200},
    audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20, pt: 110, ssrc: 2,
      max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}};
  const diagnostic = new DeliveryProbe({directory, diagnostic: {runId: 'live_delivered_fixture', ticketId: 1}});
  context.after(() => diagnostic.close());
  const packets: Record<'video' | 'audio', Buffer[]> = {video: [], audio: []}, reports: Record<'video' | 'audio', Buffer[]> = {video: [], audio: []};
  const errors: unknown[] = [];
  for (const kind of ['video', 'audio'] as const) {
    const key = prepared[kind], config = {profile: ProtectionProfileAes128CmHmacSha1_80, keys: {
      localMasterKey: key.srtp_key, localMasterSalt: key.srtp_salt, remoteMasterKey: key.srtp_key, remoteMasterSalt: key.srtp_salt}};
    const rtp = new SrtpSession(config), rtcp = new SrtcpSession(config);
    receiver[kind].on('message', bytes => {try {
      if (bytes[1] >= 192 && bytes[1] <= 223) reports[kind].push(rtcp.decrypt(bytes));
      else packets[kind].push(rtp.decrypt(bytes));
    } catch (failure) {errors.push(failure);}});
  }
  const media = new ReceivedMedia({video: {payloadType: 96}, audio: {codec: 'opus', payloadType: 111, channels: 1}, requestKeyFrame() {},
    deliveryProbe: {pushRtp(kind, packet) {diagnostic.pushRtp(kind, packet); packet.fill(0); throw new Error('optional-observer-fault');},
      observeClock(kind, report) {diagnostic.observeClock(kind, report); report.fill(0); throw new Error('optional-observer-fault');}}});
  let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined;
  try {
    producer = await syntheticRtpSource(media);
    const branch = await media.live({prepared, selected, local, ssrc: {video: 12345, audio: 54321}, maximumDurationMs: 12000}, new AbortController().signal);
    await until(() => packets.video.filter(packet => RtpPacket.deSerialize(packet).header.marker).length >= 15 && packets.audio.length >= 30);
    await branch.reconfigure({sessionID: selected.sessionID, type: 'reconfigure' as any,
      video: {width: 160, height: 90, fps: 10, max_bit_rate: 120, rtcp_interval: 0.5}});
    const count = packets.video.length; await until(() => packets.video.slice(count).filter(packet => RtpPacket.deSerialize(packet).header.marker).length >= 8);
    const stats = branch.stats(); await branch.close(); await delay(20); await diagnostic.close();
    assert.deepEqual(errors, []); assert.equal(branch.proveClosed(), true); assert.equal(stats.relay?.generationSwitches, 2); assert.equal(stats.error, undefined);
    const path = join(directory, 'live', 'live_delivered_fixture-1.rtp'), data = await readFile(path), captured = readDump(data);
    for (const kind of ['video', 'audio'] as const) assert.deepEqual(captured[kind], packets[kind], `${kind} file is exact final authenticated plaintext, including rewritten timestamps and headers`);
    const report = diagnostic.report(); assert.ok('senderClocks' in report.live);
    assert.equal(report.live.senderClocks.video?.first.ssrc, 12345); assert.equal(report.live.senderClocks.audio?.first.ssrc, 54321);
    assert.equal(report.live.originalPacketBytes, data.length); assert.equal(report.recording.diagnostic, 'not-requested');
    for (const kind of ['video', 'audio'] as const) {
      const first = reports[kind].find(report => report[1] === 200)!; assert.ok(first);
      assert.equal(report.live.senderClocks[kind]?.first.rtpTimestamp, first.readUInt32BE(16));
      for (const secret of [prepared[kind].srtp_key, prepared[kind].srtp_salt]) assert.equal(data.includes(secret), false);
    }
    assert.equal((await stat(path)).mode & 0o777, 0o600);
    await writeFile(join(directory, 'video.h264'), annexB(captured.video)); await writeFile(join(directory, 'audio.ogg'), opusOgg(captured.audio.map(packet => RtpPacket.deSerialize(packet).payload)));
    await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', join(directory, 'video.h264'), '-f', 'null', '-'], {timeout: 5000});
    await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-c:a', 'libopus', '-i', join(directory, 'audio.ogg'), '-f', 'null', '-'], {timeout: 5000});
  } finally {
    await producer?.close(); await media.close(); await diagnostic.close(); await Promise.all(Object.values(receiver).map(close)); await rm(directory, {recursive: true, force: true});
  }
});

test('guarded worker captures only actual HDS-returned complete chunks, never prepared recording staging', {timeout: 18000}, async () => {
  assertPrivateLoopback(); const runId = `delivery_${randomBytes(5).toString('hex')}`;
  const root = new URL('../private/', import.meta.url), sourcePath = new URL(`source-diagnostics/${runId}-1.rtp`, root);
  const livePath = new URL(`delivery-diagnostics/live/${runId}-1.rtp`, root), recordPath = new URL(`delivery-diagnostics/recording/${runId}-1.mp4`, root);
  const gate = new SafetyGate({permit: {runId, cameraId: '101', expiresAtMs: performance.now() + 16000, hardMaxSessionMs: 14000, maxOpens: 1, totalCaptureMs: 14000}});
  const ticket = gate.beginOpen('101', 'event', 'synthetic'), signal = new AbortController().signal;
  const child = launchCaptureProcess(gate, {runId, cameraId: '101', purpose: 'event', ticket, signal}, 'synthetic'); child.rpc.handle('stage', () => {});
  const configuration: CameraRecordingConfiguration = {prebufferLength: 4000, eventTriggerTypes: [1], mediaContainerConfiguration: {type: 0, fragmentLength: 1000},
    videoCodec: {type: 0, parameters: {profile: 0, level: 0, bitRate: 500, iFrameInterval: 1000}, resolution: [320, 180, 15]},
    audioCodec: {type: 0, audioChannels: 1, bitrateMode: 0, samplerate: 5, bitrate: 64}};
  let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined, closing = false, draining = false;
  const feedQueue: {kind: string; data: Buffer}[] = [], tasks = new Set<Promise<void>>(); let failure = false;
  const feed = (kind: string, bytes: Buffer) => {
    if (closing) return; const data = Buffer.from(bytes); if (kind === 'audio') data[1] = (data[1] & 128) | 97;
    if (feedQueue.length >= 256) {failure = true; return;} feedQueue.push({kind, data}); if (draining) return; draining = true;
    const task = (async () => {while (feedQueue.length && !child.rpc.closed) await child.rpc.call('feed', feedQueue.shift());})(); tasks.add(task);
    void task.catch(() => {if (!closing) failure = true;}).finally(() => {draining = false; tasks.delete(task);});
  };
  try {
    await child.ready; await child.rpc.call('open', {data: {id: 101, kind: 'stickup_cam', settings: {}} as unknown as CameraData, isDoorbot: false, diagnostic: {runId, ticketId: 1}});
    producer = await syntheticRtpSource({pushVideo: packet => feed('video', packet), pushAudio: packet => feed('audio', packet),
      pushVideoRtcp: packet => feed('videoRtcp', packet), pushAudioRtcp: packet => feed('audioRtcp', packet)});
    const selected = {configuration, audioActive: true}; await child.rpc.call('recordingPrepare', {...selected, streamId: 0}); await delay(1800);
    const prepared: any = await child.rpc.call('status'); assert.ok(prepared.recording.fragments >= 1); assert.equal(prepared.delivery.recording.diagnostic, 'not-requested');
    await assert.rejects(stat(recordPath), {code: 'ENOENT'});
    await child.rpc.call('recordingOpen', {...selected, streamId: 4});
    const chunks: RecordingChunk[] = [];
    for (let index = 0; index < 2; index++) {const result = await child.rpc.call<IteratorResult<RecordingChunk>>('recordingNext'); assert.equal(result.done, false); chunks.push(result.value);}
    await child.rpc.call('fixtureFinishRecording', undefined, 4000);
    while (!chunks.at(-1)?.isLast) {const result = await child.rpc.call<IteratorResult<RecordingChunk>>('recordingNext'); assert.equal(result.done, false); chunks.push(result.value);}
    const delivered: any = await child.rpc.call('status'); await child.rpc.call('recordingClose');
    assert.ok(delivered.delivery.recording.fragments >= 1); assert.equal(delivered.delivery.recording.diagnostic, 'recording-ended'); assert.equal(failure, false);
    closing = true; await producer.close(); producer = undefined; await Promise.allSettled(tasks); await child.close(); gate.finishOpen(ticket, true);
    assert.equal(child.proveClosed(), true); assert.equal(gate.status().opens, 1);
    const data = await readFile(recordPath); assert.deepEqual(data, Buffer.concat(chunks.map(chunk => chunk.data))); assert.equal((await stat(recordPath)).mode & 0o777, 0o600);
    await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', recordPath.pathname, '-f', 'null', '-'], {timeout: 5000});
  } finally {
    closing = true; await producer?.close(); await Promise.allSettled(tasks); await child.close();
    for (const path of [sourcePath, livePath, recordPath]) await rm(path, {force: true});
  }
});

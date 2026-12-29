import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {randomBytes} from 'node:crypto';
import {setTimeout as delay} from 'node:timers/promises';
import type {CameraData} from 'ring-client-api';
import type {PrepareStreamRequest, StartStreamRequest} from '@homebridge/hap-nodejs';
import {SafetyGate} from '../src/safety.ts';
import {SessionDirector} from '../src/sessions.ts';
import {GuardedRingSourceFactory, GuardedRingHandle} from '../src/guarded-ring.ts';
import {RunMetrics} from '../src/metrics.ts';
import {syntheticRtpSource} from './media-fixture.ts';
import type {LiveMediaRequest} from '../src/media/received-media.ts';

async function udp(): Promise<Socket> {const socket = createSocket('udp4'); await new Promise<void>((resolve, reject) => {
  socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve);
}); return socket;}
async function close(socket: Socket): Promise<void> {await new Promise<void>(resolve => {try {socket.close(() => resolve());} catch {resolve();}});}
async function until(check: () => Promise<boolean>, maximumMs = 4000): Promise<void> {
  const end = performance.now() + maximumMs;
  while (!await check()) {assert.ok(performance.now() < end, 'bounded worker condition'); await delay(10);}
}
async function fixture(audioInitiallyAllowed: boolean, holdReports = false) {
  const metrics = new RunMetrics(), receiver = [await udp(), await udp()], reservation = [await udp(), await udp()];
  const local = {video: reservation[0].address().port, audio: reservation[1].address().port}; await Promise.all(reservation.map(close));
  const gate = new SafetyGate({permit: {runId: 'cancel_live_fixture', cameraId: '123', expiresAtMs: performance.now() + 15000,
    hardMaxSessionMs: 13000, maxOpens: 1, totalCaptureMs: 13000}});
  const provider = new GuardedRingSourceFactory({gate, metrics, kind: 'synthetic', account: {
    selectedData: {id: 123, kind: 'stickup_cam', settings: {}} as unknown as CameraData, isDoorbot: false,
    async requestSignallingTicket() {throw new Error('no-physical-signalling');},
  }});
  const director = new SessionDirector({gate, provider, maxAttempts: 1}), owner = director.request({id: 'viewer', cameraId: '123',
    purpose: 'viewer', policyAllowed: true, expiresAtMs: performance.now() + 13000});
  let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined, stopping = false, draining = false, allowAudio = audioInitiallyAllowed;
  const tasks = new Set<Promise<void>>(), queue: {kind: string; data: Buffer}[] = []; let feedFailed = false;
  try {
    const source = await owner.ready; assert.ok(source instanceof GuardedRingHandle);
    const reports = new Map<string, Buffer>();
    const feed = (kind: string, bytes: Buffer) => {
      if (holdReports && kind.endsWith('Rtcp')) { reports.set(kind, Buffer.from(bytes)); return; }
      if (stopping || kind === 'audio' && !allowAudio) return;
      const data = Buffer.from(bytes); if (kind === 'audio') data[1] = (data[1] & 128) | 97;
      if (queue.length >= 256) {feedFailed = true; return;} queue.push({kind, data}); if (draining) return; draining = true;
      const task = (async () => {while (queue.length && !source.process.rpc.closed) await source.process.rpc.call('feed', queue.shift());})(); tasks.add(task);
      void task.catch(() => {if (!stopping) feedFailed = true;}).finally(() => {draining = false; tasks.delete(task);});
    };
    producer = await syntheticRtpSource({pushVideo: data => feed('video', data), pushAudio: data => feed('audio', data),
      pushVideoRtcp: data => feed('videoRtcp', data), pushAudioRtcp: data => feed('audioRtcp', data)});
    const prepared: PrepareStreamRequest = {sessionID: 'cancel-live', sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
      video: {port: receiver[0].address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)},
      audio: {port: receiver[1].address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)}};
    const selected: StartStreamRequest = {sessionID: prepared.sessionID, type: 'start' as StartStreamRequest['type'],
      video: {codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99, ssrc: 1,
        max_bit_rate: 500, rtcp_interval: 0.5, mtu: 1200},
      audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20, pt: 110,
        ssrc: 2, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}};
    const request: LiveMediaRequest = {prepared, selected, local, ssrc: {video: 12345, audio: 54321}, maximumDurationMs: 7000};
    return {source, metrics, request, provider, director, gate, allowAudio() {allowAudio = true;},
      releaseReports() {holdReports = false; for (const [kind, data] of reports) feed(kind, data); reports.clear();},
      async close() {stopping = true; await producer?.close(); await Promise.allSettled(tasks); await director.shutdown();
        await Promise.all(receiver.map(close)); assert.equal(source.proveClosed(), true); assert.equal(provider.proveIdle(), true); assert.equal(feedFailed, false);}};
  } catch (failure) {
    stopping = true; await producer?.close(); await Promise.allSettled(tasks); await director.shutdown(); await Promise.all(receiver.map(close)); throw failure;
  }
}

test('explicit Close cancels actual worker startup and cannot publish a late encoder or a false media failure', {timeout: 15000}, async () => {
  const f = await fixture(false);
  try {
    await until(async () => (await f.source.process.rpc.call<any>('status')).source.video.packets > 0);
    const opening = f.source.startLive(f.request, new AbortController().signal), rejected = assert.rejects(opening, /worker-operation-failed/);
    await until(async () => (await f.source.process.rpc.call<any>('status')).liveStarting === true);
    await f.source.closeLive(); await rejected;
    let status: any = await f.source.process.rpc.call('status');
    assert.equal(status.liveStarting, false); assert.equal(status.live, undefined); assert.equal(status.lastMediaFailure, undefined);
    assert.equal(status.lastMediaCancellation.code, 'live_cancelled');
    assert.equal(f.metrics.rows.filter(row => row.stage === 'source.live_cancelled').length, 1);
    assert.equal(f.metrics.rows.some(row => row.stage === 'source.live_failure'), false);
    f.allowAudio(); await until(async () => (await f.source.process.rpc.call<any>('status')).source.audio.packets > 0);
    await delay(50); status = await f.source.process.rpc.call('status'); assert.equal(status.live, undefined, 'late audio cannot revive a cancelled start');
    await f.source.startLive(f.request, new AbortController().signal);
    status = await f.source.process.rpc.call('status'); assert.ok(status.live.relay.videoPackets > 0);
    assert.equal(f.gate.status().opens, 1, 'a fresh viewer reuses the same independently owned source');
    await f.source.closeLive(); status = await f.source.process.rpc.call('status'); assert.equal(status.live, undefined);
  } finally {await f.close();}
});

test('genuine generated worker startup error retains its fixed cause instead of becoming cancellation or arbitrary text', {timeout: 10000}, async () => {
  const f = await fixture(true);
  try {
    await until(async () => (await f.source.process.rpc.call<any>('status')).source.audio.packets > 0);
    const selected = structuredClone(f.request.selected); selected.video.width = 1920; selected.video.height = 1080; selected.video.fps = 30;
    await assert.rejects(f.source.startLive({...f.request, selected}, new AbortController().signal), /worker-operation-failed/);
    const status: any = await f.source.process.rpc.call('status');
    assert.equal(status.liveStarting, false); assert.equal(status.live, undefined); assert.equal(status.lastMediaCancellation, undefined);
    assert.equal(status.lastMediaFailure.reason, 'selected-h264-level-exceeded');
    const failure = f.metrics.rows.find(row => row.stage === 'source.live_failure');
    assert.equal(failure?.fields.reason, 'selected-h264-level-exceeded'); assert.equal(f.metrics.rows.some(row => row.stage === 'source.live_cancelled'), false);
  } finally {await f.close();}
});


for (const deferred of ['audio', 'reports', 'missing-audio', 'missing-reports'] as const) {
  test(`one live startup budget handles ${deferred} without fallback or reopening`, {timeout: 13000}, async () => {
    const f = await fixture(deferred.endsWith('reports'), deferred.endsWith('reports'));
    try {
      await until(async () => (await f.source.process.rpc.call<any>('status')).source.video.packets > 0);
      const start = performance.now();
      const opening = f.source.startLive(f.request, new AbortController().signal);
      if (deferred.startsWith('missing')) {
        await assert.rejects(opening, /worker-operation-failed/);
        const status = await f.source.process.rpc.call<any>('status');
        assert.equal(status.live, undefined);
        assert.equal(status.lastMediaFailure.reason, deferred === 'missing-audio' ?
          'source-audio-unavailable' : 'source-sender-clock-not-ready');
        assert.ok(performance.now() - start < 4000);
      } else {
        await delay(deferred === 'audio' ? 2150 : 1250);
        const pending = await f.source.process.rpc.call<any>('status');
        assert.equal(pending.liveStarting, true); assert.equal(pending.live, undefined);
        f.allowAudio(); f.releaseReports(); await opening;
        const status = await f.source.process.rpc.call<any>('status');
        assert.equal(status.live.decoder, 'libopus');
        assert.ok(status.live.relay.audioPackets > 0 && status.live.relay.videoPackets > 0);
        assert.equal(status.lastMediaFailure, undefined);
        await f.source.closeLive();
      }
      assert.equal(f.gate.status().opens, 1);
    } finally { await f.close(); }
  });
}

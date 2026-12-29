import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {readFile} from 'node:fs/promises';
import {randomBytes} from 'node:crypto';
import {setTimeout as delay} from 'node:timers/promises';
import type {CameraData} from 'ring-client-api';
import type {PrepareStreamRequest, StartStreamRequest} from '@homebridge/hap-nodejs';
import {SafetyGate} from '../src/safety.ts';
import {SessionDirector} from '../src/sessions.ts';
import {GuardedRingSourceFactory, GuardedRingHandle} from '../src/guarded-ring.ts';
import {HomeKitLiveDelegate} from '../src/homekit-live.ts';
import {guardedLiveFactory} from '../src/real-live-factory.ts';
import {RunMetrics} from '../src/metrics.ts';
import {syntheticRtpSource} from './media-fixture.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';

async function udp(): Promise<Socket> {const socket = createSocket('udp4'); await new Promise<void>((resolve, reject) => {
  socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve);
}); return socket;}
async function close(socket: Socket): Promise<void> {await new Promise<void>(resolve => {try {socket.close(() => resolve());} catch {resolve();}});}
async function until(check: () => Promise<boolean>, maximumMs = 5000): Promise<void> {
  const end = performance.now() + maximumMs;
  while (!await check()) {assert.ok(performance.now() < end, 'bounded generated worker condition'); await delay(10);}
}

async function fixture() {
  assertPrivateLoopback();
  const metrics = new RunMetrics(), receivers = [await udp(), await udp()]; let packets = 0;
  for (const receiver of receivers) receiver.on('message', () => {packets++;});
  const gate = new SafetyGate({permit: {runId: 'generated-steady-failure', cameraId: '123', expiresAtMs: performance.now() + 18000,
    hardMaxSessionMs: 16000, maxOpens: 1, totalCaptureMs: 16000}});
  const provider = new GuardedRingSourceFactory({gate, metrics, kind: 'synthetic', account: {
    selectedData: {id: 123, kind: 'stickup_cam', settings: {}} as unknown as CameraData, isDoorbot: false,
    async requestSignallingTicket() {throw new Error('physical-signalling-prohibited');},
  }});
  const director = new SessionDirector({gate, provider, maxAttempts: 1});
  const recording = director.request({id: 'independent-recording-owner', cameraId: '123', purpose: 'recording',
    expiresAtMs: performance.now() + 15000, policyAllowed: true});
  const live = new HomeKitLiveDelegate({director, cameraId: '123', factory: guardedLiveFactory(metrics),
    grant: {mode: 'offline', cameraId: '123', expiresAtMs: performance.now() + 16000, maximumSessionMs: 12000,
      localAddresses: ['127.0.0.1'], controllerAddresses: ['127.0.0.1']},
    capabilities: {supportedCryptoSuites: [0], video: {codec: {profiles: [0], levels: [0]}, resolutions: [[320, 180, 15]]},
      audio: {codecs: [{type: 'OPUS', samplerate: [16, 24]}]}},
  });
  let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined, stopping = false, draining = false, feedFailed = false;
  const tasks = new Set<Promise<void>>(), queue: {kind: string; data: Buffer}[] = [];
  try {
    const source = await recording.ready; assert.ok(source instanceof GuardedRingHandle);
    const feed = (kind: string, bytes: Buffer) => {
      if (stopping) return;
      const data = Buffer.from(bytes); if (kind === 'audio') data[1] = (data[1] & 128) | 97;
      if (queue.length >= 256) {feedFailed = true; return;} queue.push({kind, data}); if (draining) return; draining = true;
      const task = (async () => {while (queue.length && !source.process.rpc.closed) await source.process.rpc.call('feed', queue.shift());})(); tasks.add(task);
      void task.catch(() => {if (!stopping) feedFailed = true;}).finally(() => {draining = false; tasks.delete(task);});
    };
    producer = await syntheticRtpSource({pushVideo: data => feed('video', data), pushAudio: data => feed('audio', data),
      pushVideoRtcp: data => feed('videoRtcp', data), pushAudioRtcp: data => feed('audioRtcp', data)});
    const sessionID = 'generated-live-owner';
    const prepared: PrepareStreamRequest = {sessionID, sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
      video: {port: receivers[0].address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)},
      audio: {port: receivers[1].address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)}};
    const selected: StartStreamRequest = {sessionID, type: 'start' as StartStreamRequest['type'],
      video: {codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99, ssrc: 1,
        max_bit_rate: 500, rtcp_interval: 0.5, mtu: 1200},
      audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20, pt: 110,
        ssrc: 2, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}};
    await live.prepare(prepared); await live.start(selected);
    await until(async () => packets >= 20);
    return {source, metrics, gate, provider, director, live, recording, sessionID,
      async close() {stopping = true; await producer?.close(); await Promise.allSettled(tasks); await live.close(); await recording.release(); await director.shutdown();
        await Promise.all(receivers.map(close)); assert.equal(source.proveClosed(), true); assert.equal(provider.proveIdle(), true); assert.equal(feedFailed, false);}};
  } catch (failure) {
    stopping = true; await producer?.close(); await Promise.allSettled(tasks); await live.close(); await recording.release(); await director.shutdown(); await Promise.all(receivers.map(close)); throw failure;
  }
}

test('actual generated encoder exit promptly retires only the live viewer through worker IPC', {timeout: 20000}, async () => {
  const f = await fixture();
  try {
    assert.equal(f.director.status().consumers, 2);
    // The synthetic-only identity hook exposes this fixture's worker PID, never
    // names/arguments. It has exactly one owned child: this test's live encoder.
    const identity = await f.source.process.rpc.call<{pid: number}>('fixtureFault', {kind: 'identity'});
    const children = (await readFile(`/proc/${identity.pid}/task/${identity.pid}/children`, 'utf8')).trim().split(/\s+/).map(Number);
    assert.equal(children.length, 1); assert.ok(children[0] > 1);
    process.kill(children[0], 'SIGKILL');
    await until(async () => f.live.status().sessions === 0 && f.director.status().consumers === 1, 2000);
    const status: any = await f.source.process.rpc.call('status');
    assert.equal(status.live, undefined); assert.equal(status.lastMediaFailure.reason, 'live-worker-ended');
    assert.equal(f.metrics.rows.filter(row => row.stage === 'source.live_failure').length, 1);
    assert.equal(f.metrics.rows.some(row => row.stage === 'source.live_cancelled'), false);
    assert.equal(f.recording.signal.aborted, false); assert.equal(f.provider.proveIdle(), false);
    assert.equal(f.gate.status().opens, 1); assert.equal(f.gate.status().sourceOwned, true);
  } finally {await f.close();}
});

test('ordinary generated live closure leaves its independent owner and emits no media failure', {timeout: 20000}, async () => {
  const f = await fixture();
  try {
    await f.live.stop(f.sessionID);
    assert.equal(f.director.status().consumers, 1); assert.equal(f.recording.signal.aborted, false);
    const status: any = await f.source.process.rpc.call('status');
    assert.equal(status.live, undefined); assert.equal(status.lastMediaFailure, undefined); assert.equal(status.lastMediaCancellation, undefined);
    assert.equal(f.metrics.rows.some(row => row.stage === 'source.live_failure'), false); assert.equal(f.gate.status().opens, 1);
  } finally {await f.close();}
});

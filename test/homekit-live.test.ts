import test from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import type { CameraStreamingOptions, PrepareStreamRequest, StartStreamRequest, ReconfigureStreamRequest } from '@homebridge/hap-nodejs';
import { HomeKitLiveDelegate } from '../src/homekit-live.ts';
import type { HomeKitLiveFactory, HomeKitLiveSendRequest, HomeKitLiveSender, HomeKitNetworkGrant } from '../src/homekit-live.ts';
import { SafetyGate } from '../src/safety.ts';
import { SessionDirector } from '../src/sessions.ts';
import { ManualClock, flush } from './fixtures.ts';

const caps: CameraStreamingOptions = {
  supportedCryptoSuites: [0], video: { codec: { profiles: [0], levels: [0] }, resolutions: [[1280, 720, 30], [1280, 720, 15]] },
  audio: { codecs: [{ type: 'OPUS' as any, samplerate: [16, 24] }] },
};
const prepare = (id = 'test'): PrepareStreamRequest => ({ sessionID: id, addressVersion: 'ipv4', sourceAddress: '192.168.10.2', targetAddress: '192.168.10.3',
  video: { port: 41000, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14) },
  audio: { port: 41002, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14) } });
const start = (id = 'test'): StartStreamRequest => ({ sessionID: id, type: 'start' as any,
  video: { codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 1280, height: 720, fps: 30, pt: 99, ssrc: 1, max_bit_rate: 2000, rtcp_interval: 0.5, mtu: 1200 },
  audio: { codec: 'OPUS' as any, channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20, pt: 110, ssrc: 2, max_bit_rate: 24, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false } });
const reconfigure = (): ReconfigureStreamRequest => ({ sessionID: 'test', type: 'reconfigure' as any,
  video: { width: 1280, height: 720, fps: 15, max_bit_rate: 512, rtcp_interval: 0.5 } });
function fixture() {
  const clock = new ManualClock();
  let opens = 0, sourceCloses = 0, sends = 0, senderCloses = 0, reservations = 0, changes = 0, allowed = true;
  let sent: HomeKitLiveSendRequest | undefined;
  const grant: HomeKitNetworkGrant = { mode: 'approved-lan', cameraId: 'camera', expiresAtMs: 20000, maximumSessionMs: 500,
    localAddresses: ['192.168.10.2'], controllerAddresses: ['192.168.10.3'] };
  const gate = new SafetyGate({ clock, permit: { runId: 'offline-controller', cameraId: 'camera', expiresAtMs: 20000, hardMaxSessionMs: 1000, maxOpens: 4, totalCaptureMs: 4000 } });
  const director = new SessionDirector({ clock, gate, provider: { kind: 'synthetic', async acquire() {
    opens++; let closed = false; return { async close() { if (!closed) sourceCloses++; closed = true; }, proveClosed: () => closed };
  }, proveIdle: () => true } });
  const factory: HomeKitLiveFactory = { async reserve() {
    reservations++; let closed = false; return { video: 42000, audio: 42002, async close() { if (!closed) reservations--; closed = true; } };
  }, async start(request) {
    sends++; sent = request; let closed = false;
    return { async reconfigure() { changes++; }, async close() { if (!closed) senderCloses++; closed = true; }, proveClosed: () => closed };
  } };
  const live = new HomeKitLiveDelegate({ clock, director, cameraId: 'camera', grant, capabilities: caps, factory, mediaAllowed: () => allowed, cleanupTimeoutMs: 50 });
  return { clock, live, director, factory, grant, setAllowed: (value: boolean) => { allowed = value; },
    get sent() { return sent; }, get counts() { return { opens, sourceCloses, sends, senderCloses, reservations, changes }; } };
}

test('generic delegate accepts only exact granted destinations and prepare never opens media', async () => {
  const f = fixture();
  for (const address of ['192.168.10.4', 'example.com', '8.8.8.8', '127.0.0.1']) {
    await assert.rejects(f.live.prepare({ ...prepare(), targetAddress: address }), /destination-denied/);
  }
  const response = await f.live.prepare(prepare());
  assert.ok('port' in response.video);
  assert.equal(response.video.port, 42000); assert.equal(f.counts.opens, 0);
  await f.clock.advance(10000);
  assert.equal(f.counts.reservations, 0); assert.equal(f.live.status().sessions, 0);
  await f.director.shutdown();
});

test('selected transport reaches factory; reconfigure preserves ownership and cannot renew deadline', async () => {
  const f = fixture(); const selected = start();
  const response = await f.live.prepare(prepare()); await f.live.start(selected);
  assert.ok('ssrc' in response.video);
  assert.equal(f.counts.opens, 1); assert.equal(f.counts.sends, 1);
  assert.deepEqual(f.sent!.local, { video: 42000, audio: 42002 });
  assert.equal(f.sent!.ssrc.video, response.video.ssrc); assert.equal(f.sent!.deadlineMs, 500);
  assert.deepEqual(f.sent!.selected, selected);
  await f.clock.advance(200); await f.live.reconfigure(reconfigure());
  assert.equal(f.counts.changes, 1); assert.equal(f.counts.opens, 1); assert.equal(f.counts.sends, 1);
  await f.clock.advance(300);
  assert.equal(f.counts.senderCloses, 1); assert.equal(f.counts.sourceCloses, 1); assert.equal(f.live.status().sessions, 0);
  await f.director.shutdown();
});

test('unsupported reconfiguration stops transport and releases source without replacing it', async () => {
  const f = fixture();
  f.factory.start = async () => ({ async reconfigure() { throw new Error('unsupported'); }, async close() {}, proveClosed: () => true });
  await f.live.prepare(prepare()); await f.live.start(start());
  await assert.rejects(f.live.reconfigure(reconfigure()), /unsupported/);
  assert.equal(f.counts.opens, 1); assert.equal(f.counts.sourceCloses, 1); assert.equal(f.live.status().sessions, 0);
  await f.director.shutdown();
});

test('policy revocation retires active live output and no new prepare is admitted', async () => {
  const f = fixture(); await f.live.prepare(prepare()); await f.live.start(start());
  f.setAllowed(false); await f.live.policyChanged();
  assert.equal(f.counts.senderCloses, 1); assert.equal(f.counts.sourceCloses, 1);
  await assert.rejects(f.live.prepare(prepare('next')), /denied/); await f.director.shutdown();
});

test('late start is bounded and quarantined, and its eventual sender is retired', async () => {
  const f = fixture(); let deliver!: (value: HomeKitLiveSender) => void; let closed = false;
  f.factory.start = () => new Promise(resolve => { deliver = resolve; });
  await f.live.prepare(prepare());
  const starting = f.live.start(start()); const failed = assert.rejects(starting);
  await flush(); await f.clock.advance(550); await failed;
  assert.equal(f.live.status().quarantined, true);
  deliver({ async reconfigure() {}, async close() { closed = true; }, proveClosed: () => closed });
  await flush(); assert.equal(closed, true); assert.equal(f.counts.sourceCloses, 1);
  await assert.rejects(f.live.prepare(prepare('next')), /denied/); await f.director.shutdown();
});

test('snapshot request returns unavailable without reserve or acquire', async () => {
  const f = fixture(); let error: unknown;
  f.live.handleSnapshotRequest({ width: 320, height: 180 }, value => { error = value; });
  assert.ok(error); assert.equal(f.counts.opens, 0); assert.equal(f.counts.reservations, 0); await f.director.shutdown();
});

test('unsupported 30-ms Opus selection is rejected before source acquisition', async () => {
  const f = fixture(); await f.live.prepare(prepare());
  const selected = start(); selected.audio.packet_time = 30;
  await assert.rejects(f.live.start(selected), /selection-unsupported/);
  assert.equal(f.counts.opens, 0); assert.equal(f.counts.sends, 0);
  await f.live.close(); assert.equal(f.counts.reservations, 0); await f.director.shutdown();
});

test('invalid or unbounded per-track RTCP intervals are rejected before source acquisition', async () => {
  for (const kind of ['video', 'audio'] as const) for (const interval of [NaN, Infinity, 0, -1, 0.001, 10.01]) {
    const f = fixture(); await f.live.prepare(prepare());
    const selected = start(); selected[kind].rtcp_interval = interval;
    await assert.rejects(f.live.start(selected), /selection-unsupported/);
    assert.equal(f.counts.opens, 0); assert.equal(f.counts.sends, 0);
    await f.live.close(); assert.equal(f.counts.reservations, 0); await f.director.shutdown();
  }
});

test('encoder and H.264 limits reject before source acquisition, including advertised combinations', async () => {
  caps.video.resolutions.push([1920, 1080, 30]);
  caps.video.codec.levels.push(2);
  try {
    for (const change of [
      (s: StartStreamRequest) => { s.video.mtu = 1379; },
      (s: StartStreamRequest) => { s.audio.max_bit_rate = 129; },
      (s: StartStreamRequest) => { s.video.max_bit_rate = 14001; },
      (s: StartStreamRequest) => { s.video.width = 1920; s.video.height = 1080; },
    ]) {
      const f = fixture(), selection = start();
      try {
        await f.live.prepare(prepare()); change(selection);
        await assert.rejects(f.live.start(selection), /selection-unsupported/);
        assert.equal(f.counts.opens, 0); assert.equal(f.counts.sends, 0);
      } finally { await f.live.close(); await f.director.shutdown(); }
    }
    const f = fixture(), selection = start();
    try {
      Object.assign(selection.video, {width: 1920, height: 1080, level: 2, max_bit_rate: 20000, mtu: 1378});
      selection.audio.max_bit_rate = 128;
      await f.live.prepare(prepare()); await f.live.start(selection);
      assert.equal(f.counts.opens, 1); assert.deepEqual(f.sent?.selected, selection);
    } finally { await f.live.close(); await f.director.shutdown(); }
  } finally { caps.video.resolutions.pop(); caps.video.codec.levels.pop(); }
});

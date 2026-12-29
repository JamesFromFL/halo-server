import test from 'node:test';
import assert from 'node:assert/strict';
import {Duplex} from 'node:stream';
import {randomUUID} from 'node:crypto';
import type {ReconfigureStreamRequest} from '@homebridge/hap-nodejs';
import type {CaptureProcess, CaptureExit} from '../src/capture-process.ts';
import type {HomeKitLiveSendRequest} from '../src/homekit-live.ts';
import {GuardedRingHandle} from '../src/guarded-ring.ts';
import {RunMetrics} from '../src/metrics.ts';
import {guardedLiveFactory} from '../src/real-live-factory.ts';
import {WorkerRpc} from '../src/worker-rpc.ts';

class Wire extends Duplex {
  peer!: Wire;
  _read() {}
  _write(bytes: Buffer, _encoding: BufferEncoding, done: (error?: Error | null) => void) {this.peer.push(Buffer.from(bytes)); done();}
}
function fixture() {
  const left = new Wire(), right = new Wire(); left.peer = right; right.peer = left;
  const parent = new WorkerRpc(left), worker = new WorkerRpc(right);
  let closed = false, finish!: (value: CaptureExit) => void;
  const done = new Promise<CaptureExit>(resolve => {finish = resolve;});
  const process: CaptureProcess = {rpc: parent, ready: Promise.resolve(), done, proveClosed: () => closed,
    async close() {closed = true; parent.close(); worker.close(); finish({reason: 'generated', workerPid: 0, code: 0, signal: null,
      exitObserved: true, groupIdle: true, deadlineNs: '0'});}};
  const source = new GuardedRingHandle(process), metrics = new RunMetrics(() => 1), factory = guardedLiveFactory(metrics);
  const sessionID = randomUUID(), secret = 'generated-private-key-content';
  const request = {source, prepared: {sessionID, sourceAddress: '192.168.198.111', targetAddress: '192.168.198.112', addressVersion: 'ipv4',
    video: {port: 59111, srtpCryptoSuite: 0, srtp_key: Buffer.from(secret), srtp_salt: Buffer.from(secret)},
    audio: {port: 59112, srtpCryptoSuite: 0, srtp_key: Buffer.from(secret), srtp_salt: Buffer.from(secret)}},
    selected: {sessionID, type: 'start',
      video: {codec: 0, profile: 2, level: 2, packetizationMode: 0, width: 1280, height: 720, fps: 30, pt: 99,
        ssrc: 2193867531, max_bit_rate: 1500, rtcp_interval: 0.5, mtu: 1200},
      audio: {codec: 'OPUS', channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20, pt: 110, ssrc: 2183867531,
        max_bit_rate: 32, rtcp_interval: 1, comfort_pt: 13, comfortNoiseEnabled: false}},
    local: {video: 59113, audio: 59114}, ssrc: {video: 2163867531, audio: 2153867531}, deadlineMs: performance.now() + 10000} as HomeKitLiveSendRequest;
  let owner: {viewerId: string; request: {selected: {sessionID: string}}} | undefined;
  let failStart = false, failUpdate = false, starts = 0, updates = 0;
  worker.handle('liveStart', body => {
    assert.equal(metrics.rows.at(-1)?.stage, 'live.selection.requested', 'record the projection before private media startup');
    owner = body as typeof owner;
    if (failStart) throw new Error(secret);
    starts++;
  });
  worker.handle('liveReconfigure', () => {
    assert.equal(metrics.rows.at(-1)?.stage, 'live.reconfigure.requested');
    updates++; if (failUpdate) throw new Error(secret);
  });
  worker.handle('liveClose', () => ({viewerId: owner?.viewerId, closed: true}));
  const update = (width = 640, bitrate = 600) => ({sessionID, type: 'reconfigure', video: {
    width, height: 360, fps: 15, max_bit_rate: bitrate, rtcp_interval: 0.25}} as ReconfigureStreamRequest);
  return {source, request, metrics, factory, sessionID, secret, update,
    failStart() {failStart = true;}, failUpdate() {failUpdate = true;}, counts: () => ({starts, updates}), async close() {await source.close();}};
}

test('actual private live RPC reports media selection and successful quality updates without transport secrets', async () => {
  const f = fixture(), signal = new AbortController().signal;
  try {
    const sender = await f.factory.start(f.request, signal);
    await sender.reconfigure(f.update(), signal);
    assert.deepEqual(f.metrics.rows.map(r => r.stage), ['live.selection.requested', 'live.selection.applied', 'live.reconfigure.requested', 'live.reconfigure.applied']);
    assert.deepEqual(f.metrics.rows[0].fields, {videoWidth: 1280, videoHeight: 720, videoFps: 30, videoProfile: 2, videoLevel: 2,
      videoBitrateKbps: 1500, videoMtu: 1200, videoRtcpIntervalMs: 500, audioCodec: 'opus', audioRateKhz: 24,
      audioChannels: 1, audioPacketMs: 20, audioBitrateMode: 0, audioBitrateKbps: 32, audioRtcpIntervalMs: 1000});
    const applied = f.metrics.rows.at(-1)!.fields;
    assert.equal(applied.videoWidth, 640); assert.equal(applied.videoHeight, 360); assert.equal(applied.videoFps, 15);
    assert.equal(applied.videoBitrateKbps, 600); assert.equal(applied.videoRtcpIntervalMs, 250);
    assert.equal(applied.audioRateKhz, 24); assert.equal(applied.videoMtu, 1200);
    const logged = JSON.stringify({rows: f.metrics.rows, report: f.metrics.report()});
    for (const secret of [f.secret, f.sessionID, '192.168.198.111', '192.168.198.112', '59111', '59112', '59113', '59114',
      '2193867531', '2183867531', '2163867531', '2153867531', 'srtp_key', 'srtp_salt']) assert.equal(logged.includes(secret), false);
    assert.deepEqual(f.counts(), {starts: 1, updates: 1});
    await sender.close(); assert.equal(await sender.proveClosed(), true);
  } finally {await f.close();}
});

test('failed private reconfigure records only the requested projection and does not claim the update applied', async () => {
  const f = fixture(), signal = new AbortController().signal;
  try {
    const sender = await f.factory.start(f.request, signal); f.failUpdate();
    await assert.rejects(sender.reconfigure(f.update(640, 777), signal), /worker-operation-failed/);
    assert.deepEqual(f.metrics.rows.map(r => r.stage), ['live.selection.requested', 'live.selection.applied', 'live.reconfigure.requested']);
    assert.equal(f.metrics.rows.at(-1)!.fields.videoBitrateKbps, 777);
    assert.equal(JSON.stringify(f.metrics.rows).includes(f.secret), false);
    await sender.close();
  } finally {await f.close();}
});

test('failed private live startup preserves the requested media metadata without claiming successful application', async () => {
  const f = fixture();
  try {
    f.failStart(); await assert.rejects(f.factory.start(f.request, new AbortController().signal), /worker-operation-failed/);
    assert.deepEqual(f.metrics.rows.map(r => r.stage), ['live.selection.requested']);
    assert.equal(f.metrics.rows[0].fields.videoWidth, 1280);
    assert.equal(JSON.stringify(f.metrics.rows).includes(f.secret), false);
    assert.deepEqual(f.counts(), {starts: 0, updates: 0});
  } finally {await f.close();}
});

test('new live metric fields accept only finite numbers and fixed codec names while existing bounds remain', () => {
  const metrics = new RunMetrics();
  for (const fields of [{videoWidth: 'private'}, {videoBitrateKbps: NaN}, {audioRateKhz: Infinity}, {audioCodec: 'private'},
    {audioCodec: {secret: 'private'}}, {sessionID: 'private'}, {targetAddress: 'private'}, {srtp_key: 'private'}])
    assert.throws(() => metrics.emit('live.selection.requested', fields as never), /invalid_metric_fields/);
  for (let n = 0; n < 8200; n++) metrics.emit('live.selection.requested', {videoWidth: 1280, audioCodec: 'opus'});
  assert.equal(metrics.rows.length, 8192); assert.equal(metrics.droppedRows, 8);
  assert.equal(metrics.counts.get('live.selection.requested'), 8200);
});

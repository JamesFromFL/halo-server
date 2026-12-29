import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { execFile } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { Characteristic } from '@homebridge/hap-nodejs';
import { PrototypeHomeKitCamera } from '../src/homekit.ts';
import { HdsTestPeer } from '../src/hds-test-peer.ts';
import { fixtureChunks, fixtureRecordingSource } from '../scripts/hds-fixtures.ts';

async function until(predicate: () => boolean): Promise<void> {
  const end = Date.now() + 1500;
  while (!predicate()) {
    if (Date.now() > end) throw new Error('Expected state did not arrive');
    await delay(5);
  }
}

for (const audioActive of [true, false]) {
  test(`encrypted stock HDS cold recording: audio ${audioActive ? 'on' : 'off'}, every fragment, real EOS ACK`, { timeout: 15000 }, async () => {
    let factoryCalls = 0;
    const camera = new PrototypeHomeKitCamera({ source: request => {
      factoryCalls++;
      assert.equal(request.audioActive, audioActive);
      assert.deepEqual(request.configuration.videoCodec.resolution, [1280, 720, 30]);
      assert.equal(request.configuration.audioCodec.samplerate, 5);
      return fixtureRecordingSource(request);
    } });
    camera.on('trace', () => { throw new Error('Synthetic diagnostic observer failure'); });
    let peer: HdsTestPeer | undefined;
    const temp = await mkdtemp(join(tmpdir(), 'halo-hds-'));
    try {
      await camera.configureRecording({ active: true, audioActive });
      camera.setMotion(true, 'synthetic-cold-event');
      assert.equal(factoryCalls, 0, 'no source exists before the controller requests recording');
      peer = await HdsTestPeer.connect(camera);
      assert.equal(peer.endpoint.address, '127.0.0.1');
      const response = await peer.openRecording(11);
      assert.equal(response.header.status, 0);
      const received = await peer.receiveRecording(11);
      const expected = fixtureChunks(audioActive);
      assert.equal(received.chunks.length, expected.length);
      assert.equal(received.endOfStreamCount, 1);
      for (let index = 0; index < expected.length; index++) {
        assert.deepEqual(received.chunks[index].data, expected[index].data);
        assert.equal(received.chunks[index].isLast, expected[index].isLast);
      }
      assert.ok(received.chunks.slice(1).every(chunk => chunk.chunkCount > 1), 'real HAP 256-KiB chunk splitting exercised');
      assert.equal(camera.trace.filter(event => event.type === 'ack').length, 0, 'local generation is not controller acknowledgement');
      peer.acknowledge(11);
      await until(() => camera.trace.some(event => event.type === 'ack' && event.streamId === 11));
      assert.equal(factoryCalls, 1);
      assert.equal(camera.activeSourceCount, 0);
      assert.equal(peer.counters.received, peer.counters.authenticated);
      assert.ok(peer.counters.authenticated >= 11);

      // Decode the bytes received across HDS, not a direct fixture path. The
      // MP4 random-access index is optional; only init+moof/mdat are transported.
      const path = join(temp, 'received.mp4');
      await writeFile(path, received.bytes);
      const { stdout } = await promisify(execFile)('ffprobe', ['-v', 'error', '-count_frames', '-show_entries', 'stream=codec_name,codec_type,nb_read_frames,duration', '-of', 'json', path]);
      const streams = JSON.parse(stdout).streams;
      assert.equal(streams.find((stream: any) => stream.codec_type === 'video').nb_read_frames, '120');
      assert.equal(streams.filter((stream: any) => stream.codec_type === 'audio').length, audioActive ? 1 : 0);
      if (audioActive) assert.equal(streams.find((stream: any) => stream.codec_type === 'audio').codec_name, 'aac');
      await promisify(execFile)('ffmpeg', ['-v', 'error', '-xerror', '-i', path, '-f', 'null', '-']);
    } finally {
      await peer?.close();
      await camera.close();
      await rm(temp, { recursive: true, force: true });
    }
  });
}

test('first complete fragment crosses HDS before later recording data exists', { timeout: 10000 }, async () => {
  let releaseTail!: () => void;
  const tail = new Promise<void>(resolve => { releaseTail = resolve; });
  const expected = fixtureChunks(true);
  const camera = new PrototypeHomeKitCamera({ source: async function* ({ signal }) {
    yield expected[0];
    yield expected[1];
    await Promise.race([tail, new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }))]);
    if (signal.aborted) return;
    yield* expected.slice(2);
  } });
  let peer: HdsTestPeer | undefined;
  try {
    await camera.configureRecording({ active: true, audioActive: true });
    peer = await HdsTestPeer.connect(camera);
    await peer.openRecording(12);
    await until(() => peer!.counters.authenticated >= 5); // hello/open/init/two chunks of first fragment
    assert.equal(camera.trace.filter(event => event.type === 'fragment').length, 1);
    let finished = false;
    const received = peer.receiveRecording(12).then(value => { finished = true; return value; });
    await delay(25);
    assert.equal(finished, false);
    releaseTail();
    assert.equal((await received).chunks.length, 5);
    peer.acknowledge(12);
    await until(() => camera.trace.some(event => event.type === 'ack'));
  } finally { releaseTail(); await peer?.close(); await camera.close(); }
});

for (const termination of ['cancel', 'disconnect'] as const) {
  test(`controller ${termination} aborts a waiting source and frees the recording`, { timeout: 10000 }, async () => {
    let cleaned = false;
    let aborted = false;
    const camera = new PrototypeHomeKitCamera({ source: async function* ({ signal }) {
      try {
        yield fixtureChunks(false)[0];
        await new Promise<void>(resolve => {
          if (signal.aborted) resolve();
          else signal.addEventListener('abort', () => { aborted = true; resolve(); }, { once: true });
        });
      } finally { cleaned = true; }
    } });
    let peer: HdsTestPeer | undefined;
    try {
      await camera.configureRecording({ active: true, audioActive: false });
      peer = await HdsTestPeer.connect(camera);
      await peer.openRecording(13);
      await peer.next(frame => frame.header.event === 'data');
      if (termination === 'cancel') peer.cancel(13);
      else await peer.close();
      await until(() => cleaned);
      assert.equal(aborted, true);
      assert.equal(camera.activeSourceCount, 0);
      assert.equal(camera.trace.filter(event => event.type === 'cleanup').length, 1);
      assert.equal(camera.trace.filter(event => event.type === 'ack').length, 0);
      assert.ok(camera.trace.some(event => event.type === 'close'));
    } finally { await peer?.close(); await camera.close(); }
  });
}

test('disabled recording is rejected over HDS without touching a source', { timeout: 10000 }, async () => {
  let requests = 0;
  const camera = new PrototypeHomeKitCamera({ source: async function* () { requests++; } });
  let peer: HdsTestPeer | undefined;
  try {
    await camera.configureRecording({ active: false, audioActive: true });
    peer = await HdsTestPeer.connect(camera);
    const response = await peer.openRecording(14);
    assert.equal(response.header.status, 6);
    assert.equal(response.message.status, 1);
    assert.equal(requests, 0);
  } finally { await peer?.close(); await camera.close(); }
});

test('real HDS server rejects an authenticated-frame tag modification', { timeout: 10000 }, async () => {
  const camera = new PrototypeHomeKitCamera({ source: fixtureRecordingSource });
  let peer: HdsTestPeer | undefined;
  try {
    peer = await HdsTestPeer.connect(camera);
    peer.sendCorruptFrame();
    await peer.waitClosed();
    assert.equal(camera.activeSourceCount, 0);
  } finally { await peer?.close(); await camera.close(); }
});

for (const revoke of ['recording', 'audio'] as const) {
  test(`${revoke} revocation immediately aborts active HDS and a fresh request uses current policy`, { timeout: 10000 }, async () => {
    let calls = 0;
    let aborted = false;
    const camera = new PrototypeHomeKitCamera({ source: async function* (request) {
      calls++;
      if (calls > 1) { yield* fixtureRecordingSource(request); return; }
      yield fixtureChunks(true)[0];
      await new Promise<void>(resolve => request.signal.addEventListener('abort', () => { aborted = true; resolve(); }, { once: true }));
    } });
    let peer: HdsTestPeer | undefined;
    try {
      await camera.configureRecording({ active: true, audioActive: true });
      peer = await HdsTestPeer.connect(camera);
      await peer.openRecording(21);
      await peer.next(frame => frame.header.event === 'data');
      const characteristic = revoke === 'recording' ? Characteristic.Active : Characteristic.RecordingAudioActive;
      await camera.controller.recordingManagement!.recordingManagementService.getCharacteristic(characteristic).handleSetRequest(false);
      const closed = await peer.next(frame => frame.header.event === 'close');
      assert.equal(closed.message.reason, 1);
      assert.equal(aborted, true);
      assert.equal(camera.activeSourceCount, 0);
      assert.equal(camera.trace.filter(event => event.type === 'ack').length, 0);
      if (revoke === 'recording') await camera.configureRecording({ active: true, audioActive: false });
      assert.equal((await peer.openRecording(22)).header.status, 0);
      const recovered = await peer.receiveRecording(22);
      assert.deepEqual(recovered.bytes, Buffer.concat(fixtureChunks(false).map(chunk => chunk.data)));
      peer.acknowledge(22);
      await until(() => camera.trace.some(event => event.type === 'ack' && event.streamId === 22));
    } finally { await peer?.close(); await camera.close(); }
  });
}

test('accessory shutdown closes active HDS and aborts its source before returning', { timeout: 10000 }, async () => {
  let cleaned = false;
  const camera = new PrototypeHomeKitCamera({ source: async function* ({ signal }) {
    try {
      yield fixtureChunks(true)[0];
      await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
    } finally { await delay(40); cleaned = true; }
  } });
  let peer: HdsTestPeer | undefined;
  try {
    await camera.configureRecording({ active: true, audioActive: true });
    peer = await HdsTestPeer.connect(camera);
    await peer.openRecording(23);
    await peer.next(frame => frame.header.event === 'data');
    const firstClose = camera.close();
    assert.equal(camera.close(), firstClose, 'concurrent callers await the same cleanup completion');
    await firstClose;
    await peer.waitClosed();
    assert.equal(cleaned, true);
    assert.equal(camera.activeSourceCount, 0);
    assert.equal(camera.recordingEnabled, false);
  } finally { await peer?.close(); await camera.close(); }
});

test('late ACK cannot turn a missed recording deadline into a success or hold the source', {timeout: 5000}, async t => {
  let deadline = 0;
  const camera = new PrototypeHomeKitCamera({source: request => {
    assert.ok(request.deadlineMs && request.deadlineMs > performance.now());
    deadline = request.deadlineMs;
    return fixtureRecordingSource(request);
  }});
  let peer: HdsTestPeer | undefined;
  try {
    await camera.configureRecording({active: true, audioActive: false});
    peer = await HdsTestPeer.connect(camera);
    await peer.openRecording(111);
    await peer.receiveRecording(111);
    await until(() => camera.activeSourceCount === 0);
    assert.equal(camera.trace.some(row => row.type === 'ack'), false);
    // Only the ACK is late. Do not change the machine clock or keep a source open.
    const now = t.mock.method(performance, 'now', () => deadline + 1);
    try {
      peer.acknowledge(111);
      await until(() => camera.trace.some(row => row.type === 'ack-timeout'));
      assert.equal(camera.trace.some(row => row.type === 'ack'), false);
    } finally { now.mock.restore(); }
  } finally { await peer?.close(); await camera.close(); }
});

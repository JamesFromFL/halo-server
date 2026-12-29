import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, chmod, writeFile, readFile, lstat, symlink, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { Characteristic, HAPStorage } from '@homebridge/hap-nodejs';
import type { CameraStreamingDelegate } from '@homebridge/hap-nodejs';
import * as tlv from '@homebridge/hap-nodejs/dist/lib/util/tlv.js';
import { HomeKitCamera, prototypeRecordingConfiguration, publishHomeKitCamera } from '../src/homekit.ts';
import type { HomeKitCameraOptions } from '../src/homekit.ts';
import { HdsTestPeer } from '../src/hds-test-peer.ts';
import { fixtureChunks } from '../scripts/hds-fixtures.ts';

function options(extra: Partial<HomeKitCameraOptions> = {}): HomeKitCameraOptions {
  const unsupported: CameraStreamingDelegate = {
    prepareStream(_request, callback) { callback(new Error('unused')); },
    handleStreamRequest(_request, callback) { callback(new Error('unused')); },
    handleSnapshotRequest(_request, callback) { callback(new Error('unused')); },
  };
  return { mode: 'physical', identity: { id: 'synthetic-private-camera', name: 'Fixture Camera' },
    source: async function* () { throw new Error('unexpected source acquisition'); },
    streamingDelegate: unsupported, mediaAllowed: () => true,
    capabilities: {
      streaming: { supportedCryptoSuites: [0], video: { codec: { profiles: [0], levels: [0] }, resolutions: [[1280, 720, 30]] } },
      recording: { prebufferLength: 4000, mediaContainerConfiguration: { type: 0, fragmentLength: 1000 },
        video: { type: 0, parameters: { profiles: [0], levels: [0] }, resolutions: [[1280, 720, 30]] },
        audio: { codecs: { type: 0, audioChannels: 1, samplerate: 5, bitrateMode: 0 } } },
    }, ...extra };
}
function selection(bitrate = 1234, reverse = false): string {
  const root = tlv.decode(Buffer.from(prototypeRecordingConfiguration(), 'base64'));
  const video = tlv.decode(root[2]); const params = tlv.decode(video[2]);
  params[3] = Buffer.alloc(4); params[3].writeInt32LE(bitrate);
  const encode = (value: Record<number, Buffer>) => {
    let keys = Object.keys(value).map(Number); if (reverse) keys = keys.reverse();
    return Buffer.concat(keys.map(key => tlv.encode(key, value[key])));
  };
  video[2] = encode(params); root[2] = encode(video);
  return encode(root).toString('base64');
}
async function configure(camera: HomeKitCamera, config = selection()) {
  const service = camera.controller.recordingManagement!.recordingManagementService;
  await service.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration).handleSetRequest(config);
  await service.getCharacteristic(Characteristic.RecordingAudioActive).handleSetRequest(true);
  await service.getCharacteristic(Characteristic.Active).handleSetRequest(true);
}

test('physical adapter requires explicit dependencies and uses only controller-negotiated recording selection', async () => {
  assert.throws(() => new HomeKitCamera({ mode: 'physical', source: async function* () {} }), /requires explicit/);
  let policyCalls = 0;
  const camera = new HomeKitCamera(options({ onPolicyChanged() { policyCalls++; } }));
  const selected = () => camera.recordingSelection;
  const other = new HomeKitCamera(options());
  try {
    assert.equal(camera.accessory.UUID, other.accessory.UUID);
    assert.equal(camera.mediaEnabled, true, 'stock numeric HomeKitCameraActive default is accepted');
    assert.equal(selected(), undefined);
    await assert.rejects(camera.configureRecording({ active: true, audioActive: true }), /selected by HomeKit/);
    await configure(camera);
    assert.equal(selected()?.configuration.videoCodec.parameters.bitRate, 1234);
    assert.equal(selected()?.audioActive, true);
    const returned = selected()!;
    returned.configuration.videoCodec.parameters.bitRate = 999;
    assert.equal(selected()?.configuration.videoCodec.parameters.bitRate, 1234);
    await camera.controller.recordingManagement!.recordingManagementService.getCharacteristic(Characteristic.RecordingAudioActive).handleSetRequest(false);
    assert.equal(selected()?.audioActive, false);
    await camera.controller.recordingManagement!.operatingModeService.getCharacteristic(Characteristic.HomeKitCameraActive).handleSetRequest(false);
    assert.equal(camera.mediaEnabled, false); assert.equal(camera.recordingSelection, undefined);
    assert.ok(policyCalls >= 4);
  } finally { await camera.close(); await other.close(); }
});

test('unsupported controller selection fails closed and policy callback failure latches closed', async () => {
  const camera = new HomeKitCamera(options());
  const failed = new HomeKitCamera(options({ onPolicyChanged() { throw new Error('fixture policy failed'); } }));
  try {
    await configure(camera);
    await assert.rejects(configure(camera, selection(25000)));
    assert.equal(camera.recordingSelection?.configuration.videoCodec.parameters.bitRate, 1234);
    assert.equal(camera.recordingEnabled, true, 'rejected transaction preserves the preceding accepted selection');
    await configure(failed);
    assert.equal(failed.mediaEnabled, false); assert.equal(failed.recordingSelection, undefined);
  } finally { await camera.close(); await failed.close(); }
});

for (const policy of ['camera-active'] as const) {
  test(`actual HDS ${policy} change cancels waiting recording; identical semantic selection does not`, { timeout: 10000 }, async () => {
    let aborted = false;
    const camera = new HomeKitCamera(options({ source: async function* ({ signal }) {
      yield fixtureChunks(true)[0];
      await new Promise<void>(resolve => signal.addEventListener('abort', () => { aborted = true; resolve(); }, { once: true }));
    } }));
    let peer: HdsTestPeer | undefined;
    try {
      await configure(camera);
      peer = await HdsTestPeer.connect(camera); await peer.openRecording(31);
      await peer.next(frame => frame.header.event === 'data');
      await camera.controller.recordingManagement!.recordingManagementService
        .getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration).handleSetRequest(selection(1234, true));
      await delay(10); assert.equal(aborted, false); assert.equal(camera.activeSourceCount, 1);
      await camera.controller.recordingManagement!.operatingModeService.getCharacteristic(Characteristic.HomeKitCameraActive).handleSetRequest(false);
      const closed = await peer.next(frame => frame.header.event === 'close');
      assert.equal(closed.message.reason, 1);
      assert.equal(aborted, true); assert.equal(camera.activeSourceCount, 0);
      assert.equal(camera.trace.filter(event => event.type === 'ack').length, 0);
    } finally { await peer?.close(); await camera.close(); }
  });
}

test('physical shutdown tears down transports without deleting pairing or factory-resetting controller preferences', async () => {
  const camera = new HomeKitCamera(options());
  await configure(camera);
  const before = camera.controller.serialize();
  let unpublished = 0;
  camera.accessory.unpublish = async () => { unpublished++; };
  camera.accessory.destroy = () => { throw new Error('must not delete pairing data'); };
  camera.accessory.removeController = () => { throw new Error('must not reset controller'); };
  camera.controller.handleFactoryReset = () => { throw new Error('must not reset settings'); };
  await camera.close();
  assert.equal(unpublished, 1); assert.deepEqual(camera.controller.serialize(), before);
});

test('publication validates isolated private state and grant before stubbed publication; shutdown preserves state', async () => {
  const root = await mkdtemp(join(tmpdir(), 'halo-publication-'));
  const camera = new HomeKitCamera(options());
  let publications = 0, unpublications = 0, bound: unknown;
  camera.accessory.publish = async info => {
    publications++; bound = info.bind;
    camera.accessory.emit('listening', 51000, '192.168.10.2');
    camera.accessory.emit('advertised');
  };
  camera.accessory.unpublish = async () => { unpublications++; };
  const base = { grant: { mode: 'approved-lan' as const, cameraId: camera.cameraId, expiresAtMs: 10000, maximumSessionMs: 1000,
      localAddresses: ['192.168.10.2'], controllerAddresses: ['192.168.10.3'] },
    stateDirectory: join(root, 'private'), bindAddress: '192.168.10.2', port: 51000,
    username: '02:00:00:00:00:01', pincode: '123-45-678', now: () => 0 };
  let publication: { close(): Promise<void> } | undefined;
  try {
    await assert.rejects(publishHomeKitCamera(camera, { ...base, bindAddress: '0.0.0.0' }), /invalid/);
    await mkdir(join(root, 'public'), { mode: 0o755 }); await chmod(join(root, 'public'), 0o755);
    await assert.rejects(publishHomeKitCamera(camera, { ...base, stateDirectory: join(root, 'public') }), /private/);
    await symlink(join(root, 'public'), join(root, 'link'));
    await assert.rejects(publishHomeKitCamera(camera, { ...base, stateDirectory: join(root, 'link', 'state') }), /Unsafe/);
    await mkdir(join(root, 'foreign'), { mode: 0o700 }); await writeFile(join(root, 'foreign', 'pairings'), 'unrelated-data');
    await assert.rejects(publishHomeKitCamera(camera, { ...base, stateDirectory: join(root, 'foreign') }));
    assert.equal(publications, 0);
    publication = await publishHomeKitCamera(camera, base);
    assert.equal(publications, 1); assert.equal(bound, '192.168.10.2');
    assert.equal((await lstat(base.stateDirectory)).mode & 0o777, 0o700);
    const marker = join(base.stateDirectory, '.halo-one-camera-prototype.json');
    assert.equal((await lstat(marker)).mode & 0o777, 0o600);
    assert.equal(JSON.parse(await readFile(marker, 'utf8')).cameraId, camera.cameraId);
    // Real stock storage path, synthetic data only; publication remains stubbed.
    HAPStorage.storage().setItemSync('synthetic-pairing-witness', { retained: true });
    const witness = join(base.stateDirectory, 'synthetic-pairing-witness');
    const before = await readFile(witness);
    await publication.close();
    assert.deepEqual(await readFile(witness), before); assert.ok(unpublications >= 1);
    const next = new HomeKitCamera(options());
    try { await assert.rejects(publishHomeKitCamera(next, { ...base, stateDirectory: join(root, 'different') }), /another state/); }
    finally { await next.close(); }
  } finally { await publication?.close(); await camera.close(); await rm(root, { recursive: true, force: true }); }
});


test('valid recording configuration change preserves current HDS selection and applies to next clip', { timeout: 10000 }, async () => {
  let finish!: () => void;
  const tail = new Promise<void>(resolve => { finish = resolve; });
  const selections: number[] = [];
  const reasons: string[] = [];
  const camera = new HomeKitCamera(options({ onPolicyChanged(reason) { if (reason) reasons.push(reason); },
    source: async function* (request) {
      selections.push(request.configuration.videoCodec.parameters.bitRate);
      yield fixtureChunks(true)[0];
      await tail;
      assert.equal(request.signal.aborted, false);
      yield* fixtureChunks(true).slice(1);
    } }));
  let peer: HdsTestPeer | undefined;
  try {
    await configure(camera); peer = await HdsTestPeer.connect(camera); await peer.openRecording(41);
    const firstReceived = peer.receiveRecording(41); void firstReceived.catch(() => {});
    const waitingUntil = Date.now() + 1000;
    while (!camera.trace.some(event => event.type === 'init')) {
      if (Date.now() >= waitingUntil) throw new Error('initialization did not arrive');
      await delay(2);
    }
    await configure(camera, selection(1500));
    assert.equal(camera.activeSourceCount, 1); assert.deepEqual(selections, [1234]);
    assert.equal(camera.recordingSelection?.configuration.videoCodec.parameters.bitRate, 1500);
    assert.ok(reasons.includes('recording-configuration'));
    const selected = camera.controller.recordingManagement!.recordingManagementService
      .getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration);
    await assert.rejects(selected.handleSetRequest(selection(25000)));
    await assert.rejects(selected.handleSetRequest(selection(25000)));
    assert.equal(camera.activeSourceCount, 1, 'rejected retries cannot retire the already accepted clip');
    assert.equal(camera.recordingSelection?.configuration.videoCodec.parameters.bitRate, 1500);
    finish(); const first = await firstReceived;
    assert.equal(first.endOfStreamCount, 1); peer.acknowledge(41); await delay(10);
    assert.equal((await peer.openRecording(42)).header.status, 0);
    const second = await peer.receiveRecording(42); assert.equal(second.endOfStreamCount, 1);
    assert.deepEqual(selections, [1234, 1500]); peer.acknowledge(42); await delay(10);
  } finally { finish(); await peer?.close(); await camera.close(); }
});

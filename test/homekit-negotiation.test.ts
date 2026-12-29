import test from 'node:test';
import assert from 'node:assert/strict';
import { Accessory, Characteristic, HAPStatus } from '@homebridge/hap-nodejs';
import type { CameraStreamingDelegate } from '@homebridge/hap-nodejs';
import { RecordingManagement } from '@homebridge/hap-nodejs/dist/lib/camera/RecordingManagement.js';
import * as tlv from '@homebridge/hap-nodejs/dist/lib/util/tlv.js';
import {selection} from './controller-selection.ts';
import { HomeKitCamera } from '../src/homekit.ts';
import { qualificationRecordingCapabilities } from '../src/recording-capabilities.ts';

function fixture() {
  let sourceOpens = 0;
  const unused: CameraStreamingDelegate = {
    prepareStream(_request, callback) { callback(new Error('unused')); },
    handleStreamRequest(_request, callback) { callback(new Error('unused')); },
    handleSnapshotRequest(_request, callback) { callback(new Error('unused')); },
  };
  const camera = new HomeKitCamera({ mode: 'physical', identity: { id: 'offline-recording-negotiation', name: 'Generated camera' },
    streamingDelegate: unused, mediaAllowed: () => true,
    capabilities: {
      streaming: { supportedCryptoSuites: [0], video: { codec: { profiles: [0, 1, 2], levels: [0, 1, 2] }, resolutions: [[1920, 1080, 30]] } },
      recording: qualificationRecordingCapabilities(),
    },
    source: async function* () { sourceOpens++; throw new Error('settings must never acquire media'); },
  });
  const management = camera.controller.recordingManagement!;
  const selected = management.recordingManagementService.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration);
  const active = management.recordingManagementService.getCharacteristic(Characteristic.Active);
  const audio = management.recordingManagementService.getCharacteristic(Characteristic.RecordingAudioActive);
  return { camera, management, selected, active, audio, sourceOpens: () => sourceOpens };
}

const list = (value: Buffer | Buffer[]) => Array.isArray(value) ? value : [value];

test('runnable recording capabilities advertise required 1080p/720p at 15 and 30 fps in actual HAP TLVs', async () => {
  const f = fixture();
  try {
    const service = f.management.recordingManagementService;
    const cameraConfig = tlv.decode(Buffer.from(String(await service.getCharacteristic(Characteristic.SupportedCameraRecordingConfiguration).handleGetRequest()), 'base64'));
    assert.equal(cameraConfig[1].readUInt32LE(), 4000);
    assert.equal(cameraConfig[2].readUInt32LE(), 1, 'motion trigger is linked and advertised');
    const container = tlv.decode(cameraConfig[3]);
    assert.equal(container[1][0], 0);
    assert.equal(tlv.decode(container[2])[1].readUInt32LE(), 4000);
    const video = tlv.decode(Buffer.from(String(await service.getCharacteristic(Characteristic.SupportedVideoRecordingConfiguration).handleGetRequest()), 'base64'));
    const codec = tlv.decodeWithLists(video[1]);
    assert.equal((codec[1] as Buffer)[0], 0);
    const attributes = list(codec[3]).map(data => {
      const attr = tlv.decode(data);
      return [attr[1].readUInt16LE(), attr[2].readUInt16LE(), attr[3][0]];
    });
    assert.deepEqual(attributes, [[1920, 1080, 30], [1920, 1080, 15], [1280, 720, 30], [1280, 720, 15], [640, 360, 30]]);
    const audio = tlv.decode(Buffer.from(String(await service.getCharacteristic(Characteristic.SupportedAudioRecordingConfiguration).handleGetRequest()), 'base64'));
    const audioCodec = tlv.decode(audio[1]), parameters = tlv.decodeWithLists(audioCodec[2]);
    assert.equal(audioCodec[1][0], 0, 'AAC-LC recording conversion remains advertised');
    assert.equal((parameters[1] as Buffer)[0], 1);
    assert.equal((parameters[2] as Buffer)[0], 0);
    assert.deepEqual(list(parameters[3]).map(rate => rate[0]), [1, 2, 3, 5]);
    const independent = qualificationRecordingCapabilities();
    independent.video.resolutions[0][2] = 99;
    assert.equal(qualificationRecordingCapabilities().video.resolutions[0][2], 30, 'callers cannot mutate the next advertisement');
    assert.equal(f.sourceOpens(), 0);
  } finally { await f.camera.close(); }
});

test('raw Active/audio and accepted configuration remain independently observable through selection, privacy and restore', async () => {
  const f = fixture(), restored = fixture();
  try {
    assert.deepEqual(f.camera.recordingStatus, { recordingActive: false, recordingAudioActive: false,
      selectedConfigurationPresent: false, selectedConfigurationAccepted: false, recordingEnabled: false,
      configurationOrigin: 'none',
      policyFailed: false, configurationWriteAttempts: 0, acceptedConfigurationWrites: 0, rejectedConfigurationWrites: 0 });
    await f.audio.handleSetRequest(true); await f.active.handleSetRequest(1);
    assert.equal(f.camera.recordingStatus.recordingActive, true);
    assert.equal(f.camera.recordingStatus.recordingAudioActive, true, 'audio is observable before any recording configuration exists');
    assert.equal(f.camera.recordingStatus.selectedConfigurationPresent, false);
    assert.equal(f.camera.recordingStatus.recordingEnabled, false);
    await f.selected.handleSetRequest(selection());
    assert.equal(f.camera.recordingStatus.selectedConfigurationPresent, true);
    assert.equal(f.camera.recordingStatus.selectedConfigurationAccepted, true);
    assert.equal(f.camera.recordingStatus.configurationOrigin, 'controller');
    assert.equal(f.camera.recordingStatus.recordingEnabled, true);
    assert.equal(f.camera.recordingSelection?.configuration.mediaContainerConfiguration.fragmentLength, 4000);
    assert.deepEqual(f.camera.recordingSelection?.configuration.videoCodec.resolution, [1920, 1080, 15]);
    assert.equal(f.camera.recordingSelection?.audioActive, true);
    assert.equal(f.camera.recordingSelection?.configuration.audioCodec.samplerate, 2);
    const saved = f.camera.controller.serialize();
    assert.ok(saved);
    restored.camera.controller.deserialize(saved);
    assert.equal(restored.camera.recordingStatus.recordingActive, true);
    assert.equal(restored.camera.recordingStatus.recordingAudioActive, true);
    assert.equal(restored.camera.recordingStatus.selectedConfigurationAccepted, true);
    assert.equal(restored.camera.recordingStatus.configurationOrigin, 'restored');
    assert.equal(restored.camera.recordingStatus.configurationWriteAttempts, 0, 'restored selection is distinct from a new controller write');
    const privacy = f.management.operatingModeService.getCharacteristic(Characteristic.HomeKitCameraActive);
    await privacy.handleSetRequest(false);
    assert.equal(f.camera.recordingStatus.recordingEnabled, false);
    assert.equal(f.camera.recordingStatus.recordingActive, true);
    assert.equal(f.camera.recordingStatus.recordingAudioActive, true);
    assert.equal(f.camera.recordingStatus.selectedConfigurationAccepted, true);
    await privacy.handleSetRequest(true);
    assert.equal(f.camera.recordingStatus.recordingEnabled, true);
    await f.audio.handleSetRequest(false);
    assert.equal(f.camera.recordingStatus.recordingAudioActive, false);
    assert.equal(f.camera.recordingStatus.recordingActive, true);
    assert.ok(f.camera.trace.some(row => row.type === 'recording-active' && row.active));
    assert.ok(f.camera.trace.some(row => row.type === 'recording-audio' && row.active));
    assert.ok(f.camera.trace.some(row => row.type === 'recording-configuration' && row.configurationAccepted));
    assert.equal(f.sourceOpens() + restored.sourceOpens(), 0);
  } finally { await f.camera.close(); await restored.camera.close(); }
});

test('repeated unsupported or malformed selections reject before SDK commit and preserve a prior valid transaction', async () => {
  const f = fixture();
  const rejectsInvalid = (value: string) => assert.rejects(f.selected.handleSetRequest(value), error => error === HAPStatus.INVALID_VALUE_IN_REQUEST);
  try {
    const bad = selection({ fps: 17 });
    await rejectsInvalid(bad); await rejectsInvalid(bad);
    assert.equal(f.management.serialize()?.selectedConfiguration, undefined, 'unsupported first write must not poison the SDK cache');
    assert.equal(f.camera.selectedRecordingConfiguration, undefined);
    assert.equal(f.camera.recordingStatus.configurationWriteAttempts, 2);
    assert.equal(f.camera.recordingStatus.rejectedConfigurationWrites, 2);
    assert.equal(f.camera.recordingStatus.lastConfigurationError, 'unsupported');
    const good = selection();
    await f.selected.handleSetRequest(good);
    await f.active.handleSetRequest(true); await f.audio.handleSetRequest(true);
    const before = f.management.serialize();
    for (const invalid of [bad, bad, 'not-a-valid-recording-tlv', 'not-a-valid-recording-tlv', 'A'.repeat(4097)]) await rejectsInvalid(invalid);
    assert.deepEqual(f.management.serialize(), before, 'failed writes retain the SDK selection and controller preferences');
    assert.equal(await f.selected.handleGetRequest(), good);
    assert.deepEqual(f.camera.recordingSelection?.configuration.videoCodec.resolution, [1920, 1080, 15]);
    assert.equal(f.camera.recordingStatus.recordingEnabled, true);
    assert.equal(f.camera.recordingStatus.selectedConfigurationAccepted, true);
    assert.equal(f.camera.recordingStatus.rejectedConfigurationWrites, 7);
    assert.equal(f.camera.recordingStatus.lastConfigurationError, 'malformed');
    await f.selected.handleSetRequest(good);
    assert.equal(f.camera.recordingStatus.acceptedConfigurationWrites, 2);
    assert.equal(f.camera.recordingStatus.lastConfigurationError, undefined);
    assert.equal(f.sourceOpens(), 0);
  } finally { await f.camera.close(); }
});

test('incompatible pinned SDK validation seam fails before accessory publication or media admission', () => {
  const prototype = RecordingManagement.prototype as unknown as { parseSelectedConfiguration: unknown };
  const parser = prototype.parseSelectedConfiguration;
  const publish = Accessory.prototype.publish;
  let publications = 0;
  Accessory.prototype.publish = async () => { publications++; throw new Error('unexpected publication'); };
  try {
    prototype.parseSelectedConfiguration = undefined;
    assert.throws(() => fixture(), /recording-write-boundary-unavailable/);
    assert.equal(publications, 0);
  } finally { prototype.parseSelectedConfiguration = parser; Accessory.prototype.publish = publish; }
});

test('physical negotiation rejects formats the recording encoder cannot use', async () => {
  const f = fixture();
  const rejectsInvalid = (value: string) => assert.rejects(f.selected.handleSetRequest(value), error => error === HAPStatus.INVALID_VALUE_IN_REQUEST);
  try {
    await rejectsInvalid(selection({ level: 0 })); // 1080p exceeds the level 3.1 picture-size bound.
    assert.equal(f.management.serialize()?.selectedConfiguration, undefined);
    assert.equal(f.camera.recordingStatus.selectedConfigurationAccepted, false);
    const prior = selection();
    await f.selected.handleSetRequest(prior);
    const previous = f.management.serialize();
    for (const parameters of [{ videoBitrate: 31 }, { keyframeInterval: 99 }, { audioBitrate: 7 }])
      await rejectsInvalid(selection(parameters));
    assert.deepEqual(f.management.serialize(), previous);
    assert.equal(await f.selected.handleGetRequest(), prior);
    assert.equal(f.sourceOpens(), 0);
  } finally { await f.camera.close(); }
});

test('recording budget includes encoder burst and AAC even before Record Audio is enabled', async () => {
  const f = fixture();
  try {
    const write = (videoBitrate: number, keyframeInterval = 4000) =>
      f.selected.handleSetRequest(selection({videoBitrate, keyframeInterval}));
    // 15 fps, 4 s GOP, 24 kHz mono. 6068 ms of video, 98 AAC frames,
    // 64 KiB container and 1 KiB RPC leave 10,872 whole kbit/s.
    await write(10872);
    const prior = f.management.serialize();
    for (const rate of [10873, 20000])
      await assert.rejects(write(rate), error => error === HAPStatus.INVALID_VALUE_IN_REQUEST);
    assert.deepEqual(f.management.serialize(), prior);
    await write(20000, 1000);
    assert.equal(f.camera.selectedRecordingConfiguration?.videoCodec.parameters.bitRate, 20000);
    assert.equal(f.sourceOpens(), 0);
  } finally { await f.camera.close(); }
});

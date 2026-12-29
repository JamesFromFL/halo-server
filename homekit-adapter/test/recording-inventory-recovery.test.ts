import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import {
  AccessoryEventTypes, AudioBitrate, AudioRecordingCodecType, AudioRecordingSamplerate, Characteristic,
  H264Level, H264Profile, MediaContainerType, Service, VideoCodecType, type CameraRecordingConfiguration,
} from "@homebridge/hap-nodejs";
import { AccessoryManager, type AccessoryConfigurationPage } from "../src/accessories.js";
import type { CameraAccessory, AccessoryIdentity } from "../src/camera.js";
import { AdapterSession, type NativeCamera } from "../src/session.js";
import { selectedRecordingConfiguration } from "../src/recording.js";
import type { PairingStore } from "../src/storage.js";
import { validateDirection, type AccessoryRecording, type CameraPolicy, type Envelope, type JsonObject,
  type MediaScope, type RecordingConfiguration } from "../src/protocol.js";

const account = {profile_id: "00000000-0000-4000-8000-000000000002", account_generation: 1};
const tick = (): Promise<void> => new Promise(resolve => setImmediate(resolve));
const selected = (): CameraRecordingConfiguration => ({prebufferLength: 4000, eventTriggerTypes: [1],
  mediaContainerConfiguration: {type: MediaContainerType.FRAGMENTED_MP4, fragmentLength: 4000},
  videoCodec: {type: VideoCodecType.H264, parameters: {profile: H264Profile.BASELINE, level: H264Level.LEVEL4_0,
    bitRate: 2000, iFrameInterval: 4000}, resolution: [1920, 1080, 15]},
  audioCodec: {type: AudioRecordingCodecType.AAC_LC, audioChannels: 1, bitrateMode: AudioBitrate.VARIABLE,
    samplerate: AudioRecordingSamplerate.KHZ_16, bitrate: 32}});
const writeAudio = (camera: CameraAccessory, enabled: boolean): Promise<void> => new Promise((resolve, reject) =>
  camera.controller.recordingManagement!.recordingManagementService.getCharacteristic(Characteristic.RecordingAudioActive)
    .setValue(enabled, (error: unknown) => error ? reject(error) : resolve()));

/** Real HAP graph, Session and Manager; only the private Python peer and publication are fixtures. */
class RecordingPeer {
  readonly boot = randomUUID();
  readonly failures: string[] = [];
  readonly sent: Envelope[] = [];
  readonly held: Envelope[] = [];
  readonly heldPolicies: Envelope[] = [];
  readonly cameras: NativeCamera[];
  readonly recordings = new Map<string, AccessoryRecording>();
  readonly policies = new Map<string, CameraPolicy>();
  readonly session: AdapterSession;
  readonly manager: AccessoryManager;
  readonly identities: AccessoryIdentity[];
  revision = 1;
  generation = 1;
  holdInventory = false;
  holdPolicy = false;
  publications = 0;
  withdrawals = 0;
  unpublishBarrier: Promise<void> | null = null;
  closing = false;
  configurationOnRecordingWrite = false;
  pythonCanonicalRecording = false;
  resetOnRecordingWrite = false;
  restoreRecordingOnPublish = false;
  configurationChain: Promise<void> = Promise.resolve();

  queueConfiguration(): void {
    this.configurationChain = this.configurationChain.then(async () => {
      if (this.closing) return;
      this.generation++;
      await this.manager.configure(this.config());
    }).catch(error => { this.failures.push(`configuration:${String(error)}`); });
  }

  constructor(count = 7) {
    this.cameras = Array.from({length: count}, (_, index) => ({
      scope: {...account, camera_id: `camera-${index}`, device_generation: index + 1, privacy_generation: 1},
      name: `Camera ${index}`, family: "fixture", model: "Fixture", kind: "camera",
      capabilities: {video: true, audio: false, snapshot: true, talkback: true, light: false, siren: false,
        doorbell: false, battery: false, evidence: ["halo:video", "halo:snapshot", "halo:talkback"]},
      battery_percent: null, connection_state: true, observed_format: null,
    }));
    this.identities = this.cameras.map((camera, index) => {
      const recording: AccessoryRecording = {enabled: true, active: false, audio_active: false, configuration: null, revision: 0};
      this.recordings.set(camera.scope.camera_id, recording);
      return {camera_id: camera.scope.camera_id, accessory_id: randomUUID(),
        username: `02:11:22:33:44:${String(index).padStart(2, "0")}`, doorbell: false,
        audio: {microphone: true, speaker: true, microphone_muted: false, speaker_muted: false,
          microphone_volume: 100, speaker_volume: 100, revision: 1}, recording};
    });
    this.session = new AdapterSession(this.boot, {
      send: async message => {
        validateDirection(message, "hap"); this.sent.push(message);
        if (message.kind === "inventory_request" && this.holdInventory) this.held.push(message);
        else if (message.kind === "policy_update" && this.holdPolicy) this.heldPolicies.push(message);
        else queueMicrotask(() => { void this.answer(message).catch(error => this.failures.push(String(error))); });
      },
      onInventory: () => this.reconcile(),
      onInvalidate: () => { this.manager?.invalidate(); this.reconcile(); },
      onFailure: error => this.failures.push(`session:${error.code}`),
    });
    this.manager = new AccessoryManager({session: this.session,
      store: {preflight: () => {}, close: () => {}} as unknown as PairingStore,
      publisher: {mediaReady: true, publish: async camera => {
        this.publications++;
        if (this.restoreRecordingOnPublish) restoreRecordingController(camera);
        camera.accessory.emit(AccessoryEventTypes.LISTENING, 12345, "fixture");
        camera.accessory.emit(AccessoryEventTypes.ADVERTISED);
      }, unpublish: async () => { this.withdrawals++; await this.unpublishBarrier; }},
      syncEvents: async () => ({scope: account, epoch: "recording-fixture", sequence: 0, accepted: true, code: "ok"}),
      onFailure: error => this.failures.push(`manager:${error.code}`),
    });
  }
  private reconcile(): void {
    if (this.closing || !this.manager) return;
    void this.manager.reconcile().catch(error => this.failures.push(`reconcile:${String(error)}`));
  }
  private reply(request: Envelope, kind: Envelope["kind"], payload: JsonObject): Promise<boolean> {
    return this.session.receive({...request, kind, payload});
  }
  async answer(request: Envelope): Promise<void> {
    if (request.kind === "inventory_request") {
      await this.reply(request, "inventory_page", {scope: account, revision: this.revision,
        cursor: null, next_cursor: null, total: this.cameras.length, complete: true, devices: structuredClone(this.cameras)});
      return;
    }
    const scope = request.payload.scope as MediaScope;
    const camera = this.cameras.find(row => row.scope.camera_id === scope.camera_id)!;
    if (request.kind === "policy_update") {
      const matches = JSON.stringify(scope) === JSON.stringify(camera.scope);
      if (matches) {
        const policy = request.payload.policy as CameraPolicy;
        if (JSON.stringify(this.policies.get(scope.camera_id)) !== JSON.stringify(policy)) {
          camera.scope.privacy_generation++; this.revision++;
        }
        this.policies.set(scope.camera_id, structuredClone(policy));
      }
      await this.reply(request, "policy_ack", {scope, accepted: matches, code: matches ? "ok" : "stale-scope"});
    } else if (request.kind === "recording_settings_update") {
      const old = this.recordings.get(scope.camera_id)!;
      const matches = JSON.stringify(scope) === JSON.stringify(camera.scope) && old.revision === request.payload.expected_revision;
      if (matches) {
        const next: AccessoryRecording = {...old, active: request.payload.active as boolean,
          audio_active: request.payload.audio_active as boolean,
          configuration: structuredClone(request.payload.configuration) as RecordingConfiguration | null};
        if (this.pythonCanonicalRecording && next.configuration) next.configuration = pythonRecordingConfiguration(next.configuration);
        if (JSON.stringify(next) !== JSON.stringify(old)) next.revision++;
        this.recordings.set(scope.camera_id, next);
        camera.scope.privacy_generation++; this.revision++;
        this.policies.delete(scope.camera_id);
        if (this.configurationOnRecordingWrite) this.queueConfiguration();
        if (this.resetOnRecordingWrite) await this.reset();
      }
      await this.reply(request, "recording_settings_result", {scope, accepted: matches,
        code: matches ? "ok" : "conflict", revision: this.recordings.get(scope.camera_id)!.revision});
    } else throw new Error(`Unexpected fixture request: ${request.kind}`);
  }
  config(): AccessoryConfigurationPage {
    return {scope: account, revision: 1, generation: this.generation, page_index: 0, total_pages: 1,
      entries: this.identities.map(row => ({...row, recording: structuredClone(this.recordings.get(row.camera_id)!)})), media_ready: true};
  }
  async reset(): Promise<void> {
    this.revision++;
    await this.session.receive({v: 1, kind: "inventory_reset", boot_id: this.boot, request_id: randomUUID(),
      payload: {scope: account, revision: this.revision}});
  }
  async releaseInventory(): Promise<void> {
    this.holdInventory = false;
    for (const request of this.held.splice(0)) await this.answer(request);
    await this.session.refresh();
  }
  async releasePolicies(): Promise<void> {
    this.holdPolicy = false;
    for (const request of this.heldPolicies.splice(0)) await this.answer(request);
  }
  async ready(): Promise<void> {
    await this.reset(); await this.session.refresh();
    await this.manager.configure(this.config());
    await this.manager.reconcile();
    assert.equal(this.manager.publicationStatus!.advertised, this.cameras.length);
  }
  async settle(): Promise<void> {
    this.generation++;
    await this.manager.configure(this.config());
    await this.manager.reconcile();
    await tick();
  }
  async close(): Promise<void> {
    this.closing = true;
    await this.releasePolicies();
    await this.releaseInventory();
    await this.manager.close(); this.session.close();
  }
}

test("seven published cameras independently persist actual HomeKit recording-audio writes", async () => {
  const peer = new RecordingPeer();
  try {
    await peer.ready();
    const cameras = peer.manager.accessories();
    for (const camera of cameras) {
      assert.ok(camera.accessory.getService(Service.Microphone));
      camera.recordingDelegate!.updateRecordingConfiguration(selected());
      camera.recordingDelegate!.updateRecordingActive(true);
      await writeAudio(camera, true);
      await peer.settle();
      assert.equal(peer.recordings.get(camera.identity.camera_id)!.audio_active, true);
      assert.equal(camera.policy.recording_audio, true);
    }
    assert.deepEqual(peer.manager.accessories(), cameras);
    assert.equal(peer.manager.publicationStatus!.advertised, 7);
    assert.equal(peer.publications, 7); assert.equal(peer.withdrawals, 0);
    assert.deepEqual(peer.failures, []);
    assert.ok([...peer.recordings.values()].every(row => row.active && row.audio_active && row.configuration !== null));
    await writeAudio(cameras[0]!, false); await peer.settle();
    assert.equal(cameras[0]!.policy.recording_audio, false);
    assert.ok(cameras.slice(1).every(camera => camera.policy.recording_audio));
  } finally { await peer.close(); }
});

test("an ordinary inventory refresh during HomeKit camera disable preserves all seven accessory graphs", async () => {
  const peer = new RecordingPeer();
  try {
    await peer.ready();
    const cameras = peer.manager.accessories(), first = cameras[0]!;
    first.recordingDelegate!.updateRecordingConfiguration(selected());
    first.recordingDelegate!.updateRecordingActive(true); await writeAudio(first, true); await peer.settle();
    peer.holdInventory = true; await peer.reset();
    assert.equal(peer.session.inventoryComplete, false);
    first.controller.recordingManagement!.operatingModeService.updateCharacteristic(Characteristic.HomeKitCameraActive, false);
    await tick(); await tick();
    assert.deepEqual(peer.failures, []);
    assert.equal(peer.manager.isFailed, false);
    assert.equal(first.policy.recording, false);
    await peer.releaseInventory(); await peer.settle();
    assert.equal(peer.manager.publicationStatus!.advertised, 7);
    assert.deepEqual(peer.manager.accessories(), cameras);
    const second = cameras[1]!;
    second.recordingDelegate!.updateRecordingConfiguration(selected());
    second.recordingDelegate!.updateRecordingActive(true); await writeAudio(second, true); await peer.settle();
    assert.equal(second.policy.recording_audio, true);
    assert.equal(peer.publications, 7); assert.equal(peer.withdrawals, 0); assert.deepEqual(peer.failures, []);
  } finally { await peer.close(); }
});

test("a HomeKit recording-audio write waits for ordinary inventory refresh and acknowledges only its durable camera row", async () => {
  const peer = new RecordingPeer();
  let writing: Promise<void> | undefined;
  try {
    await peer.ready();
    const cameras = peer.manager.accessories(), first = cameras[0]!;
    first.recordingDelegate!.updateRecordingConfiguration(selected());
    first.recordingDelegate!.updateRecordingActive(true);
    await first.recordingDelegate!.changing; await peer.settle();
    const unchanged = structuredClone([...peer.recordings.values()].slice(1));
    peer.holdInventory = true; await peer.reset();
    assert.equal(peer.session.inventoryComplete, false);
    const before = peer.sent.filter(request => request.kind === "recording_settings_update").length;
    let completed = false, failure: unknown;
    writing = writeAudio(first, true).then(() => { completed = true; }, error => { failure = error; });
    await tick(); await tick();
    assert.equal(completed, false); assert.equal(failure, undefined);
    assert.equal(peer.sent.filter(request => request.kind === "recording_settings_update").length, before);
    assert.equal(peer.manager.isFailed, false);
    await peer.releaseInventory(); await writing; await peer.settle();
    assert.equal(failure, undefined); assert.equal(completed, true);
    assert.equal(peer.recordings.get(first.identity.camera_id)!.audio_active, true);
    assert.equal(first.policy.recording_audio, true);
    assert.deepEqual([...peer.recordings.values()].slice(1), unchanged);
    assert.equal(peer.manager.publicationStatus!.advertised, 7);
    assert.equal(peer.withdrawals, 0); assert.deepEqual(peer.failures, []);
  } finally { await peer.close(); await writing; }
});

test("camera removal while a preceding camera policy awaits reconciliation retires only the missing source", async () => {
  const peer = new RecordingPeer();
  let reconciling: Promise<void> | undefined;
  try {
    await peer.ready();
    const cameras = peer.manager.accessories(), first = cameras[0]!, removed = cameras.at(-1)!;
    peer.holdPolicy = true;
    first.controller.recordingManagement!.operatingModeService.updateCharacteristic(Characteristic.HomeKitCameraActive, false);
    await tick();
    assert.equal(peer.heldPolicies.length, 1);
    reconciling = peer.manager.reconcile();
    await tick();
    peer.cameras.pop();
    await peer.reset(); await peer.session.refresh();
    await peer.releasePolicies(); await reconciling; await peer.manager.reconcile();
    assert.equal(peer.manager.isFailed, false); assert.deepEqual(peer.failures, []);
    assert.equal(peer.manager.publicationStatus!.advertised, 6);
    assert.equal(removed.isRetired, true);
    assert.deepEqual(peer.manager.accessories(), cameras.slice(0, -1));
    assert.equal(peer.publications, 7); assert.equal(peer.withdrawals, 1);
    const second = cameras[1]!;
    second.recordingDelegate!.updateRecordingConfiguration(selected());
    second.recordingDelegate!.updateRecordingActive(true); await writeAudio(second, true); await peer.settle();
    assert.equal(second.policy.recording_audio, true);
  } finally { await peer.close(); await reconciling; }
});

test("camera removal during initial graph enrollment does not withdraw the other cameras", async () => {
  const peer = new RecordingPeer();
  let opening: Promise<void> | undefined;
  try {
    peer.holdPolicy = true;
    opening = peer.ready();
    void opening.catch(() => {});
    for (let attempts = 0; attempts < 30 && peer.heldPolicies.length === 0; attempts++) await tick();
    assert.equal(peer.heldPolicies.length, 1);
    peer.cameras.pop();
    await peer.reset(); await peer.session.refresh(); await peer.releasePolicies();
    await opening; await peer.manager.reconcile();
    assert.equal(peer.manager.isFailed, false); assert.deepEqual(peer.failures, []);
    assert.equal(peer.manager.count, 6); assert.equal(peer.manager.publicationStatus!.advertised, 6);
    assert.equal(peer.publications, 6); assert.equal(peer.withdrawals, 0);
  } finally { await peer.close(); await opening?.catch(() => {}); }
});

test("a source removed while its replacement awaits unpublication is never recreated from stale inventory", async () => {
  const peer = new RecordingPeer();
  let release!: () => void;
  try {
    await peer.ready();
    const cameras = peer.manager.accessories(), original = cameras[0]!;
    peer.unpublishBarrier = new Promise(resolve => { release = resolve; });
    peer.cameras[0]!.scope.device_generation++;
    await peer.reset(); await peer.session.refresh();
    for (let attempts = 0; attempts < 30 && peer.withdrawals === 0; attempts++) await tick();
    assert.equal(peer.withdrawals, 1); assert.equal(original.isRetired, true);
    peer.cameras.shift();
    await peer.reset(); await peer.session.refresh();
    release(); peer.unpublishBarrier = null;
    await peer.manager.reconcile();
    assert.equal(peer.manager.isFailed, false); assert.deepEqual(peer.failures, []);
    assert.deepEqual(peer.manager.accessories(), cameras.slice(1));
    assert.equal(peer.manager.publicationStatus!.advertised, 6);
    assert.equal(peer.publications, 7); assert.equal(peer.withdrawals, 1);
  } finally { release?.(); peer.unpublishBarrier = null; await peer.close(); }
});


const recordingTlv = (): string => {
  const u16 = (n: number): Buffer => { const b = Buffer.alloc(2); b.writeUInt16LE(n); return b; };
  const u32 = (n: number): Buffer => { const b = Buffer.alloc(4); b.writeUInt32LE(n); return b; };
  const tlv = (...entries: Array<[number, number | Buffer]>): Buffer => Buffer.concat(entries.flatMap(([tag, value]) => {
    const bytes = typeof value === "number" ? Buffer.from([value]) : value;
    return [Buffer.from([tag, bytes.length]), bytes];
  }));
  const recording = tlv([1, u32(4000)], [2, u32(1)], [3, tlv([1, MediaContainerType.FRAGMENTED_MP4], [2, tlv([1, u32(4000)])])]);
  const video = tlv([1, VideoCodecType.H264],
    [2, tlv([1, H264Profile.BASELINE], [2, H264Level.LEVEL4_0], [3, u32(2000)], [4, u32(4000)])],
    [3, tlv([1, u16(1920)], [2, u16(1080)], [3, 15])]);
  const audio = tlv([1, AudioRecordingCodecType.AAC_LC],
    [2, tlv([1, 1], [2, AudioBitrate.VARIABLE], [3, AudioRecordingSamplerate.KHZ_16], [4, u32(32)])]);
  return tlv([1, recording], [2, video], [3, audio]).toString("base64");
};
const writeCharacteristic = (characteristic: Characteristic, value: string | boolean): Promise<void> =>
  new Promise((resolve, reject) => characteristic.setValue(value, (error: unknown) => error ? reject(error) : resolve()));

async function settleConfigurationReplay(peer: RecordingPeer): Promise<void> {
  for (let i = 0; i < 12; i++) {
    const chain = peer.configurationChain;
    await chain;
    await Promise.allSettled(peer.manager.accessories().map(camera => camera.recordingDelegate!.changing));
    await tick();
    if (chain === peer.configurationChain) break;
  }
  await peer.manager.reconcile();
}

test("parallel public HomeKit recording selections, active and audio writes survive interleaved configuration pages for seven cameras", async () => {
  const peer = new RecordingPeer();
  try {
    await peer.ready();
    const cameras = peer.manager.accessories();
    peer.configurationOnRecordingWrite = true;
    peer.resetOnRecordingWrite = true;
    const writes = cameras.flatMap(camera => {
      const service = camera.controller.recordingManagement!.recordingManagementService;
      return [
        writeCharacteristic(service.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration), recordingTlv()),
        writeCharacteristic(service.getCharacteristic(Characteristic.Active), true),
        writeAudio(camera, true),
      ];
    });
    const results = await Promise.allSettled(writes);
    await settleConfigurationReplay(peer);
    assert.deepEqual(peer.failures, []);
    assert.ok(results.every(result => result.status === "fulfilled"), JSON.stringify(results));
    assert.equal(peer.manager.isFailed, false);
    assert.deepEqual(peer.manager.accessories(), cameras);
    assert.equal(peer.manager.publicationStatus!.advertised, 7);
    assert.equal(peer.withdrawals, 0);
    assert.ok([...peer.recordings.values()].every(row => row.active && row.audio_active && row.configuration !== null));
    assert.ok(cameras.every(camera => camera.policy.recording_audio));
  } finally { await peer.close(); }
});

test("real HAP controller deserialize replays seven recording selections while authoritative configurations refresh", async () => {
  const peer = new RecordingPeer();
  try {
    await peer.ready();
    const cameras = peer.manager.accessories();
    peer.configurationOnRecordingWrite = true;
    peer.resetOnRecordingWrite = true;
    for (const camera of cameras) restoreRecordingController(camera);
    await settleConfigurationReplay(peer);
    assert.deepEqual(peer.failures, []);
    assert.equal(peer.manager.isFailed, false);
    assert.deepEqual(peer.manager.accessories(), cameras);
    assert.equal(peer.manager.publicationStatus!.advertised, 7);
    assert.equal(peer.withdrawals, 0);
    assert.ok([...peer.recordings.values()].every(row => row.active && row.audio_active && row.configuration !== null));
    assert.ok(cameras.every(camera => camera.policy.recording_audio));
  } finally { await peer.close(); }
});


function restoreRecordingController(camera: CameraAccessory): void {
  const saved = camera.controller.serialize();
  assert.ok(saved); assert.ok(saved.recordingManagement);
  Object.assign(saved.recordingManagement, {selectedConfiguration: recordingTlv(), recordingActive: true,
    recordingAudioActive: true, eventSnapshotsActive: true, homeKitCameraActive: true, periodicSnapshotsActive: true});
  camera.controller.deserialize(saved);
}

test("recording restore during HAP publication survives simultaneous inventory and accessory configuration refreshes", async () => {
  const peer = new RecordingPeer();
  try {
    peer.configurationOnRecordingWrite = true;
    peer.resetOnRecordingWrite = true;
    peer.restoreRecordingOnPublish = true;
    await peer.ready();
    await settleConfigurationReplay(peer);
    assert.deepEqual(peer.failures, []);
    assert.equal(peer.manager.isFailed, false);
    assert.equal(peer.manager.publicationStatus!.advertised, 7);
    assert.equal(peer.publications, 7); assert.equal(peer.withdrawals, 0);
    assert.ok([...peer.recordings.values()].every(row => row.active && row.audio_active && row.configuration !== null));
    assert.ok(peer.manager.accessories().every(camera => camera.policy.recording_audio));
  } finally { await peer.close(); }
});


/** Python configuration_wire emits the video/audio mappings in sorted field order. */
function pythonRecordingConfiguration(config: RecordingConfiguration): RecordingConfiguration {
  return {...config,
    video: Object.fromEntries(Object.entries(config.video).sort(([a], [b]) => a.localeCompare(b))) as RecordingConfiguration["video"],
    audio: config.audio === null ? null : Object.fromEntries(Object.entries(config.audio).sort(([a], [b]) => a.localeCompare(b))) as RecordingConfiguration["audio"]};
}

test("startup restores existing recording selections returned in Python wire field order without a redundant CAS", async () => {
  const peer = new RecordingPeer();
  try {
    peer.pythonCanonicalRecording = true;
    for (const row of peer.recordings.values()) Object.assign(row, {active: true, audio_active: false,
      configuration: pythonRecordingConfiguration(selectedRecordingConfiguration(selected())), revision: 2});
    await peer.ready();
    const cameras = peer.manager.accessories();
    for (const camera of cameras) {
      const saved = camera.controller.serialize(); assert.ok(saved?.recordingManagement);
      Object.assign(saved.recordingManagement, {selectedConfiguration: recordingTlv(), recordingActive: true,
        recordingAudioActive: false, eventSnapshotsActive: true, homeKitCameraActive: true, periodicSnapshotsActive: true});
      camera.controller.deserialize(saved);
    }
    await Promise.all(cameras.map(camera => camera.recordingDelegate!.changing));
    await peer.manager.reconcile();
    assert.deepEqual(peer.failures, []);
    assert.ok(cameras.every(camera => camera.recordingDelegate!.failureReason === null && camera.recordingDelegate!.available));
    assert.ok(cameras.every(camera => camera.policy.recording && !camera.policy.recording_audio));
    assert.ok([...peer.recordings.values()].every(row => row.revision === 2));
    assert.equal(peer.sent.filter(request => request.kind === "recording_settings_update").length, 0);
    assert.equal(peer.manager.publicationStatus!.advertised, 7);
  } finally { await peer.close(); }
});

test("Python-ordered parent configuration after an acknowledged audio write preserves all seven cameras", async () => {
  const peer = new RecordingPeer();
  try {
    await peer.ready();
    const cameras = peer.manager.accessories();
    for (const camera of cameras) {
      camera.recordingDelegate!.updateRecordingConfiguration(selected());
      camera.recordingDelegate!.updateRecordingActive(true);
    }
    await Promise.all(cameras.map(camera => camera.recordingDelegate!.changing));
    await peer.settle();
    assert.ok(cameras.every(camera => camera.policy.recording && !camera.policy.recording_audio));
    const before = structuredClone([...peer.recordings.values()].slice(1));
    peer.pythonCanonicalRecording = true;
    const first = cameras[0]!;
    await writeAudio(first, true);
    assert.equal(first.recordingDelegate!.current.revision, peer.recordings.get(first.identity.camera_id)!.revision);
    // The actual parent rereads persisted configuration and replies with sorted
    // nested fields. This must agree with the successful write at this revision.
    await peer.settle();
    assert.deepEqual(peer.failures, []);
    assert.equal(peer.manager.isFailed, false);
    assert.equal(first.policy.recording_audio, true);
    assert.ok(cameras.slice(1).every(camera => camera.policy.recording && !camera.policy.recording_audio));
    assert.deepEqual([...peer.recordings.values()].slice(1), before);
    assert.deepEqual(peer.manager.accessories(), cameras);
    assert.equal(peer.manager.publicationStatus!.advertised, 7);
    assert.equal(peer.publications, 7); assert.equal(peer.withdrawals, 0);
  } finally { await peer.close(); }
});

test("a genuine nested recording bitrate change at the same revision remains a conflict", async () => {
  const peer = new RecordingPeer(1);
  try {
    await peer.ready();
    const camera = peer.manager.accessories()[0]!;
    camera.recordingDelegate!.updateRecordingConfiguration(selected());
    camera.recordingDelegate!.updateRecordingActive(true);
    await writeAudio(camera, true); await peer.settle();
    const before = camera.recordingDelegate!.current;
    assert.ok(before.configuration?.audio);
    for (const part of ["video", "audio"] as const) {
      const changed = structuredClone(before);
      if (part === "video") changed.configuration!.video.max_bit_rate += 1;
      else changed.configuration!.audio!.bit_rate += 1000;
      await assert.rejects(camera.updateRecording(changed), {code: "recording-settings-conflict"});
      assert.deepEqual(camera.recordingDelegate!.current, before);
    }
  } finally { await peer.close(); }
});

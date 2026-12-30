import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Server } from "node:net";
import { test } from "node:test";
import {
  Accessory, AccessoryEventTypes, AccessoryInfo, Characteristic, DoorbellController, HAPStatus, Service, StreamRequestTypes,
  decode as tlvDecode, decodeWithLists, EventedHTTPServer, type PublishInfo,
} from "@homebridge/hap-nodejs";
import { IdentifierCache } from "@homebridge/hap-nodejs/dist/lib/model/IdentifierCache.js";
import { AccessoryManager, hapPublisher, type AccessoryConfigurationPage, type AccessoryPublisher } from "../src/accessories.js";
import { CameraAccessory, unavailableStreamingDelegate, type AccessoryIdentity } from "../src/camera.js";
import type { AccountScope, AccessoryPublicationStatus, JsonObject, MediaScope } from "../src/protocol.js";
import { AdapterSession, type NativeCamera } from "../src/session.js";
import type { PairingStore } from "../src/storage.js";

const profile = "00000000-0000-0000-0000-000000000002";
const account: AccountScope = {profile_id: profile, account_generation: 1};
const scope: MediaScope = {...account, camera_id: "front", device_generation: 1, privacy_generation: 1};
const identity: AccessoryIdentity = {camera_id: "front", accessory_id: "00000000-0000-0000-0000-000000000003",
  username: "02:11:22:33:44:55", doorbell: true};
const camera = (changes: Partial<NativeCamera> = {}): NativeCamera => ({scope: {...scope}, name: "Front Door", family: "fixture",
  kind: "doorbell", model: "Fixture", capabilities: {video: true, audio: false, snapshot: false, talkback: false,
    light: false, siren: false, doorbell: true, battery: false, evidence: ["halo:video", "halo:doorbell"]},
  connection_state: null, battery_percent: null, observed_format: null, ...changes});
const page = (changes: Partial<AccessoryConfigurationPage> = {}): AccessoryConfigurationPage => ({scope: {...account},
  revision: 1, generation: 1, page_index: 0, total_pages: 1, entries: [{...identity}], media_ready: false, ...changes});
const tick = (): Promise<void> => new Promise(resolve => setImmediate(resolve));
const deferred = <T>(): {promise: Promise<T>; resolve: (value: T) => void; reject: (error: Error) => void} => {
  let resolve!: (value: T) => void, reject!: (error: Error) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return {promise, resolve, reject};
};
class FakePublisher implements AccessoryPublisher {
  mediaReady = true;
  published: CameraAccessory[] = [];
  unpublished: CameraAccessory[] = [];
  publishBarrier: Promise<void> | null = null;
  autoEvents = true;
  failClose = false;
  async publish(value: CameraAccessory): Promise<void> {
    this.published.push(value); await this.publishBarrier;
    if (this.autoEvents) {
      value.accessory.emit(AccessoryEventTypes.LISTENING, 12345, "fixture");
      value.accessory.emit(AccessoryEventTypes.ADVERTISED);
    }
  }
  async unpublish(value: CameraAccessory): Promise<void> {
    this.unpublished.push(value);
    if (this.failClose) throw new Error("synthetic cleanup failure");
  }
}
function harness(options: {publisher?: AccessoryPublisher; sync?: () => Promise<JsonObject>; noStore?: boolean; clock?: () => number;
  status?: (status: AccessoryPublicationStatus) => Promise<void>} = {}) {
  const session = {cameras: () => [current], inventoryComplete: true, accountScope: {...account} as AccountScope | null};
  let current = camera();
  const publisher = options.publisher ?? new FakePublisher();
  let preflights = 0, closes = 0;
  const statuses: AccessoryPublicationStatus[] = [];
  const store = {preflight: () => { preflights++; }, close: () => { closes++; }} as unknown as PairingStore;
  const manager = new AccessoryManager({session, ...(options.noStore ? {} : {store}), publisher,
    ...(options.clock === undefined ? {} : {monotonicNow: options.clock}),
    onStatus: async status => { statuses.push(status); await options.status?.(status); },
    syncEvents: options.sync ?? (async () => ({scope: account, epoch: "epoch-a", sequence: 10, accepted: true, code: "ok"}))});
  return {manager, session, publisher, store, statuses, setCamera: (value: NativeCamera) => { current = value; },
    get preflights() { return preflights; }, get closes() { return closes; }};
}
const motion = (value: CameraAccessory): unknown => value.controller.motionService!.getCharacteristic(Characteristic.MotionDetected).value;
const active = (value: CameraAccessory): unknown => value.controller.motionService!.getCharacteristic(Characteristic.StatusActive).value;
const state = (changes: Partial<Parameters<AccessoryManager["eventState"]>[0]> = {}): Parameters<AccessoryManager["eventState"]>[0] =>
  ({scope, epoch: "epoch-a", sequence: 10, motion: false, ttl_ms: 0,
    expires_at_ms: Number(process.hrtime.bigint() / 1_000_000n) + 30_000, source_state: "connected", synchronized: true, ...changes});
const press = (sequence: number, changes: Partial<Parameters<AccessoryManager["cameraEvent"]>[0]> = {}): Parameters<AccessoryManager["cameraEvent"]>[0] =>
  ({scope, epoch: "epoch-a", sequence, event_id: randomUUID(), type: "doorbell", ttl_ms: 2000,
    expires_at_ms: Number(process.hrtime.bigint() / 1_000_000n) + 2000, ...changes});

test("public camera graphs preserve UUID and service identity across renames without storage or publication", () => {
  const before = new CameraAccessory(identity, camera());
  const after = new CameraAccessory(identity, camera({name: "Renamed Door"}));
  const graph = (value: CameraAccessory) => Accessory.serialize(value.accessory).services.map(service => [service.UUID, service.subtype]);
  assert.equal(before.accessory.UUID, after.accessory.UUID);
  assert.deepEqual(graph(before), graph(after));
  assert.ok(before.controller instanceof DoorbellController);
  assert.ok(before.accessory.getService(Service.Doorbell));
  assert.equal(motion(before), false); assert.equal(active(before), false);
  assert.equal(before.accessory.getService(Service.AccessoryInformation)!.getCharacteristic(Characteristic.SerialNumber).value, identity.accessory_id);
  assert.equal(before.accessory.getService(Service.Microphone), undefined);
  assert.equal(before.accessory.getService(Service.CameraRecordingManagement), undefined);
  before.retire(); after.retire();
});

const landscape = [[320, 240, 15], [640, 360, 30], [640, 480, 30], [1280, 720, 30], [1920, 1080, 30]];
const pro2 = [
  [320, 320, 15], [480, 480, 30], [640, 640, 30], [720, 720, 30], [960, 960, 30], [1080, 1080, 30],
  [320, 240, 15], // Apple Watch fallback
];
for (const {kind, model, doorbell, expected} of [
  {kind: "lpd_v4", model: "Doorbell Pro 2", doorbell: true, expected: pro2},
  {kind: "lpd_v3", model: "Doorbell Pro", doorbell: true, expected: landscape},
  {kind: "stickup_cam_mini", model: "Indoor Cam", doorbell: false, expected: landscape},
]) {
  const create = () => new CameraAccessory({...identity, doorbell}, camera({
    kind, model, capabilities: {...camera().capabilities, doorbell,
      evidence: doorbell ? ["halo:video", "halo:doorbell"] : ["halo:video"]},
  }));
  test(`both HAP stream services advertise the correct live resolutions for ${model}`, context => {
    const value = create();
    context.after(() => value.retire());
    const streams = value.accessory.services.filter(service => service.UUID === Service.CameraRTPStreamManagement.UUID);
    assert.equal(streams.length, 2);
    for (const stream of streams) {
      const encoded = stream.getCharacteristic(Characteristic.SupportedVideoStreamConfiguration).value;
      assert.ok(typeof encoded === "string");
      const codec = tlvDecode(Buffer.from(encoded, "base64"))[1]!;
      const attributes = decodeWithLists(codec)[3];
      assert.ok(Array.isArray(attributes));
      const resolutions = attributes.map(entry => {
        const fields = tlvDecode(entry);
        return [fields[1]!.readUInt16LE(), fields[2]!.readUInt16LE(), fields[3]!.readUInt8()];
      });
      assert.deepEqual(resolutions, expected);
    }
  });

  const changed = kind === "lpd_v4";
  test(`HAP configuration number ${changed ? "increments once" : "stays stable"} for ${model}`, context => {
    const cache = new IdentifierCache(identity.username);
    const info = AccessoryInfo.create(identity.username);
    context.mock.method(info, "save", () => {});
    const check = (legacy = false) => {
      const value = create();
      try {
        const accessory = value.accessory;
        if (legacy) {
          for (const service of accessory.services) {
            if (service.UUID !== Service.CameraRTPStreamManagement.UUID) continue;
            const characteristic = service.getCharacteristic(Characteristic.SupportedVideoStreamConfiguration);
            characteristic.setProps({description: characteristic.displayName});
          }
        }
        // HAP hashes the standalone accessory's metadata without characteristic values.
        accessory._assignIDs(cache);
        const services = accessory.services.map(service => service.internalHAPRepresentation());
        return info.checkForCurrentConfigurationNumberIncrement([{aid: accessory.aid!, services}], true);
      } finally {
        value.retire();
      }
    };
    assert.equal(check(true), true);
    const baseline = info.getConfigVersion();
    assert.equal(check(), changed);
    assert.equal(info.getConfigVersion(), baseline + Number(changed));
    assert.equal(check(), false);
    assert.equal(info.getConfigVersion(), baseline + Number(changed));
  });
}

test("media delegates fail clearly and STOP remains an idempotent release", () => {
  const delegate = unavailableStreamingDelegate();
  delegate.handleSnapshotRequest({width: 320, height: 240}, (error, bytes) => {
    assert.equal(error, HAPStatus.SERVICE_COMMUNICATION_FAILURE); assert.equal(bytes, undefined);
  });
  delegate.prepareStream({} as Parameters<typeof delegate.prepareStream>[0], (error, endpoint) => {
    assert.match(error!.message, /media-not-ready/); assert.equal(endpoint, undefined);
  });
  delegate.handleStreamRequest({type: StreamRequestTypes.STOP, sessionID: randomUUID()}, error => assert.equal(error, undefined));
});

test("successful publish return cannot substitute for public listening and advertisement evidence", async () => {
  const publisher = new FakePublisher(); publisher.autoEvents = false;
  const value = harness({publisher});
  await value.manager.configure(page({media_ready: true}));
  const current = value.manager.accessories()[0]!, counts = () => {
    const {configured, published, advertised} = value.manager.publicationStatus!;
    return {configured, published, advertised};
  };
  assert.equal(value.manager.publishedCount, 1); // Cleanup ownership only.
  assert.deepEqual(counts(), {configured: 1, published: 0, advertised: 0});
  current.accessory.emit(AccessoryEventTypes.ADVERTISED);
  assert.deepEqual(counts(), {configured: 1, published: 0, advertised: 0});
  current.accessory.emit(AccessoryEventTypes.LISTENING, 12345, "fixture");
  assert.deepEqual(counts(), {configured: 1, published: 1, advertised: 0});
  current.accessory.emit(AccessoryEventTypes.ADVERTISED);
  assert.deepEqual(counts(), {configured: 1, published: 1, advertised: 1});
  await tick();
  assert.deepEqual(value.statuses.at(-1), {scope: account, revision: 1, generation: 1,
    configured: 1, published: 1, advertised: 1});
  await value.manager.close();
});

test("invalidation, incomplete generations and retirement clear publication synchronously", async () => {
  const value = harness();
  await value.manager.configure(page({media_ready: true}));
  const original = value.manager.accessories()[0]!;
  assert.equal(value.manager.publicationStatus!.advertised, 1);
  value.session.inventoryComplete = false; value.manager.invalidate();
  assert.equal(value.manager.publicationStatus!.configured, 0);
  original.accessory.emit(AccessoryEventTypes.ADVERTISED);
  assert.equal(value.manager.publicationStatus!.advertised, 0);
  await value.manager.reconcile();
  assert.equal(value.manager.publicationStatus!.configured, 0);
  value.session.inventoryComplete = true; await value.manager.reconcile();
  assert.equal(value.manager.publicationStatus!.advertised, 1);
  await value.manager.configure(page({generation: 2, total_pages: 2, media_ready: true}));
  assert.equal(value.manager.publicationStatus!.generation, 2);
  assert.equal(value.manager.publicationStatus!.configured, 0);
  original.accessory.emit(AccessoryEventTypes.LISTENING, 12345, "fixture");
  original.accessory.emit(AccessoryEventTypes.ADVERTISED);
  assert.equal(value.manager.publicationStatus!.advertised, 0);
  await value.manager.configure(page({generation: 2, total_pages: 2, page_index: 1, entries: [], media_ready: true}));
  assert.equal(value.manager.publicationStatus!.advertised, 1);
  const closing = value.manager.close();
  assert.equal(value.manager.publicationStatus!.configured, 0);
  await closing;
  original.accessory.emit(AccessoryEventTypes.ADVERTISED);
  assert.equal(value.manager.publicationStatus!.advertised, 0);
});

test("configuration acknowledgement without a selected inventory row does not claim a graph", async () => {
  const value = harness(); value.session.cameras = () => [];
  await value.manager.configure(page({media_ready: true}));
  assert.deepEqual(value.manager.publicationStatus, {scope: account, revision: 1, generation: 1,
    configured: 0, published: 0, advertised: 0});
  await value.manager.configure(page({generation: 2, scope: null, entries: []}));
  assert.deepEqual(value.manager.publicationStatus, {scope: null, revision: 1, generation: 2,
    configured: 0, published: 0, advertised: 0});
  await value.manager.close();
});

test("publication status coalesces a stalled sender to one in-flight and the latest bounded snapshot", async () => {
  const barrier = deferred<void>();
  const value = harness({status: () => barrier.promise});
  await value.manager.configure(page({media_ready: true}));
  assert.equal(value.statuses.length, 1);
  for (let generation = 2; generation <= 100; generation++) {
    await value.manager.configure(page({generation, scope: null, entries: []}));
  }
  assert.equal(value.statuses.length, 1);
  barrier.resolve(); await tick();
  assert.equal(value.statuses.length, 2);
  assert.deepEqual(value.statuses[1], {scope: null, revision: 1, generation: 100,
    configured: 0, published: 0, advertised: 0});
  await value.manager.close();
});

test("failed status delivery closes software readiness rather than continuing with cached publication", async () => {
  const barrier = deferred<void>(), value = harness({status: () => barrier.promise});
  await value.manager.configure(page({media_ready: true}));
  assert.equal(value.manager.publicationStatus!.advertised, 1);
  barrier.reject(new Error("synthetic status failure")); await tick();
  assert.equal(value.manager.isFailed, true);
  assert.equal(value.manager.publicationStatus!.configured, 0);
  await assert.rejects(value.manager.configure(page({generation: 2})), /accessory-manager-retired/);
  await value.manager.close();
});

test("configuration pages apply atomically and only the complete parent configuration enables publication", async context => {
  let publications = 0, initialized = 0;
  context.mock.method(Accessory.prototype, "publish", async function(this: Accessory, info: PublishInfo, insecure?: boolean) {
    assert.equal(insecure, false);
    assert.ok(info.port && info.port >= 1024);
    publications++;
    // Supply the HAP bind event without opening the mocked listener.
    const tcpServer = new Server();
    const httpServer = Object.assign(new EventedHTTPServer(), {tcpServer});
    Object.assign(this, {_server: {httpServer}});
    queueMicrotask(() => tcpServer.emit("listening"));
  });
  context.mock.method(Accessory.prototype, "unpublish", async () => {});
  const value = harness({publisher: hapPublisher({initialize: () => { initialized++; }, pincode: () => "192-83-746"} as unknown as PairingStore)});
  await value.manager.configure(page({total_pages: 2}));
  assert.equal(value.manager.count, 0); assert.equal(value.preflights, 0);
  await value.manager.configure(page({total_pages: 2, page_index: 1, entries: []}));
  assert.equal(value.manager.count, 1); assert.equal(value.manager.publishedCount, 0);
  await value.manager.configure(page({total_pages: 2, page_index: 1, entries: []}));
  await assert.rejects(value.manager.configure(page({total_pages: 2, page_index: 1, entries: [{...identity}]})), /configuration-conflict/);
  await value.manager.configure(page({generation: 2, media_ready: true}));
  assert.equal(value.manager.publishedCount, 1); assert.equal(publications, 1); assert.equal(initialized, 1);
  await value.manager.close(); assert.equal(value.closes, 1);
  const noStore = harness({noStore: true});
  await assert.rejects(noStore.manager.configure(page()), /pairing-store-unavailable/);
  await noStore.manager.close();
});

test("rename and incomplete inventory preserve objects, while account retirement unpublishes without destroying pairings", async () => {
  const value = harness();
  await value.manager.configure(page({media_ready: true}));
  const original = value.manager.accessories()[0]!;
  value.setCamera(camera({name: "Renamed"})); await value.manager.reconcile();
  assert.equal(value.manager.accessories()[0], original); assert.equal(original.accessory.displayName, "Renamed");
  value.session.inventoryComplete = false; value.manager.invalidate(); await value.manager.reconcile();
  assert.equal(value.manager.accessories()[0], original); assert.equal(active(original), false);
  value.session.accountScope = null; await value.manager.reconcile();
  assert.equal(value.manager.count, 0); assert.equal(original.isRetired, true);
  assert.deepEqual((value.publisher as FakePublisher).unpublished, [original]);
  await value.manager.close();
});

test("account replacement during pending publication compensates before replacement can be created", async () => {
  const publisher = new FakePublisher(), barrier = deferred<void>(); publisher.publishBarrier = barrier.promise;
  const value = harness({publisher});
  const first = value.manager.configure(page({media_ready: true})); await tick();
  const retiring = value.manager.configure(page({generation: 2, scope: null, entries: []}));
  assert.equal(publisher.published.length, 1);
  barrier.resolve(); await first; await retiring;
  assert.equal(value.manager.count, 0); assert.equal(publisher.unpublished.length, 1);
  await value.manager.close();
});

test("failed unpublish retains the old claim and rejects replacement instead of losing ownership", async () => {
  const publisher = new FakePublisher(), value = harness({publisher});
  await value.manager.configure(page({media_ready: true})); publisher.failClose = true;
  await assert.rejects(value.manager.configure(page({generation: 2, entries: []})), /synthetic cleanup failure/);
  assert.equal(value.manager.count, 1); assert.equal(value.manager.isFailed, true);
  await assert.rejects(value.manager.configure(page({generation: 3})), /manager-retired/);
  await assert.rejects(value.manager.close(), /synthetic cleanup failure/);
  assert.equal(value.closes, 0);
});

test("a partially failed publish retains its cleanup claim and concurrent close shares retirement", async () => {
  const publisher = new FakePublisher();
  publisher.publish = async camera => { publisher.published.push(camera); throw new Error("partial publish"); };
  publisher.failClose = true;
  const value = harness({publisher});
  await assert.rejects(value.manager.configure(page({media_ready: true})), /synthetic cleanup failure/);
  assert.equal(value.manager.count, 1); assert.equal(value.manager.publishedCount, 1);
  const first = value.manager.close(), second = value.manager.close();
  assert.equal(first, second);
  await assert.rejects(first, /synthetic cleanup failure/);
  assert.equal(value.closes, 0);
});

test("an incomplete configuration has a fixed whole-assembly deadline", async context => {
  context.mock.timers.enable({apis: ["setTimeout"]});
  const failures: string[] = [];
  const manager = new AccessoryManager({session: {cameras: () => [], inventoryComplete: false, accountScope: account},
    syncEvents: async () => ({}), onFailure: error => failures.push(error.code)});
  await manager.configure(page({total_pages: 2}));
  context.mock.timers.tick(29_999);
  await manager.configure(page({total_pages: 2}));
  context.mock.timers.tick(1);
  assert.deepEqual(failures, ["accessory-configuration-timeout"]);
  assert.equal(manager.count, 0); await manager.close();
});

test("event snapshots wait for synchronization, expire from receipt, and stale scopes cannot revive motion", async context => {
  context.mock.timers.enable({apis: ["setTimeout"]});
  let now = 0;
  const sync = deferred<JsonObject>(), value = harness({sync: () => sync.promise, clock: () => now});
  await value.manager.configure(page());
  const accessory = value.manager.accessories()[0]!;
  value.manager.eventState(state({motion: true, ttl_ms: 100, expires_at_ms: 100}));
  assert.equal(motion(accessory), false); assert.equal(active(accessory), false);
  now += 101; context.mock.timers.tick(101);
  sync.resolve({scope: account, epoch: "epoch-a", sequence: 10, accepted: true, code: "ok"}); await tick();
  assert.equal(motion(accessory), false); assert.equal(active(accessory), true);
  value.manager.eventState(state({motion: true, ttl_ms: 100, expires_at_ms: now + 100, sequence: 11}));
  assert.equal(motion(accessory), true);
  value.manager.eventState(state({scope: {...scope, privacy_generation: 2}, motion: false, sequence: 12}));
  assert.equal(motion(accessory), true);
  now += 101; context.mock.timers.tick(101); assert.equal(motion(accessory), false);
  value.manager.invalidate(); assert.equal(active(accessory), false);
  await value.manager.close();
});

test("doorbell presses are live, scoped, deduplicated, and do not invent motion", async context => {
  const value = harness(); await value.manager.configure(page()); await tick();
  const accessory = value.manager.accessories()[0]!, rings: number[] = [];
  context.mock.method(accessory.controller as DoorbellController, "ringDoorbell", () => { rings.push(1); });
  value.manager.cameraEvent(press(11)); assert.equal(rings.length, 0);
  value.manager.eventState(state());
  const event = press(11); value.manager.cameraEvent(event); value.manager.cameraEvent(event);
  value.manager.cameraEvent({...event, sequence: 12});
  value.manager.cameraEvent(press(12, {scope: {...scope, account_generation: 2}}));
  value.manager.cameraEvent(press(10)); value.manager.cameraEvent(press(13, {epoch: "old-epoch"}));
  assert.equal(rings.length, 1); assert.equal(motion(accessory), false);
  value.manager.cameraEvent(press(17)); assert.equal(rings.length, 2); // Global journal skips are valid.
  value.manager.invalidate(); value.manager.cameraEvent(press(18)); assert.equal(rings.length, 2);
  await value.manager.close();
});

test("absolute monotonic deadlines reject motion and doorbells already delayed beyond their source lifetime", async context => {
  let now = 1000;
  const value = harness({clock: () => now}); await value.manager.configure(page()); await tick();
  const accessory = value.manager.accessories()[0]!, rings: number[] = [];
  const changes: unknown[] = [];
  accessory.controller.motionService!.getCharacteristic(Characteristic.MotionDetected)
    .on("change", change => changes.push(change.newValue));
  context.mock.method(accessory.controller as DoorbellController, "ringDoorbell", () => { rings.push(1); });
  value.manager.eventState(state({expires_at_ms: 0}));
  const queuedPress = press(11, {expires_at_ms: 3000});
  const queuedMotion = state({motion: true, ttl_ms: 2000, expires_at_ms: 3000, sequence: 11});
  // Bytes may have been written while fresh, then wait in a socket/Node event-loop stall.
  now = 3001;
  value.manager.cameraEvent(queuedPress); value.manager.eventState(queuedMotion);
  assert.equal(rings.length, 0); assert.equal(motion(accessory), false);
  assert.equal(changes.includes(true), false); // No transient stale HomeKit notification.
  value.manager.cameraEvent(press(12, {expires_at_ms: 5001})); assert.equal(rings.length, 1);
  await value.manager.close();
});

for (const count of [7, 32, 64, 96]) {
  test(`enrolling ${count} cameras coalesces inventory callbacks into one follow-up pass`, async context => {
    const boot = randomUUID(), pages = Math.ceil(count / 32);
    const devices = Array.from({length: count}, (_, i) => camera({scope: {...scope, camera_id: String(i)}}));
    const entries = devices.map(({scope}, i) => ({...identity, camera_id: scope.camera_id, accessory_id: randomUUID(),
      username: `02:11:22:33:44:${i.toString(16).padStart(2, "0").toUpperCase()}`}));
    const cursors = Array.from({length: pages - 1}, () => randomUUID() as string);
    let requests = 0, policies = 0;
    const session = new AdapterSession(boot, {
      onInventory() { void manager.reconcile(); },
      async send(request) {
        if (request.kind === "inventory_request") {
          requests++;
          const index = request.payload.cursor === null ? 0 : cursors.indexOf(request.payload.cursor as string) + 1;
          await session.receive({...request, kind: "inventory_page", payload: {scope: account, revision: policies + 1,
            total: count, complete: true, cursor: request.payload.cursor, next_cursor: cursors[index] ?? null,
            devices: devices.slice(32 * index, 32 * index + 32)}});
        } else {
          assert.equal(request.kind, "policy_update");
          const scope = request.payload.scope as MediaScope;
          devices[Number(scope.camera_id)]!.scope.privacy_generation++;
          policies++;
          await session.receive({...request, kind: "policy_ack", payload: {scope, accepted: true, code: "ok"}});
        }
      },
    });
    const manager = new AccessoryManager({session, store: {preflight() {}, close() {}} as unknown as PairingStore,
      publisher: new FakePublisher(), onStatus: async () => {},
      syncEvents: async () => ({scope: account, epoch: "setup", sequence: 0, accepted: true, code: "ok"})});
    context.after(async () => { await manager.close(); session.close(); });
    const passes = context.mock.method(CameraAccessory.prototype, "synchronizePolicy");
    const lists = context.mock.method(session, "cameras"), lookups = context.mock.method(session, "inventoryCamera");
    await session.receive({v: 1, boot_id: boot, request_id: randomUUID(), kind: "inventory_reset",
      payload: {scope: account, revision: 1}});
    await tick();
    const start = performance.now();
    for (let i = 0; i < pages; i++) await manager.configure(page({page_index: i, total_pages: pages,
      entries: entries.slice(32 * i, 32 * i + 32), media_ready: true}));
    await tick();
    const elapsed = Math.round(performance.now() - start);
    const clones = lists.mock.callCount() * count + lookups.mock.callCount();
    context.diagnostic(`${count} cameras, ${clones} copies from inventory lookups, ${requests} pages, ${elapsed} ms to next turn`);
    assert.ok(clones <= 12 * count);
    assert.ok(passes.mock.callCount() <= 2 * count);
    assert.ok(requests <= pages * (count + 1));
    assert.equal(policies, count);
    assert.equal(manager.publicationStatus!.advertised, count);
    assert.deepEqual(manager.accessories().map(camera => camera.scope), devices.map(camera => camera.scope));
  });
}

for (const stage of ["updateAudio", "updateRecording", "synchronizePolicy", "publish"] as const) {
  test(`a replacement during ${stage} cannot publish or retain the stale camera`, async context => {
    const publisher = new FakePublisher(), value = harness({publisher});
    context.after(async () => value.manager.close());
    await value.manager.configure(page());
    const original = value.manager.accessories()[0]!;
    const replace = () => value.setCamera(camera({scope: {...scope, device_generation: 2}}));
    if (stage === "publish") {
      const publish = publisher.publish.bind(publisher);
      context.mock.method(publisher, "publish", async (camera: CameraAccessory) => {
        await publish(camera);
        if (camera === original) replace();
      });
    } else context.mock.method(original, stage, async () => { replace(); });
    await value.manager.configure(page({generation: 2, media_ready: true}));
    assert.equal(original.isRetired, true);
    assert.equal(value.manager.publishedCount, 1);
    assert.equal(value.manager.accessories()[0]!.scope.device_generation, 2);
    assert.equal(publisher.published.includes(original), stage === "publish");
    assert.equal(publisher.unpublished.includes(original), stage === "publish");
    assert.equal(value.manager.publicationStatus!.advertised, 1);
  });
}

test("unrelated battery refresh preserves one motion assertion and fresh presses across pagination and sync ACK", async context => {
  const boot = randomUUID(), cursor = randomUUID(), secondPage = deferred<void>(), ack = deferred<void>();
  const front = camera(), rear = camera({scope: {...scope, camera_id: "rear", device_generation: 2},
    capabilities: {...front.capabilities, battery: true, evidence: [...front.capabilities.evidence, "sdk:battery"]}, battery_percent: 90});
  const rearIdentity = {...identity, camera_id: "rear", accessory_id: randomUUID(), username: "02:11:22:33:44:56"};
  let revision = 1, syncs = 0, now = 0;
  const session = new AdapterSession(boot, {
    onInvalidate() { manager.invalidate(); void manager.reconcile(); },
    onInventory() { void manager.reconcile(); },
    async send(request) {
      if (request.kind === "inventory_request") {
        const first = request.payload.cursor === null;
        if (!first && revision === 2) await secondPage.promise;
        await session.receive({...request, kind: "inventory_page", payload: {scope: account, revision, total: 2,
          complete: true, cursor: request.payload.cursor, next_cursor: first ? cursor : null, devices: [first ? front : rear]}});
      } else if (request.kind === "policy_update") {
        await session.receive({...request, kind: "policy_ack", payload: {scope: request.payload.scope, accepted: true, code: "ok"}});
      } else {
        assert.equal(request.kind, "event_sync");
        syncs++;
        if (revision === 2) await ack.promise;
        await session.receive({...request, kind: "event_sync_ack", payload: {scope: account, epoch: "epoch-a",
          sequence: revision === 1 ? 10 : 13, accepted: true, code: "ok"}});
      }
    },
  });
  const manager = new AccessoryManager({session, store: {preflight() {}, close() {}} as unknown as PairingStore,
    publisher: new FakePublisher(), monotonicNow: () => now, syncEvents: (...args) => session.synchronizeEvents(...args)});
  context.after(async () => { secondPage.resolve(); ack.resolve(); await manager.close(); session.close(); });
  const reset = () => session.receive({v: 1, boot_id: boot, request_id: randomUUID(), kind: "inventory_reset",
    payload: {scope: account, revision}});
  await reset(); await tick(); await manager.configure(page({entries: [identity, rearIdentity], media_ready: true})); await tick();
  assert.equal(syncs, 1);
  const accessory = manager.accessories()[0]!, changes: unknown[] = [];
  accessory.controller.motionService!.getCharacteristic(Characteristic.MotionDetected).on("change", change => changes.push(change.newValue));
  const rings = context.mock.method(accessory.controller as DoorbellController, "ringDoorbell", () => {});
  const ongoing = state({motion: true, ttl_ms: 30000, expires_at_ms: 30000});
  manager.eventState(ongoing); manager.cameraEvent(press(11));
  rear.battery_percent = 89; revision++;
  await reset(); await tick();
  assert.equal(session.inventoryComplete, false);
  assert.equal(manager.publicationStatus!.advertised, 0);
  const during = press(12, {expires_at_ms: 2000});
  manager.cameraEvent(during); manager.cameraEvent(during);
  now = 1500;
  assert.equal(motion(accessory), true);
  assert.equal(rings.mock.callCount(), 1);
  secondPage.resolve(); await tick();
  assert.equal(session.inventoryComplete, true);
  assert.equal(syncs, 2);
  manager.cameraEvent(press(13, {expires_at_ms: 3500}));
  assert.equal(rings.mock.callCount(), 1);
  ack.resolve(); await tick();
  assert.equal(rings.mock.callCount(), 3);
  manager.cameraEvent({...during, sequence: 14}); // Redelivery after ACK.
  manager.cameraEvent(press(13)); // Not received before the new cursor.
  manager.cameraEvent(press(14)); // Arrives before the refreshed snapshot.
  manager.eventState({...ongoing, sequence: 14});
  assert.equal(rings.mock.callCount(), 4);
  assert.deepEqual(changes, [true]);
  assert.equal(manager.publicationStatus!.advertised, 2);
});

test("slow refresh and repeated resets cannot extend motion or replay expired doorbells", async context => {
  context.mock.timers.enable({apis: ["setTimeout"]});
  let now = 0;
  const value = harness({clock: () => now});
  await value.manager.configure(page()); await tick();
  const accessory = value.manager.accessories()[0]!;
  const rings = context.mock.method(accessory.controller as DoorbellController, "ringDoorbell", () => {});
  value.manager.eventState(state({motion: true, ttl_ms: 100, expires_at_ms: 100}));
  value.session.inventoryComplete = false; value.manager.invalidate();
  value.manager.cameraEvent(press(11, {ttl_ms: 120, expires_at_ms: 2000}));
  value.manager.cameraEvent(press(12, {expires_at_ms: 150}));
  now = 99; context.mock.timers.tick(99); value.manager.invalidate();
  assert.equal(motion(accessory), true);
  now++; context.mock.timers.tick(1); assert.equal(motion(accessory), false);
  now = 151; context.mock.timers.tick(51);
  value.session.inventoryComplete = true; await value.manager.reconcile(); await tick();
  assert.equal(rings.mock.callCount(), 0);
  assert.equal(motion(accessory), false);
  value.session.inventoryComplete = false; value.manager.invalidate();
  now += 29_999; context.mock.timers.tick(29_999); value.manager.invalidate();
  value.manager.cameraEvent(press(13, {expires_at_ms: now + 2000}));
  now++; context.mock.timers.tick(1);
  assert.equal(active(accessory), false);
  value.session.inventoryComplete = true; await value.manager.reconcile(); await tick();
  assert.equal(rings.mock.callCount(), 0);
  await value.manager.close();
});

for (const change of ["removal", "privacy", "device", "account", "epoch", "rejected"] as const) {
  test(`deferred doorbell and motion are discarded on ${change} during inventory refresh`, async context => {
    let refreshing = false;
    const value = harness({sync: async () => ({scope: account, epoch: refreshing && change === "epoch" ? "other" : "epoch-a",
      sequence: 10, accepted: !refreshing || change !== "rejected", code: "ok"})});
    await value.manager.configure(page()); await tick();
    const accessory = value.manager.accessories()[0]!;
    const rings = context.mock.method(accessory.controller as DoorbellController, "ringDoorbell", () => {});
    value.manager.eventState(state({motion: true, ttl_ms: 30000}));
    refreshing = true;
    value.session.inventoryComplete = false; value.manager.invalidate();
    value.manager.cameraEvent(press(11));
    if (change === "removal") value.session.cameras = () => [];
    if (change === "privacy") value.setCamera(camera({scope: {...scope, privacy_generation: 2}}));
    if (change === "device") value.setCamera(camera({scope: {...scope, device_generation: 2}}));
    if (change === "account") value.session.accountScope = {...account, account_generation: 2};
    value.session.inventoryComplete = true; await value.manager.reconcile(); await tick();
    assert.equal(motion(accessory), false); assert.equal(rings.mock.callCount(), 0);
    await value.manager.close();
  });
}

test("a burst during refresh retains only sixteen live doorbell IDs", async context => {
  const value = harness();
  await value.manager.configure(page()); await tick();
  const rings = context.mock.method(value.manager.accessories()[0]!.controller as DoorbellController, "ringDoorbell", () => {});
  value.manager.eventState(state());
  value.session.inventoryComplete = false; value.manager.invalidate();
  for (let index = 0; index < 100; index++) value.manager.cameraEvent(press(index + 11));
  value.session.inventoryComplete = true; await value.manager.reconcile(); await tick();
  assert.equal(rings.mock.callCount(), 16);
  await value.manager.close();
});

test("a new epoch snapshot arriving before the ACK starts its own doorbell sequence", async context => {
  const ack = deferred<JsonObject>();
  let refreshing = false;
  const value = harness({sync: async () => refreshing ? ack.promise :
    {scope: account, epoch: "epoch-a", sequence: 10, accepted: true, code: "ok"}});
  await value.manager.configure(page()); await tick();
  const rings = context.mock.method(value.manager.accessories()[0]!.controller as DoorbellController, "ringDoorbell", () => {});
  value.manager.eventState(state()); value.manager.cameraEvent(press(101));
  refreshing = true;
  value.session.inventoryComplete = false; value.manager.invalidate();
  value.manager.cameraEvent(press(102));
  value.session.inventoryComplete = true; await value.manager.reconcile();
  value.manager.eventState(state({epoch: "epoch-b", sequence: 1}));
  ack.resolve({scope: account, epoch: "epoch-b", sequence: 1, accepted: true, code: "ok"}); await tick();
  assert.equal(rings.mock.callCount(), 1);
  value.manager.cameraEvent(press(2, {epoch: "epoch-b"}));
  value.manager.cameraEvent(press(2, {epoch: "epoch-b"}));
  assert.equal(rings.mock.callCount(), 2);
  await value.manager.close();
});

test("a privacy update while the ACK is in flight fences the deferred press before graph reconciliation", async context => {
  const ack = deferred<JsonObject>();
  let refreshing = false;
  const value = harness({sync: async () => refreshing ? ack.promise :
    {scope: account, epoch: "epoch-a", sequence: 10, accepted: true, code: "ok"}});
  await value.manager.configure(page()); await tick();
  const accessory = value.manager.accessories()[0]!;
  const rings = context.mock.method(accessory.controller as DoorbellController, "ringDoorbell", () => {});
  value.manager.eventState(state({motion: true, ttl_ms: 30000}));
  refreshing = true;
  value.session.inventoryComplete = false; value.manager.invalidate();
  value.manager.cameraEvent(press(11));
  value.session.inventoryComplete = true; await value.manager.reconcile();
  value.setCamera(camera({scope: {...scope, privacy_generation: 2}}));
  ack.resolve({scope: account, epoch: "epoch-a", sequence: 11, accepted: true, code: "ok"}); await tick();
  assert.equal(motion(accessory), false); assert.equal(rings.mock.callCount(), 0);
  await value.manager.close();
});

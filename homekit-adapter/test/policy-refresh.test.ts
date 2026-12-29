import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { AdapterSession, PolicyUnavailableError, POLICY_REFRESH_TIMEOUT_MS, type NativeCamera } from "../src/session.js";
import { type CameraPolicy, type Envelope, type JsonObject, type Kind } from "../src/protocol.js";

const profile = "00000000-0000-0000-0000-000000000002", boot = "00000000-0000-0000-0000-000000000001";
const account = {profile_id: profile, account_generation: 1};
const policy: CameraPolicy = {synchronized: true, streaming: true, live_audio: false, snapshots: true,
  recording: true, recording_audio: false, talkback: false, controls: false};
const tick = (): Promise<void> => new Promise(resolve => setImmediate(resolve));
class Peer {
  writes: Envelope[] = [];
  held: Envelope[] = [];
  rejections: string[] = [];
  hold = false;
  revision = 1;
  camera: NativeCamera = {scope: {...account, camera_id: "front", device_generation: 1, privacy_generation: 1},
    name: "Fixture", family: "fixture", model: "fixture", kind: "camera",
    capabilities: {video: true, audio: false, snapshot: true, talkback: false, light: false, siren: false, doorbell: false,
      battery: false, evidence: ["halo:video", "halo:snapshot"]}, connection_state: true, battery_percent: null, observed_format: null};
  readonly session = new AdapterSession(boot, {send: async request => {
    this.writes.push(request);
    queueMicrotask(() => { void this.respond(request); });
  }});
  reply(request: Envelope, kind: Kind, payload: JsonObject): Promise<boolean> {
    return this.session.receive({...request, kind, payload});
  }
  async respond(request: Envelope): Promise<void> {
    if (request.kind === "inventory_request") {
      if (this.hold) { this.held.push(request); return; }
      await this.reply(request, "inventory_page", {scope: account, cursor: null, next_cursor: null, revision: this.revision,
        complete: true, total: 1, devices: [structuredClone(this.camera)]});
    } else if (request.kind === "policy_update") {
      const rejection = this.rejections.shift();
      this.camera.scope.privacy_generation++; this.revision++;
      await this.reply(request, "policy_ack", {scope: request.payload.scope, accepted: !rejection, code: rejection ?? "ok"});
    }
  }
  reset(): Promise<boolean> {
    return this.session.receive({v: 1, kind: "inventory_reset", boot_id: boot, request_id: randomUUID(),
      payload: {scope: account, revision: this.revision}});
  }
  async release(): Promise<void> {
    this.hold = false;
    for (const request of this.held.splice(0)) await this.respond(request);
  }
  async ready() {
    await this.reset();
    for (let i = 0; i < 20 && !this.session.inventoryComplete; i++) await tick();
    return this.session.camera("front");
  }
}

test("policy synchronization joins an incomplete inventory without sending stale authority", async () => {
  const peer = new Peer();
  try {
    const camera = await peer.ready(); peer.hold = true; peer.revision++; await peer.reset();
    const pending = camera.ensurePolicy(policy);
    await tick();
    assert.equal(peer.writes.filter(value => value.kind === "policy_update").length, 0);
    assert.equal(peer.held.length, 1);
    await peer.release(); await pending;
    assert.equal(camera.ready, true); assert.equal(peer.session.isClosed, false);
  } finally { peer.session.close(); }
});

test("only an explicit stale-scope rejection retries policy against refreshed authority", async () => {
  const peer = new Peer();
  try {
    const camera = await peer.ready(); peer.rejections.push("stale-scope");
    await camera.ensurePolicy(policy);
    const updates = peer.writes.filter(value => value.kind === "policy_update");
    assert.equal(updates.length, 2);
    assert.equal((updates[0]!.payload.scope as {privacy_generation: number}).privacy_generation, 1);
    assert.equal((updates[1]!.payload.scope as {privacy_generation: number}).privacy_generation, 2);
    assert.equal(camera.ready, true);
  } finally { peer.session.close(); }
});

test("repeated stale-scope rejections stop after the finite retry budget without granting policy", async () => {
  const peer = new Peer();
  try {
    const camera = await peer.ready(); peer.rejections.push(...Array<string>(8).fill("stale-scope"));
    await assert.rejects(camera.ensurePolicy(policy), PolicyUnavailableError);
    assert.equal(peer.writes.filter(value => value.kind === "policy_update").length, 4);
    assert.equal(camera.ready, false); assert.equal(peer.session.isClosed, false);
  } finally { peer.session.close(); }
});

test("explicit policy denial stays local and is never retried as a scope transition", async () => {
  const peer = new Peer();
  try {
    const camera = await peer.ready(); peer.rejections.push("policy-denied");
    await assert.rejects(camera.ensurePolicy(policy), PolicyUnavailableError);
    assert.equal(peer.writes.filter(value => value.kind === "policy_update").length, 1);
    assert.equal(camera.ready, false); assert.equal(peer.session.isClosed, false);
  } finally { peer.session.close(); }
});

test("source replacement during the refresh cannot revive the old camera delegate", async () => {
  const peer = new Peer();
  try {
    const camera = await peer.ready(); peer.hold = true; peer.revision++; await peer.reset();
    const pending = camera.ensurePolicy(policy), rejected = assert.rejects(pending, PolicyUnavailableError);
    peer.camera.scope.device_generation++; await peer.release(); await rejected;
    assert.equal(peer.writes.filter(value => value.kind === "policy_update").length, 0);
    assert.equal(camera.ready, false);
  } finally { peer.session.close(); }
});

test("an inventory refresh that keeps being superseded has a bounded policy waiter", async context => {
  context.mock.timers.enable({apis: ["setTimeout"]});
  const peer = new Peer();
  try {
    const camera = await peer.ready(); peer.hold = true; peer.revision++; await peer.reset();
    const pending = camera.ensurePolicy(policy), rejected = assert.rejects(pending, PolicyUnavailableError);
    await tick();
    for (let i = 0; i < 4; i++) { peer.revision++; await peer.reset(); }
    context.mock.timers.tick(POLICY_REFRESH_TIMEOUT_MS); await rejected;
    assert.equal(camera.ready, false); assert.equal(peer.session.isClosed, false);
    await peer.release();
    for (let i = 0; i < 20 && !peer.session.inventoryComplete; i++) await tick();
    await camera.ensurePolicy(policy); assert.equal(camera.ready, true);
  } finally { peer.session.close(); }
});

import test from "node:test";
import assert from "node:assert/strict";
import {SafetyGate} from "../src/safety.ts";
import type {Clock, CameraPermit} from "../src/safety.ts";

const clock = (): Clock & {time: number} => ({time: 0, now() { return this.time; }, setTimeout() {}, clearTimeout() {}});
const permit = (): CameraPermit => ({runId: "test-run", cameraId: "only-camera", expiresAtMs: 10000,
  hardMaxSessionMs: 1000, maxOpens: 2, totalCaptureMs: 1500});

test("offline is default and physical provider never gets permission", () => {
  const gate = new SafetyGate({clock: clock(), permit: permit()});
  assert.throws(() => gate.beginOpen("only-camera", "viewer", "physical"), /physical-access-denied/);
  assert.equal(gate.status().opens, 0);
  assert.throws(() => new SafetyGate().assertAllowed("x", "viewer", "synthetic"), /permit-required/);
});
test("permit scopes one camera and cannot be mutated after construction", () => {
  const p = permit(); const gate = new SafetyGate({clock: clock(), permit: p}); p.cameraId = "other";
  assert.throws(() => gate.beginOpen("other", "viewer", "synthetic"), /camera-not-permitted/);
  const ticket = gate.beginOpen("only-camera", "viewer", "synthetic");
  assert.equal(ticket.deadlineMs, 1000);
  assert.throws(() => gate.beginOpen("only-camera", "recording", "synthetic"), /source-already-owned/);
  assert.throws(() => gate.finishOpen(ticket, false), /closure-not-proved/);
  assert.equal(gate.status().sourceOwned, true);
});
test("open count, elapsed total capture and expiry are independently enforced", () => {
  const c = clock(); const gate = new SafetyGate({clock: c, permit: permit()});
  const first = gate.beginOpen("only-camera", "viewer", "synthetic"); c.time = 1000; gate.finishOpen(first, true);
  const second = gate.beginOpen("only-camera", "recording", "synthetic"); assert.equal(second.deadlineMs, 1500);
  c.time = 1500; gate.finishOpen(second, true);
  assert.throws(() => gate.beginOpen("only-camera", "viewer", "synthetic"), /capture-budget-exhausted/);
  const count = new SafetyGate({clock: c, permit: {...permit(), maxOpens: 1}});
  count.finishOpen(count.beginOpen("only-camera", "viewer", "synthetic"), true);
  assert.throws(() => count.beginOpen("only-camera", "viewer", "synthetic"), /open-budget-exhausted/);
  c.time = 10000; assert.throws(() => gate.assertAllowed("only-camera", "event", "synthetic"), /permit-expired/);
});
test("persistent pause failure remains fail closed, explicit resume does not acquire", async () => {
  let stored = false; let fail = true;
  const gate = new SafetyGate({clock: clock(), permit: permit(), pauseStore: {
    read: () => stored, write: value => { if (fail) throw new Error("disk unavailable"); stored = value; },
  }});
  await assert.rejects(gate.pause(), /disk unavailable/);
  assert.throws(() => gate.beginOpen("only-camera", "viewer", "synthetic"), /paused/);
  fail = false; await gate.resume(); assert.equal(gate.status().opens, 0);
  stored = true; assert.equal(gate.refreshPause(), true);
  assert.equal(new SafetyGate({pauseStore: {read() { throw new Error(); }, write() {}}}).status().paused, true);
});
test("invalid permit values are rejected", () => {
  for (const patch of [{maxOpens: 0}, {totalCaptureMs: NaN}, {hardMaxSessionMs: Infinity}, {expiresAtMs: NaN}])
    assert.throws(() => new SafetyGate({permit: {...permit(), ...patch}}), /invalid-permit/);
});
test("factory admission requires the exact current non-expired ticket", () => {
  const c = clock(); const gate = new SafetyGate({clock: c, permit: permit()});
  const ticket = gate.beginOpen("only-camera", "viewer", "synthetic");
  gate.assertCurrentOpen(ticket, "only-camera", "viewer", "synthetic");
  assert.throws(() => gate.assertCurrentOpen({...ticket}, "only-camera", "viewer", "synthetic"), /ticket-not-current/);
  assert.throws(() => gate.assertCurrentOpen(ticket, "another", "viewer", "synthetic"), /camera-not-permitted/);
  assert.throws(() => gate.assertCurrentOpen(ticket, "only-camera", "recording", "synthetic"), /scope-mismatch/);
  c.time = 1000;
  assert.throws(() => gate.assertCurrentOpen(ticket, "only-camera", "viewer", "synthetic"), /ticket-expired/);
  gate.finishOpen(ticket, true);
  assert.throws(() => gate.assertCurrentOpen(ticket, "only-camera", "viewer", "synthetic"), /ticket-not-current/);
});

test('new-source hook runs once after basic guards and before counters, never on current ownership checks', () => {
  const c = clock(), seen: string[] = [];
  const gate = new SafetyGate({clock: c, permit: {...permit(), maxOpens: 1}, beforeOpen: purpose => {
    seen.push(purpose); assert.equal(gate.status().opens, 0); assert.equal(gate.status().sourceOwned, false);
    assert.throws(() => gate.beginOpen('only-camera', purpose, 'synthetic'), /source-already-owned/);
  }});
  assert.throws(() => gate.beginOpen('other-camera', 'viewer', 'synthetic'), /camera-not-permitted/);
  assert.throws(() => gate.beginOpen('only-camera', 'viewer', 'physical'), /physical-access-denied/);
  assert.deepEqual(seen, []);
  const ticket = gate.beginOpen('only-camera', 'viewer', 'synthetic');
  for (let index = 0; index < 5; index++) {
    gate.assertAllowed('only-camera', 'viewer', 'synthetic');
    gate.assertCurrentOpen(ticket, 'only-camera', 'viewer', 'synthetic');
  }
  assert.throws(() => gate.beginOpen('only-camera', 'viewer', 'synthetic'), /source-already-owned/);
  assert.deepEqual(seen, ['viewer']); gate.finishOpen(ticket, true);
  assert.throws(() => gate.beginOpen('only-camera', 'viewer', 'synthetic'), /open-budget-exhausted/);
  assert.deepEqual(seen, ['viewer']);
});

test('source admission failure leaves no global ticket or counter; callback cannot bypass a pause or expiry', () => {
  const denied = new SafetyGate({clock: clock(), permit: permit(), beforeOpen() {throw new Error('phase denied');}});
  for (let index = 0; index < 2; index++) assert.throws(() => denied.beginOpen('only-camera', 'viewer', 'synthetic'), /phase denied/);
  assert.equal(denied.status().opens, 0); assert.equal(denied.status().sourceOwned, false);
  const c = clock(), expired = new SafetyGate({clock: c, permit: permit(), beforeOpen() {c.time = 10000;}});
  assert.throws(() => expired.beginOpen('only-camera', 'viewer', 'synthetic'), /permit-expired/);
  assert.equal(expired.status().opens, 0);
  let stored = false;
  const paused = new SafetyGate({clock: clock(), permit: permit(), pauseStore: {read: () => stored, write() {}}, beforeOpen() {stored = true;}});
  assert.throws(() => paused.beginOpen('only-camera', 'viewer', 'synthetic'), /paused/);
  assert.equal(paused.status().opens, 0);
});

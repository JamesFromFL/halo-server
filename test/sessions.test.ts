import test from "node:test";
import assert from "node:assert/strict";
import {SafetyGate} from "../src/safety.ts";
import type {Clock, CameraPermit} from "../src/safety.ts";
import {SessionDirector} from "../src/sessions.ts";
import type {SourceFactory, SourceHandle, ConsumerRequest} from "../src/sessions.ts";

class FakeClock implements Clock {
  time = 0; next = 0; timers = new Map<number, {at: number; callback: () => void}>();
  now() { return this.time; }
  setTimeout(callback: () => void, ms: number) { const id = ++this.next; this.timers.set(id, {at: this.time + ms, callback}); return id; }
  clearTimeout(id: unknown) { this.timers.delete(id as number); }
  async advance(ms: number) {
    const end = this.time + ms;
    for (;;) {
      const entry = [...this.timers.entries()].filter(([, t]) => t.at <= end).sort((a, b) => a[1].at - b[1].at)[0];
      if (!entry) break;
      this.time = entry[1].at; this.timers.delete(entry[0]); entry[1].callback(); await flush();
    }
    this.time = end; await flush();
  }
}
async function flush() { for (let n = 0; n < 30; n++) await Promise.resolve(); }
function deferred<T>() { let resolve!: (v: T) => void; let reject!: (e: Error) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; }); return {promise, resolve, reject}; }
function fixture(patch: Partial<CameraPermit> = {}) {
  const clock = new FakeClock();
  const gate = new SafetyGate({clock, permit: {runId: "run", cameraId: "camera", expiresAtMs: 100000,
    hardMaxSessionMs: 5000, maxOpens: 10, totalCaptureMs: 20000, ...patch}});
  const handles: Array<SourceHandle & {closed: boolean; closes: number}> = [];
  let opens = 0;
  const provider: SourceFactory = {kind: "synthetic", async acquire() {
    opens++; const h = {closed: false, closes: 0, async close() { h.closes++; h.closed = true; }, proveClosed: () => h.closed};
    handles.push(h); return h;
  }, proveIdle: () => handles.every(h => h.closed)};
  const director = new SessionDirector({gate, provider, clock, cleanupTimeoutMs: 100, retryDelayMs: 10, circuitCooldownMs: 50});
  const request = (id: string, extra: Partial<ConsumerRequest> = {}) => director.request({id, cameraId: "camera", purpose: "viewer",
    expiresAtMs: clock.now() + 1000, policyAllowed: true, ...extra});
  return {clock, gate, provider, director, handles, request, get opens() { return opens; }};
}

test("24 hours idle and configuration-only state create zero source acquisitions", async () => {
  const f = fixture(); await f.clock.advance(24 * 60 * 60 * 1000);
  assert.equal(f.opens, 0); assert.equal(f.director.status().state, "idle");
  assert.equal("recordingActive" in f.director, false); await f.director.shutdown();
});
test("offline refuses physical provider before factory invocation", () => {
  const f = fixture(); f.provider.kind = "physical";
  assert.throws(() => f.request("x"), /physical-access-denied/); assert.equal(f.opens, 0);
});
test("event and viewer share one source; independent expiry preserves the other owner", async () => {
  const f = fixture(); const event = f.request("event", {purpose: "event", eventId: "motion-1", expiresAtMs: 20});
  const viewer = f.request("viewer"); assert.equal(await event.ready, await viewer.ready); assert.equal(f.opens, 1);
  await f.clock.advance(20); assert.equal(f.director.status().consumers, 1); assert.equal(f.handles[0].closed, false);
  await viewer.release(); assert.equal(f.handles[0].closes, 1); assert.equal(f.director.status().state, "idle");
});
test("actual recording request needs policy but does not need a Ring event ID", async () => {
  const f = fixture(); assert.throws(() => f.request("denied", {purpose: "recording", policyAllowed: false}), /policy-denied/);
  const recording = f.request("hds", {purpose: "recording"}); await recording.ready; await recording.release();
  assert.equal(f.opens, 1);
});
test("duplicate events cannot renew deadlines or reopen after expiry", async () => {
  const f = fixture(); const a = f.request("a", {purpose: "event", eventId: "motion", expiresAtMs: 10}); await a.ready;
  assert.throws(() => f.request("b", {purpose: "event", eventId: "motion", expiresAtMs: 500}), /duplicate-event/);
  await f.clock.advance(10); assert.equal(f.handles[0].closed, true);
  assert.throws(() => f.request("c", {purpose: "event", eventId: "motion"}), /duplicate-event/);
  assert.equal(f.opens, 1);
});
test("cancellation before acquisition microtask never invokes the factory", async () => {
  const f = fixture(); const owner = f.request("a"); await owner.release();
  await assert.rejects(owner.ready, /consumer-released/); assert.equal(f.opens, 0); assert.equal(f.gate.status().sourceOwned, false);
});
test("late acquisition after cancellation is closed before retirement succeeds", async () => {
  const f = fixture(); const pending = deferred<SourceHandle>(); let closed = false;
  f.provider.acquire = () => pending.promise;
  const owner = f.request("a"); await flush(); const retiring = owner.release();
  assert.throws(() => f.request("b"), /source-closing/);
  pending.resolve({async close() { closed = true; }, proveClosed: () => closed});
  await retiring; assert.equal(closed, true); assert.equal(f.gate.status().sourceOwned, false);
  await assert.rejects(owner.ready, /consumer-released/);
});
test("stuck acquire quarantines, then closes a late handle without reopening", async () => {
  const f = fixture(); const pending = deferred<SourceHandle>(); let closed = false;
  f.provider.acquire = () => pending.promise; const a = f.request("a"); await flush();
  const stopped = a.release(); const rejected = assert.rejects(stopped, /cleanup-timeout/);
  await f.clock.advance(100); await rejected; assert.equal(f.director.status().state, "cleanup-unproved");
  pending.resolve({async close() { closed = true; }, proveClosed: () => closed}); await flush();
  assert.equal(closed, true); assert.equal(f.gate.status().sourceOwned, false);
  assert.throws(() => f.request("b"), /cleanup-unproved/);
});
test("acquisition retries require idle proof and backoff, then circuit stays closed to automatic retries", async () => {
  const f = fixture(); let attempts = 0;
  f.provider.acquire = async () => { attempts++; throw new Error("synthetic failure"); };
  const owner = f.request("a"); await flush(); assert.equal(attempts, 1);
  await f.clock.advance(9); assert.equal(attempts, 1); await f.clock.advance(1); assert.equal(attempts, 2);
  await assert.rejects(owner.ready, /source-start-failed/); assert.equal(f.director.status().state, "circuit-open");
  assert.throws(() => f.request("b"), /circuit-open/);
  await f.clock.advance(1000); assert.equal(attempts, 2); assert.equal(f.director.status().sourceOwned, false);
});
test("failed acquisition with unproved cleanup never retries", async () => {
  const f = fixture(); let attempts = 0;
  f.provider.acquire = async () => { attempts++; throw new Error(); }; f.provider.proveIdle = () => false;
  const owner = f.request("a"); await assert.rejects(owner.ready, /cleanup-unproved/);
  await f.clock.advance(1000); assert.equal(attempts, 1); assert.equal(f.gate.status().sourceOwned, true);
});
test("unexpected source end latches cooldown before owner callbacks and never automatically reopens", async () => {
  const f = fixture(); const ended = new AbortController(), acquire = f.provider.acquire;
  let first = true;
  f.provider.acquire = async request => {
    const handle = await acquire(request);
    if (!first) return handle;
    first = false; return {...handle, ended: ended.signal};
  };
  const owner = f.request('one'); await owner.ready; let deniedDuringAbort = false;
  owner.signal.addEventListener('abort', () => {
    assert.throws(() => f.request('from-abort-callback'), /circuit-open/); deniedDuringAbort = true;
  });
  ended.abort(); await flush();
  assert.equal(deniedDuringAbort, true); assert.equal(f.handles[0].closed, true);
  assert.equal(f.director.status().state, 'circuit-open'); assert.equal(f.director.status().circuitUntilMs, 50);
  await f.clock.advance(49); assert.throws(() => f.request('too-soon'), /circuit-open/); assert.equal(f.opens, 1);
  await f.clock.advance(1); assert.equal(f.director.status().state, 'idle'); assert.equal(f.opens, 1, 'expiry never schedules acquisition');
  const replacement = f.request('fresh-demand'); await replacement.ready; assert.equal(f.opens, 2);
  await replacement.release(); await f.director.shutdown();
});
test("ordinary owner release and its resulting source end do not impose failure cooldown", async () => {
  const f = fixture(), acquire = f.provider.acquire;
  f.provider.acquire = async request => {
    const handle = await acquire(request), ended = new AbortController();
    return {...handle, ended: ended.signal, async close() {await handle.close(); ended.abort();}};
  };
  const owner = f.request('normal-one'); await owner.ready; await owner.release(); await flush();
  assert.equal(f.director.status().state, 'idle'); assert.equal(f.director.status().circuitUntilMs, 0);
  const next = f.request('normal-two'); await next.ready; assert.equal(f.opens, 2); await next.release(); await f.director.shutdown();
});
test("hard maximum is measured from the first attempt including backoff", async () => {
  const f = fixture({hardMaxSessionMs: 15}); const original = f.provider.acquire; let attempts = 0;
  f.provider.acquire = async req => { if (++attempts === 1) throw new Error(); return original(req); };
  const owner = f.request("a"); await flush(); await f.clock.advance(10); await owner.ready;
  await f.clock.advance(5); assert.equal(f.handles[0].closed, true); assert.equal(f.director.status().consumers, 0);
});
test("permit expiry cancels an opening source and closes its eventual result", async () => {
  const f = fixture({expiresAtMs: 10}); const pending = deferred<SourceHandle>(); let closed = false;
  f.provider.acquire = () => pending.promise; const owner = f.request("a"); await flush(); await f.clock.advance(10);
  await assert.rejects(owner.ready, /consumer-expired|source-budget-expired/);
  pending.resolve({async close() { closed = true; }, proveClosed: () => closed}); await flush(); assert.equal(closed, true);
});
test("unproved close quarantines and never admits replacement", async () => {
  const f = fixture(); f.provider.acquire = async () => ({async close() {}, proveClosed: () => false});
  const owner = f.request("a"); await owner.ready; await assert.rejects(owner.release(), /closure-not-proved/);
  assert.equal(f.director.status().state, "cleanup-unproved"); assert.equal(f.gate.status().sourceOwned, true);
  assert.throws(() => f.request("b"), /cleanup-unproved/);
});
test("pause and repeated shutdown close once and never auto-resume", async () => {
  const f = fixture(); const owner = f.request("a"); await owner.ready;
  await Promise.all([f.director.pause(), f.director.shutdown(), owner.release()]);
  await f.director.shutdown(); assert.equal(f.handles[0].closes, 1);
  assert.equal(f.gate.status().paused, true); assert.throws(() => f.request("b"), /closed/);
});

test("audit records bounded ownership correlation and elapsed source lifetime without camera identifiers", async () => {
  const f = fixture(); const rows: import("../src/sessions.ts").AuditEvent[] = [];
  const director = new SessionDirector({gate: f.gate, provider: f.provider, clock: f.clock, audit: row => rows.push(row)});
  const owner = director.request({id: "test-owner", cameraId: "camera", purpose: "viewer", policyAllowed: true, expiresAtMs: 100});
  await owner.ready; await f.clock.advance(20); await owner.release();
  const admitted = rows.find(row => row.code === "consumer-admitted")!;
  assert.equal(admitted.ownerId, "test-owner"); assert.equal(admitted.purpose, "viewer"); assert.equal(admitted.deadlineMs, 100);
  const opening = rows.find(row => row.code === "source-opening")!;
  const closed = rows.find(row => row.code === "source-closed")!;
  assert.equal(opening.ticketId, 1); assert.equal(closed.ticketId, opening.ticketId); assert.equal(closed.durationMs, 20);
  assert.ok(rows.every(row => !("cameraId" in row) && !("payload" in row)));
  await director.shutdown(); await f.director.shutdown();
});

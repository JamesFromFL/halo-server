import test from "node:test";
import assert from "node:assert/strict";
import {ReplaySubject, Subject} from "rxjs";
import {RingSourceFactory} from "../src/ring-source.ts";
import type {RingMediaSession, RingSourceOptions, SelectedRingCamera} from "../src/ring-source.ts";
import {SafetyGate} from "../src/safety.ts";
import type {CameraPermit, Clock} from "../src/safety.ts";
import {SessionDirector} from "../src/sessions.ts";
import type {SourceFactory} from "../src/sessions.ts";

type Request = Parameters<SourceFactory["acquire"]>[0];
class ManualClock implements Clock {
  time = 0; next = 0; timers = new Map<number, {at: number; callback: () => void}>();
  now = () => this.time;
  setTimeout = (callback: () => void, delayMs: number) => {
    const id = ++this.next; this.timers.set(id, {at: this.time + delayMs, callback}); return id;
  };
  clearTimeout = (id: unknown) => { this.timers.delete(id as number); };
  async advance(ms: number) {
    const end = this.time + ms;
    for (;;) {
      const next = [...this.timers].filter(([, timer]) => timer.at <= end).sort((a, b) => a[1].at - b[1].at)[0];
      if (!next) break;
      this.time = next[1].at; this.timers.delete(next[0]); next[1].callback(); await flush();
    }
    this.time = end; await flush();
  }
}
async function flush() { for (let n = 0; n < 40; n++) await Promise.resolve(); }
function deferred<T>() {
  let resolve!: (value: T) => void; let reject!: (error: Error) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return {promise, resolve, reject};
}
function fakeSession() {
  let stops = 0; let transportsClosed = false;
  const session: RingMediaSession = {
    onCallEnded: new ReplaySubject<void>(1), onAudioRtp: new Subject(), onVideoRtp: new Subject(),
    isUsingOpus: Promise.resolve(true), requestKeyFrame() {}, sendAudioPacket() {},
    stop() { stops++; session.onCallEnded.next(); transportsClosed = true; },
  };
  return {session, get stops() { return stops; }, get transportsClosed() { return transportsClosed; }};
}
function fixture(options: {
  witness?: RingSourceOptions["proveTransportClosed"] | null;
  permit?: Partial<CameraPermit>; mode?: "offline" | "approved-physical";
} = {}) {
  const clock = new ManualClock();
  const gate = new SafetyGate({clock, mode: options.mode ?? "approved-physical", permit: {
    runId: "fake-run", cameraId: "101", expiresAtMs: 10_000, hardMaxSessionMs: 1000,
    maxOpens: 4, totalCaptureMs: 4000, ...options.permit,
  }});
  const fake = fakeSession(); let starts = 0;
  const camera: SelectedRingCamera = {id: 101, async startLiveCall() { starts++; return fake.session; }};
  const factory = new RingSourceFactory({gate, camera, cleanupTimeoutMs: 100,
    ...(options.witness === null ? {} : {proveTransportClosed: options.witness ?? (() => fake.transportsClosed)})});
  const abort = new AbortController();
  const request = (): Request => ({runId: "fake-run", cameraId: "101", purpose: "viewer", signal: abort.signal,
    ticket: gate.beginOpen("101", "viewer", options.mode === "offline" ? "synthetic" : "physical")});
  const director = new SessionDirector({gate, provider: factory, cleanupTimeoutMs: 200, retryDelayMs: 10});
  const view = (id = "viewer") => director.request({id, cameraId: "101", purpose: "viewer", policyAllowed: true, expiresAtMs: 900});
  return {clock, gate, camera, fake, factory, abort, request, director, view, get starts() { return starts; }};
}

test("construction and idle time never start the selected camera", async () => {
  const f = fixture(); await f.clock.advance(24 * 60 * 60 * 1000);
  assert.equal(f.starts, 0); assert.equal(f.factory.proveIdle(), true);
  await f.director.shutdown();
});
test("offline mode rejects physical setup even with an authentic synthetic ticket", async () => {
  const f = fixture({mode: "offline"});
  await assert.rejects(f.factory.acquire(f.request()), /source-ticket-scope-mismatch/);
  assert.throws(() => f.view(), /physical-access-denied/);
  assert.equal(f.starts, 0); assert.equal(f.factory.proveIdle(), true);
});
test("wrong run, camera, cloned ticket, gate and expired permit fail before SDK invocation", async () => {
  for (const kind of ["run", "camera", "clone", "foreign", "expired", "aborted", "paused", "selected-mutated"] as const) {
    const f = fixture(); const request = f.request();
    if (kind === "run") request.runId = "other-run";
    if (kind === "camera") request.cameraId = "102";
    if (kind === "clone") request.ticket = {...request.ticket};
    if (kind === "foreign") request.ticket = fixture().request().ticket;
    if (kind === "expired") await f.clock.advance(10_000);
    if (kind === "aborted") f.abort.abort();
    if (kind === "paused") await f.gate.pause();
    if (kind === "selected-mutated") Object.assign(f.camera, {id: 102});
    await assert.rejects(f.factory.acquire(request), /SafetyError/, kind);
    assert.equal(f.starts, 0, kind); assert.equal(f.factory.proveIdle(), true, kind);
  }
});
test("retired old ticket cannot invoke a new session after a replacement ticket exists", async () => {
  const f = fixture(); const old = f.request(); f.gate.finishOpen(old.ticket, true);
  f.gate.beginOpen("101", "viewer", "physical");
  await assert.rejects(f.factory.acquire(old), /source-ticket-not-current/); assert.equal(f.starts, 0);
});
test("missing closure witness quarantines before any SDK invocation", async () => {
  const f = fixture({witness: null}); const owner = f.view();
  await assert.rejects(owner.ready, /cleanup-unproved/);
  assert.equal(f.starts, 0); assert.equal(f.factory.proveIdle(), false);
  assert.equal(f.gate.status().sourceOwned, true);
  assert.throws(() => f.view("replacement"), /cleanup-unproved/);
});
test("valid acquisition exposes the public media session and closes exactly once", async () => {
  const f = fixture(); const request = f.request(); const handle = await f.factory.acquire(request);
  assert.equal(f.starts, 1); assert.equal(handle.session, f.fake.session);
  assert.equal(handle.session.onAudioRtp, f.fake.session.onAudioRtp);
  assert.equal(handle.session.onVideoRtp, f.fake.session.onVideoRtp);
  assert.equal(await handle.session.isUsingOpus, true);
  assert.equal(handle.proveClosed(), false); assert.equal(f.factory.proveIdle(), false);
  await Promise.all([handle.close(), handle.close()]);
  assert.equal(f.fake.stops, 1); assert.equal(handle.proveClosed(), true); assert.equal(f.factory.proveIdle(), true);
  // Only the director/gate owner may retire the ticket; the factory never self-grants a replacement.
  assert.equal(f.gate.status().sourceOwned, true); f.gate.finishOpen(request.ticket, true);
  assert.equal(f.clock.timers.size, 0);
});
test("onCallEnded before transport cleanup does not satisfy closure until independent witness resolves", async () => {
  const witness = deferred<boolean>(); const f = fixture({witness: () => witness.promise});
  const handle = await f.factory.acquire(f.request()); const closing = handle.close(); await flush();
  assert.equal(f.fake.stops, 1); assert.equal(handle.proveClosed(), false); assert.equal(f.factory.proveIdle(), false);
  witness.resolve(true); await closing;
  assert.equal(handle.proveClosed(), true); assert.equal(f.factory.proveIdle(), true);
});
test("SDK end event alone, false witness and thrown witness all keep the director quarantined", async () => {
  for (const witness of [() => false, () => { throw new Error("synthetic witness failure"); }]) {
    const f = fixture({witness}); const owner = f.view(); const handle = await owner.ready;
    await assert.rejects(owner.release(), /ring-closure-unproved/);
    assert.equal(handle.proveClosed(), false); assert.equal(f.factory.proveIdle(), false);
    assert.equal(f.gate.status().sourceOwned, true); assert.equal(f.director.status().state, "cleanup-unproved");
    await f.clock.advance(1000); assert.equal(f.starts, 1);
    assert.throws(() => f.view("replacement"), /cleanup-unproved/);
  }
});
test("stop return without an ended event times out, even when independent witness would claim true", async () => {
  const f = fixture({witness: () => true}); f.fake.session.stop = () => {};
  const owner = f.view(); const handle = await owner.ready;
  const rejected = assert.rejects(owner.release(), /ring-closure-unproved/);
  await f.clock.advance(100); await rejected;
  assert.equal(handle.proveClosed(), false); assert.equal(f.director.status().state, "cleanup-unproved");
});
test("stop throwing after emitting ended does not prove cleanup", async () => {
  const f = fixture({witness: () => true});
  f.fake.session.stop = () => { f.fake.session.onCallEnded.next(); throw new Error("synthetic stop failure"); };
  const handle = await f.factory.acquire(f.request());
  await assert.rejects(handle.close(), /ring-closure-unproved/);
  assert.equal(handle.proveClosed(), false); assert.equal(f.factory.proveIdle(), false);
});
test("lifecycle error or completion without ended cannot prove cleanup", async () => {
  for (const error of [false, true]) {
    const f = fixture({witness: () => true});
    f.fake.session.stop = () => { if (error) f.fake.session.onCallEnded.error(new Error("synthetic lifecycle"));
      else f.fake.session.onCallEnded.complete(); };
    const handle = await f.factory.acquire(f.request());
    await assert.rejects(handle.close(), /ring-closure-unproved/); assert.equal(handle.proveClosed(), false);
  }
});
test("late witness success after cleanup timeout cannot rehabilitate a quarantined handle", async () => {
  const witness = deferred<boolean>(); const f = fixture({witness: () => witness.promise});
  const owner = f.view(); const handle = await owner.ready;
  const rejected = assert.rejects(owner.release(), /ring-closure-unproved/);
  await f.clock.advance(100); await rejected;
  witness.resolve(true); await flush();
  assert.equal(handle.proveClosed(), false); assert.equal(f.factory.proveIdle(), false);
  assert.equal(f.director.status().state, "cleanup-unproved");
});
test("canceled pending acquisition closes a late SDK session before acknowledging retirement", async () => {
  const f = fixture(); const pending = deferred<RingMediaSession>();
  let starts = 0; f.camera.startLiveCall = () => { starts++; return pending.promise; };
  const owner = f.view(); await flush(); const released = owner.release();
  assert.equal(starts, 1); assert.equal(f.factory.proveIdle(), false);
  pending.resolve(f.fake.session); await released;
  await assert.rejects(owner.ready, /consumer-released/);
  assert.equal(f.fake.stops, 1); assert.equal(f.factory.proveIdle(), true);
  assert.equal(f.gate.status().sourceOwned, false); assert.equal(f.director.status().state, "idle");
});
test("stuck pending setup quarantines; eventual result is still stopped but never permits a retry", async () => {
  const f = fixture(); const pending = deferred<RingMediaSession>(); let starts = 0;
  f.camera.startLiveCall = () => { starts++; return pending.promise; };
  const owner = f.view(); await flush(); const rejected = assert.rejects(owner.release(), /cleanup-timeout/);
  await f.clock.advance(200); await rejected;
  assert.equal(f.director.status().state, "cleanup-unproved");
  pending.resolve(f.fake.session); await flush();
  assert.equal(f.fake.stops, 1); assert.equal(f.factory.proveIdle(), false);
  assert.equal(f.gate.status().sourceOwned, true); // no affirmative idle proof after the timed-out unknown setup
  assert.throws(() => f.view("replacement"), /cleanup-unproved/); assert.equal(starts, 1);
});
test("SDK setup rejection remains unproved and cannot be retried", async () => {
  const f = fixture(); let starts = 0;
  f.camera.startLiveCall = async () => { starts++; throw new Error("synthetic setup failure"); };
  const owner = f.view(); await assert.rejects(owner.ready, /cleanup-unproved/);
  await f.clock.advance(1000);
  assert.equal(starts, 1); assert.equal(f.factory.proveIdle(), false); assert.equal(f.gate.status().sourceOwned, true);
});
test("direct abort, pause and ticket deadline close an active session once without relying on a director", async () => {
  for (const reason of ["abort", "pause", "deadline"] as const) {
    const f = fixture(); const handle = await f.factory.acquire(f.request());
    if (reason === "abort") f.abort.abort();
    if (reason === "pause") await f.gate.pause();
    if (reason === "deadline") await f.clock.advance(1000);
    await flush(); await handle.close();
    assert.equal(f.fake.stops, 1, reason); assert.equal(handle.proveClosed(), true, reason);
    assert.equal(f.clock.timers.size, 0, reason);
  }
});
test("a session that already ended before acquisition resolution is retired and never returned", async () => {
  const f = fixture(); f.fake.session.onCallEnded.next();
  await assert.rejects(f.factory.acquire(f.request()), /ring-acquisition-canceled/);
  assert.equal(f.fake.stops, 1); assert.equal(f.factory.proveIdle(), true);
});
test("duplicate factory acquisition refuses a second SDK invocation for the same ticket", async () => {
  const f = fixture(); const request = f.request(); const handle = await f.factory.acquire(request);
  await assert.rejects(f.factory.acquire(request), /ring-source-already-owned/);
  assert.equal(f.starts, 1); await handle.close();
});

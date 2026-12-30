import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { test } from "node:test";
import { EventedHTTPServer, HAPServer, type Accessory, type HAPConnection } from "@homebridge/hap-nodejs";
import { ConnectionTiming } from "../src/connection-timing.js";

const unknown = {accept_age_ms: -1, first_request_age_ms: -1, auth_age_ms: -1,
  prior_request_age_ms: -1, setup_request_age_ms: -1, burst_age_ms: -1};
const writer = () => new EventEmitter() as HAPConnection;
const facade = (bus: EventedHTTPServer) => ({_server: {httpServer: bus}} as unknown as Accessory);
// Trap accidental reads without constructing requests or using a network listener.
const opaque = new Proxy({}, {get() { throw new Error("unexpected payload access"); }}) as never;
const request = (bus: EventedHTTPServer, connection: HAPConnection) => bus.emit("request", connection, opaque, opaque);

test("the pinned HAP server exposes the observer events and retains its own listeners", () => {
  const server = new HAPServer({} as never);
  const bus = Reflect.get(server, "httpServer");
  assert.ok(bus instanceof EventedHTTPServer);
  const original = bus.listeners("request");
  const timing = new ConnectionTiming(() => 100);
  const accessory = {_server: server} as Accessory;
  timing.listen(accessory);
  timing.listen(accessory);
  assert.equal(bus.listenerCount("connection-opened"), 1);
  assert.deepEqual(bus.listeners("request").slice(1), original);
  timing.close();
  timing.close();
  assert.deepEqual(bus.listeners("request"), original);
  assert.equal(bus.listenerCount("connection-opened"), 0);
});

test("preparation snapshots separate request, verification and burst ages on a reused writer", () => {
  let now = 0;
  const timing = new ConnectionTiming(() => now);
  const bus = new EventedHTTPServer(), a = writer(), b = writer();
  let atDispatch = unknown;
  bus.on("request", connection => { atDispatch = timing.snapshot(connection, now); });
  timing.listen(facade(bus));
  bus.emit("connection-opened", a);
  now = 12;
  request(bus, a);
  assert.deepEqual(atDispatch, {...unknown, accept_age_ms: 12, first_request_age_ms: 0,
    setup_request_age_ms: 0, burst_age_ms: 0});
  now = 21;
  a.emit("authenticated", opaque);
  assert.equal(a.listenerCount("authenticated"), 0);
  now = 31;
  bus.emit("connection-opened", b);
  request(bus, b);
  now = 1012;
  request(bus, a);
  const first = timing.snapshot(a, 1015);
  assert.deepEqual(first, {accept_age_ms: 1015, first_request_age_ms: 1003, auth_age_ms: 994,
    prior_request_age_ms: 1003, setup_request_age_ms: 3, burst_age_ms: 1003});
  timing.listen(facade(bus));
  now = 2013;
  request(bus, a);
  assert.deepEqual(atDispatch, {accept_age_ms: 2013, first_request_age_ms: 2001, auth_age_ms: 1992,
    prior_request_age_ms: 1001, setup_request_age_ms: 0, burst_age_ms: 0});
  assert.equal(first.setup_request_age_ms, 3);
  assert.equal(timing.snapshot(b, now).auth_age_ms, -1);
  bus.emit("connection-closed", b);
  assert.deepEqual(timing.snapshot(b, now), unknown);
  assert.equal(b.listenerCount("authenticated"), 0);
  timing.close();
});

test("unknown and invalid clocks stay unavailable while older observations saturate at one day", () => {
  let now = 0;
  const timing = new ConnectionTiming(() => {
    if (now < 0) throw new Error("clock unavailable");
    return now;
  });
  const bus = new EventedHTTPServer(), a = writer();
  timing.listen(facade(bus));
  request(bus, a);
  assert.deepEqual(timing.snapshot(a, 5), unknown);
  bus.emit("connection-opened", a);
  now = -1;
  request(bus, a);
  now = NaN;
  a.emit("authenticated", opaque);
  now = 90_000_000;
  request(bus, a);
  assert.deepEqual(timing.snapshot(a, now), {...unknown, accept_age_ms: 86_400_000,
    setup_request_age_ms: 0, burst_age_ms: 0});
  assert.deepEqual(timing.snapshot(a, 100), {...unknown, accept_age_ms: 100});
  assert.deepEqual(timing.snapshot(a, NaN), unknown);
  timing.close();
});

test("replacing or losing the transport drops stale history and pending observation callbacks", () => {
  const timing = new ConnectionTiming(() => 5);
  const first = new EventedHTTPServer(), next = new EventedHTTPServer(), a = writer();
  const original = () => {};
  a.on("authenticated", original);
  timing.listen(facade(first));
  first.emit("connection-opened", a);
  assert.equal(a.listenerCount("authenticated"), 2);
  timing.listen(facade(next));
  assert.deepEqual(a.listeners("authenticated"), [original]);
  assert.deepEqual(first.eventNames(), []);
  assert.deepEqual(timing.snapshot(a, 10), unknown);
  next.emit("connection-opened", a);
  const unavailable = Object.defineProperty({}, "_server", {get() {throw new Error("unavailable");}});
  timing.listen(unavailable as Accessory);
  assert.deepEqual(next.eventNames(), []);
  assert.deepEqual(a.listeners("authenticated"), [original]);
  timing.listen({} as Accessory);
  assert.deepEqual(timing.snapshot(a, 10), unknown);
  timing.close();
});

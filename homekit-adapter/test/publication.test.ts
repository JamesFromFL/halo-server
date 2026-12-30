import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { Server } from "node:net";
import { test } from "node:test";
import { Categories, EventedHTTPServer, type Bridge, type PublishInfo } from "@homebridge/hap-nodejs";
import { hapPublisher } from "../src/accessories.js";
import type { CameraAccessory } from "../src/camera.js";
import { deviceHapPublisher } from "../src/device-bridge.js";
import type { PairingStore } from "../src/storage.js";

const store = {initialize() {}, pincode: () => "111-22-333"} as unknown as PairingStore;

// As in Ciao, identical responder options serialize the entire probe sequence.
class CiaoAdvertiser extends EventEmitter {
  readonly queue: string;
  retired = false;
  constructor(_info: object, options = {}) {
    super();
    this.queue = JSON.stringify(options);
  }
  async destroy() { this.retired = true; this.removeAllListeners(); }
}

// HAP starts listening synchronously and gets a bind result on a later tick.
// No network operation, discovery, pairing store or child process in this fixture.
function fixture(index: number, failures: string[] = []) {
  const username = "02:00:00:00:00:0" + index;
  const identity = {username, doorbell: index === 1};
  const tcp = new Server(), ports: number[] = [];
  const httpServer = Object.assign(new EventedHTTPServer(), {tcpServer: tcp});
  Object.assign(tcp, {listen(port: number) {
    ports.push(port);
    const code = failures.shift();
    queueMicrotask(() => {
      if (code) tcp.emit("error", Object.assign(new Error("synthetic"), {code}));
      else tcp.emit("listening");
    });
    return tcp;
  }});
  // Prevent an unhandled error on the pre-fix publisher.
  tcp.on("error", () => {});
  const accessory = {
    displayName: "Synthetic " + index,
    _server: {httpServer},
    _accessoryInfo: {username},
    _advertiser: new CiaoAdvertiser({username}),
    async publish(options: PublishInfo, insecure: boolean) {
      assert.equal(insecure, false);
      assert.equal(options.username, username);
      if (options.addIdentifyingMaterial) this.displayName += " ABCD";
      assert.equal(options.category, index === 0 ? Categories.BRIDGE :
        identity.doorbell ? Categories.VIDEO_DOORBELL : Categories.IP_CAMERA);
      this._advertiser.on("updated-name", name => { this.displayName = name; });
      tcp.listen(options.port!);
    },
    async unpublish() { await this._advertiser.destroy(); },
  };
  return {accessory, identity, ports, tcp, camera: {accessory, identity} as unknown as CameraAccessory};
}

async function publish(index: number, failures: string[] = []) {
  const row = fixture(index, failures);
  if (index === 0) {
    await deviceHapPublisher(store).publish(row.accessory as unknown as Bridge,
      {username: row.identity.username, name: row.accessory.displayName, accessory_uuid: ""});
  } else {
    await hapPublisher(store).publish(row.camera);
  }
  return row;
}

test("HAP camera and devices bridge ports survive a fresh publisher and preserve accessory identity", async () => {
  const seen = new Set<number>();
  for (const index of [0, 1, 2]) {
    const {ports} = await publish(index);
    assert.equal(ports.length, 1);
    assert.ok(ports[0]! >= 1024 && ports[0]! < 32768);
    assert.deepEqual((await publish(index)).ports, ports);
    seen.add(ports[0]!);
  }
  assert.equal(seen.size, 3);
});

test("a bind race retries the actual HAP socket on both adapters, then detaches the handler", async () => {
  for (const index of [0, 1]) {
    const {ports, tcp} = await publish(index, ["EADDRINUSE"]);
    assert.equal(ports.length, 2);
    assert.notEqual(ports[0], ports[1]);
    assert.deepEqual((await publish(index, ["EADDRINUSE"])).ports, ports);
    assert.equal(tcp.listenerCount("error"), 1);
    assert.equal(tcp.listenerCount("listening"), 0);
    await assert.rejects(publish(index, ["EMFILE"]), {code: "EMFILE"});
    await assert.rejects(publish(index, Array(10).fill("EADDRINUSE")), {code: "EADDRINUSE"});
  }
});

test("eight HAP cameras probe in parallel, retain HAP name updates and retire independently", async () => {
  const publisher = hapPublisher(store), rows = Array.from({length: 8}, (_, n) => fixture(n + 1));
  for (const row of rows) await publisher.publish(row.camera);
  assert.equal(new Set(rows.map(row => row.accessory._advertiser.queue)).size, rows.length);
  await publisher.unpublish(rows[0]!.camera);
  for (const {accessory, camera} of rows.slice(1)) {
    assert.equal(accessory._advertiser.retired, false);
    accessory._advertiser.emit("updated-name", "Updated");
    assert.equal(accessory.displayName, "Updated");
    await publisher.unpublish(camera);
    assert.equal(accessory._advertiser.retired, true);
  }
});

test("local hostname collisions are distinguished without overflowing HAP's UTF-8 name limit", async () => {
  const publisher = hapPublisher(store), first = fixture(1), second = fixture(2);
  first.accessory.displayName = "A " + "é".repeat(30);
  second.accessory.displayName = "A." + "é".repeat(30);
  await publisher.publish(first.camera);
  await publisher.publish(second.camera);
  assert.equal(first.accessory.displayName, "A " + "é".repeat(30));
  assert.match(second.accessory.displayName, /^A\.é+ ABCD$/);
  assert.ok(Buffer.byteLength(second.accessory.displayName) <= 63);
  await publisher.unpublish(first.camera);
  await publisher.unpublish(second.camera);
});

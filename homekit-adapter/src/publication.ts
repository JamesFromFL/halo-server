import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import { Server } from "node:net";
import { Categories, EventedHTTPServer, type Accessory } from "@homebridge/hap-nodejs";

// The HAP username belongs to the durable accessory, unlike its display name,
// inventory position or process. Stay below Linux's usual ephemeral range.
function preferredPorts(username: string, category: Categories): number[] {
  const hash = createHash("sha256").update(username.toUpperCase()).digest();
  const [base, range] = category === Categories.BRIDGE ? [12288, 4096] : [16384, 16384];
  return [...new Set([0, 2, 4].map(i => base + hash.readUInt16BE(i) % range)), 0];
}

// HAP 2.3.0-halo.2 exposes LISTENING but no bind error event. It creates the
// TCP server synchronously for Ciao, before Node can emit EADDRINUSE. Retry
// that same server so there is no probe/close/rebind race or second pairing
// store load. HAP's original listening callback advertises the actual port.
function awaitBind(server: Server, ports: number[]): Promise<void> {
  return new Promise((resolve, reject) => {
    let attempt = 0;
    const clear = () => {
      server.off("error", failed);
      server.off("listening", ready);
    };
    const ready = () => {
      clear();
      if (attempt) process.stderr.write("Halo HAP: port-fallback\n");
      resolve();
    };
    const failed = (error: NodeJS.ErrnoException) => {
      const next = ports[++attempt];
      if (next !== undefined && (error.code === "EADDRINUSE" || error.code === "EACCES")) {
        try { server.listen(next); return; }
        catch (cause) { clear(); reject(cause); return; }
      }
      clear();
      reject(error);
    };
    server.once("listening", ready);
    server.on("error", failed);
  });
}

// The pinned Ciao 1.4 responder keys instances by serialized options and
// queues probes on each instance. Give each extra camera its own responder
// before HAP starts discovery. Keep HAP's advertiser, TXT/config updates,
// conflict handling and genuine ADVERTISED event. No global library patches.
async function independentProbe(accessory: Accessory, slot: number): Promise<void> {
  const current = accessory._advertiser;
  if (!(current instanceof EventEmitter) || current.constructor.name !== "CiaoAdvertiser" ||
      !accessory._accessoryInfo) throw new Error("hap-advertiser-unavailable");
  // The HAP root does not export CiaoAdvertiser. Reuse its own constructor
  // rather than importing private library paths or replacing the mDNS backend.
  const Ciao = current.constructor as new (
    info: NonNullable<Accessory["_accessoryInfo"]>, options: {haloResponder: number}
  ) => NonNullable<Accessory["_advertiser"]>;
  const replacement = new Ciao(accessory._accessoryInfo, {haloResponder: slot});
  for (const listener of current.listeners("updated-name")) {
    replacement.on("updated-name", listener as (name: string) => void);
  }
  accessory._advertiser = replacement;
  await current.destroy();
}

export class HapPublication {
  private primary: Accessory | undefined;
  private slot = 0;
  private readonly active = new Set<Accessory>();

  async publish(accessory: Accessory, username: string, pincode: string, category: Categories) {
    const ports = preferredPorts(username, category);
    // Simultaneous local probes cannot see each other on every interface.
    // Let HAP distinguish duplicate names without renaming unique accessories.
    const key = (item: Accessory) => item.displayName.toLowerCase().replace(/[ .]/g, "-");
    const duplicate = [...this.active].some(item => key(item) === key(accessory));
    if (duplicate) {
      // HAP appends a space and four ASCII characters. Leave room in one
      // 63-byte DNS label without splitting a multibyte character.
      const name = Array.from(accessory.displayName);
      while (Buffer.byteLength(name.join("")) > 58) name.pop();
      accessory.displayName = name.join("").trimEnd();
    }
    this.active.add(accessory);
    const published = accessory.publish({username, pincode, category, port: ports[0]!,
      addIdentifyingMaterial: duplicate}, false);
    const http = accessory._server && Reflect.get(accessory._server, "httpServer");
    const server = http instanceof EventedHTTPServer && Reflect.get(http, "tcpServer");
    if (!(server instanceof Server)) {
      await published; // Preserve any storage or validation failure from publish.
      throw new Error("hap-listener-unavailable");
    }
    const listening = awaitBind(server, ports);
    const detached = this.primary ? independentProbe(accessory, ++this.slot) : undefined;
    this.primary ??= accessory;
    await Promise.all([published, listening, detached]);
  }

  async unpublish(accessory: Accessory) {
    await accessory.unpublish();
    this.active.delete(accessory);
    if (accessory === this.primary) this.primary = undefined;
  }
}

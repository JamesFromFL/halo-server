import type { IncomingMessage, ServerResponse } from "node:http";
import { Characteristic, type Accessory, type CharacteristicChange, type Service } from "@homebridge/hap-nodejs";
import { ConnectionTiming } from "./connection-timing.js";

type Connection = NonNullable<CharacteristicChange["originator"]>;
type PreSetup = ReturnType<ConnectionTiming["snapshot"]>;
type Setup = {begin: number; status: number; subscribed: number; connection: Connection; preSetup: PreSetup};
function now(): number {
  try { return Number(process.hrtime.bigint() / 1_000_000n); } catch { return -1; }
}
const offset = (start: number, time: number) =>
  Number.isSafeInteger(time) && time >= start && time - start <= 60_000 ? time - start : -1;
const normalized = (address: string) => address.replace(/^::ffff:(?=\d+\.)/i, "").toLowerCase();

/** One per prepared stream. Only fixed numeric offsets cross the process boundary. */
export class Negotiation {
  readonly prepare = now();
  policy = -1;
  reply = -1;
  ready = -1;
  setup = -1;
  status = -1;
  read = -1;
  readDone = -1;
  selected = -1;
  start = -1;
  subscribed = -1;
  sameConnection = -1;
  samePeer = -1;
  samePreviousConnection = -1;
  connectionSeen = -1;
  preSetup: PreSetup | undefined;

  mark(phase: "policy" | "reply" | "ready" | "start"): void {
    this[phase] = now();
  }

  snapshot() {
    if (this.setup < 0 || this.start < this.setup) return undefined;
    const sent = now();
    if (!Number.isSafeInteger(sent) || sent < 0) return undefined;
    const at = (value: number) => offset(this.setup, value);
    return {
      sent_ms: sent, prepare_ms: at(this.prepare), policy_ms: at(this.policy), reply_ms: at(this.reply),
      ready_ms: at(this.ready), read_ms: at(this.read), read_done_ms: at(this.readDone),
      selected_ms: at(this.selected), start_ms: at(this.start), dispatch_ms: at(sent),
      status_ms: at(this.status), subscribed: this.subscribed,
      same_peer: this.samePeer, same_connection: this.sameConnection,
      same_previous_connection: this.samePreviousConnection, connection_seen: this.connectionSeen,
      ...(this.preSetup && {pre_setup: this.preSetup}),
    };
  }
}

/**
 * Observe public characteristic events on each stream slot. The pinned HAP
 * implementation changes StreamingStatus synchronously on accepting SETUP,
 * then emits the successful endpoint write inside the delegate's callback.
 * Never inspect TLVs or take over a callback. An unrecognized sequence leaves
 * the optional measurements absent. The timing record carries no addresses or identifiers.
 */
export class NegotiationObserver {
  readonly connections = new ConnectionTiming(now);
  private answering: {timing: Negotiation; target: string} | undefined;
  private readonly cleanups: (() => void)[] = [];
  // Shared by both slots of this camera. Never keep a socket alive or assign a viewer ID.
  private previousStart: WeakRef<Connection> | undefined;
  private seenStarts = new WeakSet<Connection>();

  respond(timing: Negotiation, target: string, callback: () => void): void {
    this.answering = {timing, target};
    try { callback(); } finally { this.answering = undefined; }
  }

  attach(accessory: Accessory, service: Service): void {
    const endpoints = service.getCharacteristic(Characteristic.SetupEndpoints);
    const status = service.getCharacteristic(Characteristic.StreamingStatus);
    const selected = service.getCharacteristic(Characteristic.SelectedRTPStreamConfiguration);
    let pending: Setup | undefined;
    let accepted: Setup | undefined;
    let timing: Negotiation | undefined;
    let removeRequest: (() => void) | undefined;
    const clear = () => {
      accepted = timing = undefined;
      try { removeRequest?.(); } catch { /* Already closed. */ }
      removeRequest = undefined;
    };
    this.cleanups.push(clear);

    endpoints.prependListener("set", (_value, _callback, _context, connection?: Connection) => {
      const begin = now();
      // Freeze the request ages before preparation can await policy or IPC.
      pending = connection ? {begin, status: -1, subscribed: -1, connection,
        preSetup: this.connections.snapshot(connection, begin)} : undefined;
    });
    endpoints.on("set", () => { pending = undefined; });
    status.on("change", () => {
      clear();
      if (pending) {
        accepted = pending;
        accepted.status = now();
        try {
          if (accessory.aid !== null && status.iid !== null) {
            const subscribed = accepted.connection.hasEventNotifications(accessory.aid, status.iid);
            if (typeof subscribed === "boolean") accepted.subscribed = Number(subscribed);
          }
        } catch { /* Subscription information unavailable. */ }
      }
    });
    endpoints.on("change", change => {
      const current = this.answering?.timing, slot = accepted;
      if (!current || !slot || change.reason !== "write" || slot.connection !== change.originator) return;
      timing = current;
      current.setup = slot.begin;
      current.preSetup = slot.preSetup;
      current.status = slot.status;
      current.subscribed = slot.subscribed;
      const connection = slot.connection;
      try {
        if (connection.remoteAddress && this.answering) {
          current.samePeer = Number(normalized(connection.remoteAddress) === normalized(this.answering.target));
        }
      } catch { /* Missing diagnostics must never affect HAP. */ }

      // The HTTP finish event is the end of the local GET response, before
      // the HAP proxy forwards it. Do not retain the request or its body.
      let reading = false, ambiguous = false;
      const request = (req: IncomingMessage, res: ServerResponse) => {
        if (req.method !== "GET" || current.read >= 0) return;
        if (reading) { ambiguous = true; return; }
        reading = true;
        try {
          res.once("finish", () => {
            if (!ambiguous && timing === current && current.read >= 0) current.readDone = now();
            reading = false;
          });
        } catch { ambiguous = true; }
      };
      try {
        connection.on("request", request);
        removeRequest = () => connection.removeListener("request", request);
      } catch { /* Keep other timings if the connection has already closed. */ }
    });
    endpoints.prependListener("get", (_callback, _context, connection?: Connection) => {
      if (timing && timing.read < 0 && connection && connection === accepted?.connection) timing.read = now();
    });
    selected.prependListener("set", (_value, _callback, _context, connection?: Connection) => {
      if (!timing || !accepted) return;
      timing.selected = now();
      timing.sameConnection = connection ? Number(accepted.connection === connection) : -1;
      // START can dispatch synchronously inside HAP's setter. Sample the actual
      // writer before it runs, then commit only if the delegate observed START.
      // A collected previous socket cannot be the current writer.
      timing.samePreviousConnection = connection && this.previousStart
        ? Number(this.previousStart.deref() === connection) : -1;
      timing.connectionSeen = connection ? Number(this.seenStarts.has(connection)) : -1;
    });
    selected.on("set", (_value, _callback, _context, connection?: Connection) => {
      if (!timing || timing.start < 0) return;
      if (connection && typeof connection === "object") {
        this.previousStart = new WeakRef(connection);
        this.seenStarts.add(connection);
      } else this.previousStart = undefined;
      clear();
    });
  }

  close(): void {
    this.connections.close();
    for (const clear of this.cleanups) clear();
    this.previousStart = undefined;
    this.seenStarts = new WeakSet();
  }
}

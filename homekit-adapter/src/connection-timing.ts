import { EventedHTTPServer, type Accessory, type HAPConnection } from "@homebridge/hap-nodejs";

const MAX_AGE_MS = 86_400_000;
const BURST_GAP_MS = 1_000;

class Activity {
  accepted = -1;
  authenticated = -1;
  first: number | undefined;
  prior = -1;
  latest = -1;
  burst = -1;
  pending: WeakRef<HAPConnection> | undefined;
}

/** Passive, per-camera timing. Never observe the authentication argument or request contents. */
export class ConnectionTiming {
  private bus: EventedHTTPServer | undefined;
  private activity = new WeakMap<HAPConnection, Activity>();
  private readonly waiting = new Set<WeakRef<HAPConnection>>();
  private readonly authenticated: (this: HAPConnection) => void;

  constructor(private readonly clock: () => number) {
    const observer = this;
    // EventEmitter supplies the writer as this. A shared callback avoids closing over a socket.
    this.authenticated = function (this: HAPConnection) {
      const state = observer.activity.get(this);
      if (!state?.pending) return;
      state.authenticated = observer.now();
      observer.waiting.delete(state.pending);
      state.pending = undefined;
    };
  }

  private now(): number {
    try {
      const value = this.clock();
      return Number.isSafeInteger(value) && value >= 0 ? value : -1;
    } catch { return -1; }
  }

  private readonly opened = (connection: HAPConnection) => {
    if (!connection || typeof connection !== "object" || this.activity.has(connection)) return;
    const state = new Activity();
    state.accepted = this.now();
    this.activity.set(connection, state);
    try {
      state.pending = new WeakRef(connection);
      this.waiting.add(state.pending);
      connection.once("authenticated", this.authenticated);
    } catch {
      if (state.pending) this.waiting.delete(state.pending);
      state.pending = undefined;
    }
  };

  private readonly request = (connection: HAPConnection) => {
    const state = this.activity.get(connection);
    if (!state) return;
    const at = this.now();
    state.first ??= at;
    state.prior = state.latest;
    state.latest = at;
    if (state.prior < 0 || at < state.prior || at - state.prior > BURST_GAP_MS) state.burst = at;
  };

  private readonly closed = (connection: HAPConnection) => {
    const pending = this.activity.get(connection)?.pending;
    this.activity.delete(connection);
    if (pending) {
      this.waiting.delete(pending);
      try { connection.removeListener("authenticated", this.authenticated); } catch { /* Already detached. */ }
    }
  };

  listen(accessory: Accessory): void {
    try {
      // Only this lookup depends on the pinned HAP 2.3.0-halo.2 implementation.
      // The Accessory facade forwards LISTENING but not connection-opened.
      const server = accessory._server;
      const bus = server && Reflect.get(server, "httpServer");
      if (bus && bus === this.bus) return;
      this.close();
      if (!(bus instanceof EventedHTTPServer)) return;
      this.bus = bus;
      bus.on("connection-opened", this.opened);
      // Stamp the parsed request before HAP can dispatch its characteristic writes.
      bus.prependListener("request", this.request);
      bus.on("connection-closed", this.closed);
    } catch { this.close(); }
  }

  snapshot(connection: HAPConnection, setup: number) {
    const state = this.activity.get(connection);
    const age = (at = -1) => Number.isSafeInteger(setup) && at >= 0 && at <= setup
      ? Math.min(MAX_AGE_MS, setup - at) : -1;
    return {
      accept_age_ms: age(state?.accepted), first_request_age_ms: age(state?.first),
      auth_age_ms: age(state?.authenticated), prior_request_age_ms: age(state?.prior),
      setup_request_age_ms: age(state?.latest), burst_age_ms: age(state?.burst),
    };
  }

  close(): void {
    const bus = this.bus;
    this.bus = undefined;
    if (bus) {
      try { bus.removeListener("connection-opened", this.opened); } catch { /* Optional observer. */ }
      try { bus.removeListener("request", this.request); } catch { /* Optional observer. */ }
      try { bus.removeListener("connection-closed", this.closed); } catch { /* Optional observer. */ }
    }
    for (const pending of this.waiting) {
      try { pending.deref()?.removeListener("authenticated", this.authenticated); } catch { /* Already detached. */ }
    }
    this.waiting.clear();
    this.activity = new WeakMap();
  }
}

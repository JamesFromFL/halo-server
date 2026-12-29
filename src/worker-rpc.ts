import { serialize, deserialize } from 'node:v8';
import type { Duplex } from 'node:stream';

export const MAX_FRAME = 8 * 1024 * 1024;
const MAX_PENDING = 16;
type Message = { id: number; method?: string; body?: unknown; error?: string };
type Handler = (body: unknown) => unknown | Promise<unknown>;

/** Private inherited socket only. Binary framing preserves media buffers without log output. */
export class WorkerRpc {
  #socket: Duplex;
  #buffer = Buffer.alloc(0);
  #next = 0;
  #closed = false;
  #handlers = new Map<string, Handler>();
  #pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void; timer: NodeJS.Timeout }>();
  // Keep at most one unanswered read per telemetry method. A late response
  // retires its exact ID once. It can never satisfy another caller.
  #observations = new Map<string, number>();
  #inbound = 0;
  #lastInboundId = 0;
  #onClose: () => void;
  constructor(socket: Duplex, onClose: () => void = () => {}) {
    this.#socket = socket; this.#onClose = onClose;
    socket.on('data', (data: Buffer) => this.#read(data));
    socket.on('error', () => this.close());
    socket.on('close', () => this.close());
    socket.on('end', () => this.close());
  }
  handle(method: string, handler: Handler): void {
    if (!/^[a-z][a-zA-Z.]{0,47}$/.test(method) || this.#handlers.has(method)) throw new Error('invalid-rpc-method');
    this.#handlers.set(method, handler);
  }
  call<T = unknown>(method: string, body?: unknown, timeoutMs = 10_000): Promise<T> {
    if (this.#closed || this.#pending.size >= MAX_PENDING || !Number.isFinite(timeoutMs) || timeoutMs < 1 || timeoutMs > 120_000)
      return Promise.reject(new Error('rpc-unavailable'));
    const optional = method === 'status' || method === 'diagnostic';
    if (optional && (this.#observations.has(method) || this.#pending.size >= MAX_PENDING - 2))
      return Promise.reject(new Error('rpc-sample-skipped'));
    const id = ++this.#next;
    if (optional) this.#observations.set(method, id);
    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        // A timed-out observation still consumes a peer request slot. Retain
        // the slot until its reply or channel closure, without polling again.
        reject(new Error('rpc-timeout'));
        if (!optional) this.close();
      }, timeoutMs);
      this.#pending.set(id, { resolve: value => resolve(value as T), reject, timer });
      try { this.#write({ id, method, body }); }
      catch { clearTimeout(timer); this.#pending.delete(id); reject(new Error('rpc-write-failed')); this.close(); }
    });
  }
  #write(message: Message): void {
    if (this.#closed) throw new Error('rpc-closed');
    const payload = serialize(message);
    if (payload.length > MAX_FRAME || this.#socket.writableLength > MAX_FRAME * 2) throw new Error('rpc-frame-budget');
    const length = Buffer.alloc(4); length.writeUInt32BE(payload.length);
    this.#socket.write(Buffer.concat([length, payload]));
  }
  #read(data: Buffer): void {
    if (this.#closed) return;
    if (this.#buffer.length + data.length > MAX_FRAME * 2 + 8) { this.close(); return; }
    this.#buffer = Buffer.concat([this.#buffer, data]);
    while (this.#buffer.length >= 4) {
      const length = this.#buffer.readUInt32BE(0);
      if (!length || length > MAX_FRAME) { this.close(); return; }
      if (this.#buffer.length < length + 4) return;
      const frame = this.#buffer.subarray(4, length + 4); this.#buffer = this.#buffer.subarray(length + 4);
      let message: Message;
      try {
        message = deserialize(frame);
        if (!message || !Number.isSafeInteger(message.id) || message.id < 1 ||
            message.method !== undefined && typeof message.method !== 'string') throw new Error();
      } catch { this.close(); return; }
      if (message.method) {
        const handler = this.#handlers.get(message.method);
        // Request and response IDs are independent in each direction. A peer's
        // request sequence is monotonic, so replays cannot invoke a handler twice.
        if (!handler || message.id <= this.#lastInboundId || this.#inbound >= MAX_PENDING) { this.close(); return; }
        this.#lastInboundId = message.id;
        this.#inbound++;
        void Promise.resolve().then(() => handler(message.body)).then(body => {
          if (!this.#closed) this.#write({ id: message.id, body });
        }, () => {
          // Exceptions may contain account tokens or receiver SRTP keys; never transmit raw text.
          if (!this.#closed) this.#write({ id: message.id, error: 'worker-operation-failed' });
        }).catch(() => this.close()).finally(() => this.#inbound--);
      } else {
        const request = this.#pending.get(message.id);
        if (!request) { this.close(); return; }
        this.#pending.delete(message.id); clearTimeout(request.timer);
        for (const [method, id] of this.#observations)
          if (message.id === id) this.#observations.delete(method);
        if (message.error) request.reject(new Error('worker-operation-failed')); else request.resolve(message.body);
      }
    }
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true; this.#buffer = Buffer.alloc(0);
    for (const request of this.#pending.values()) { clearTimeout(request.timer); request.reject(new Error('rpc-closed')); }
    this.#observations.clear(); this.#pending.clear(); this.#socket.destroy(); this.#onClose();
  }
  get closed(): boolean { return this.#closed; }
}

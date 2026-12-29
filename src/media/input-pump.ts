/** A bounded FIFO at the private FFmpeg input; never a renderer/pre-event buffer. */
export class InputPump {
  private queue: {data: Buffer; port: number; control: boolean}[] = [];
  private active?: {data: Buffer; port: number; control: boolean};
  private stopped = false;
  private mediaPackets = 0;
  private controlPackets = 0;
  private mediaBytes = 0;
  private controlBytes = 0;
  private maximumPackets = 0;
  private maximumBytes = 0;
  private readonly transmit: (data: Buffer, port: number, done: (error?: Error | null) => void) => void;
  private readonly failed: (code: 'media-input-backpressure' | 'media-input-send-failed') => void;
  constructor(transmit: InputPump['transmit'], failed: InputPump['failed']) {this.transmit = transmit; this.failed = failed;}
  push(data: Buffer, port: number, control: boolean): boolean {
    if (this.stopped) return false;
    // The already-permitted startup snapshot has at most 256 media packets and
    // 2 MiB. Its two clock reports have a separate bounded metadata allowance.
    if (control ? this.controlPackets >= 2 || this.controlBytes + data.length > 2 * 65507
      : this.mediaPackets >= 256 || this.mediaBytes + data.length > 2 * 1024 * 1024) {
      this.fail('media-input-backpressure'); return false;
    }
    const item = {data: Buffer.from(data), port, control};
    if (control) {this.controlPackets++; this.controlBytes += item.data.length;}
    else {this.mediaPackets++; this.mediaBytes += item.data.length;}
    this.maximumPackets = Math.max(this.maximumPackets, this.mediaPackets + this.controlPackets);
    this.maximumBytes = Math.max(this.maximumBytes, this.mediaBytes + this.controlBytes);
    this.queue.push(item); this.drain(); return !this.stopped;
  }
  private drain(): void {
    if (this.stopped || this.active || !this.queue.length) return;
    const item = this.active = this.queue.shift()!;
    let completed = false;
    const done = (failure?: Error | null) => {
      if (completed) return; completed = true;
      this.release(item); this.active = undefined;
      if (this.stopped) return;
      if (failure) {this.fail('media-input-send-failed'); return;}
      this.drain();
    };
    try {this.transmit(item.data, item.port, done);} catch {done(new Error('input-send-failed'));}
  }
  private release(item: {data: Buffer; control: boolean}): void {
    if (item.control) {this.controlPackets--; this.controlBytes -= item.data.length;}
    else {this.mediaPackets--; this.mediaBytes -= item.data.length;}
  }
  private fail(code: 'media-input-backpressure' | 'media-input-send-failed'): void {
    if (this.stopped) return; this.close(); this.failed(code);
  }
  close(): void {
    if (this.stopped) return; this.stopped = true;
    for (const item of this.queue) this.release(item);
    this.queue = [];
    // An already submitted kernel datagram is released by its completion callback;
    // nothing queued behind it can be transmitted after cancellation.
  }
  stats() {return {pendingPackets: this.mediaPackets + this.controlPackets,
    pendingBytes: this.mediaBytes + this.controlBytes, queuedPackets: this.queue.length,
    inFlight: this.active ? 1 : 0, maximumPackets: this.maximumPackets, maximumBytes: this.maximumBytes};}
}

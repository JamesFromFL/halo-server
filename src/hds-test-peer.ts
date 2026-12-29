/** Synthetic controller only. Never import this file in a deployed service. */
import { createCipheriv, createDecipheriv, hkdfSync, randomBytes, randomUUID } from 'node:crypto';
import { EventEmitter, once } from 'node:events';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { Characteristic } from '@homebridge/hap-nodejs';
import {
  DataStreamParser, DataStreamReader, DataStreamWriter, Int64,
} from '@homebridge/hap-nodejs/dist/lib/datastream/DataStreamParser.js';
import * as tlv from '@homebridge/hap-nodejs/dist/lib/util/tlv.js';
import type { PrototypeHomeKitCamera } from './homekit.ts';

type Dictionary = Record<string, any>;
export interface HdsMessage { header: Dictionary; message: Dictionary }
export interface ReceivedRecording {
  chunks: { data: Buffer; kind: string; sequence: number; isLast: boolean; chunkCount: number; receivedAtMs: number }[];
  bytes: Buffer;
  endOfStreamCount: number;
}

function offlineBoundary(): void {
  const devices = readFileSync('/proc/net/dev', 'utf8').split('\n')
    .filter(line => line.includes(':')).map(line => line.split(':')[0].trim());
  if (process.env.HALO_PROTOTYPE_OFFLINE !== '1' || devices.length !== 1 || devices[0] !== 'lo') {
    throw new Error('HDS synthetic peer requires the private loopback-only offline harness');
  }
}

function encodeObject(object: Dictionary): Buffer {
  const writer = new DataStreamWriter();
  DataStreamParser.encode(object, writer);
  return writer.getData();
}

function nonce(counter: bigint): Buffer {
  const result = Buffer.alloc(12);
  result.writeBigUInt64LE(counter, 4);
  return result;
}

/**
 * Uses independently implemented Node AEAD framing against stock HAP's server.
 * Only OPACK encoding is shared with HAP. PairVerify is explicitly outside this
 * test: its freshly generated shared secret is the injected authenticated seam.
 */
export class HdsTestPeer {
  readonly socket: net.Socket;
  readonly endpoint: { address: string; port: number };
  readonly counters = { sent: 0, received: 0, authenticated: 0 };
  private writeKey: Buffer;
  private readKey: Buffer;
  private writeCounter = 0n;
  private readCounter = 0n;
  private pending = Buffer.alloc(0);
  private queue: HdsMessage[] = [];
  private queuedBytes = 0;
  private changed = new EventEmitter();
  private failure?: Error;
  private ended = false;
  private requestId = 0;
  private hapSession: EventEmitter;
  private remoteClosed: Promise<void>;

  private constructor(options: {
    socket: net.Socket; endpoint: { address: string; port: number };
    writeKey: Buffer; readKey: Buffer; hapSession: EventEmitter; remoteClosed: Promise<void>;
  }) {
    this.socket = options.socket;
    this.endpoint = options.endpoint;
    this.writeKey = options.writeKey;
    this.readKey = options.readKey;
    this.hapSession = options.hapSession;
    this.remoteClosed = options.remoteClosed;
    this.socket.on('data', data => {
      try { this.receive(data); }
      catch (error) {
        this.failure = error as Error;
        this.socket.destroy();
        this.changed.emit('change');
      }
    });
    this.socket.on('error', error => { this.failure = error; this.changed.emit('change'); });
    this.socket.on('close', () => { this.ended = true; this.changed.emit('change'); });
  }

  static async connect(camera: PrototypeHomeKitCamera): Promise<HdsTestPeer> {
    offlineBoundary();
    const sharedSecret = randomBytes(32);
    const controllerSalt = randomBytes(32);
    const hapSession = Object.assign(new EventEmitter(), {
      sessionID: randomUUID(), encryption: { sharedSecret },
    });
    const characteristic = camera.controller.recordingManagement!.dataStreamManagement
      .getService().getCharacteristic(Characteristic.SetupDataStreamTransport);
    const request = tlv.encode(1, 0, 2, 0, 3, controllerSalt).toString('base64');

    // Stock HAP 2.3.0 has no HDS bind-host option and calls server.listen(). This
    // single test-only shim restricts that call; protocol/key handling is intact.
    // The namespace is separately verified above; tests must run serially.
    const originalListen = net.Server.prototype.listen;
    let listener: net.Server | undefined;
    net.Server.prototype.listen = function (this: net.Server, ...args: any[]) {
      if (args.length === 0) {
        if (listener) throw new Error('Unexpected additional HDS listener');
        listener = this;
        return originalListen.call(this, { port: 0, host: '127.0.0.1' });
      }
      return Reflect.apply(originalListen, this, args);
    } as typeof originalListen;
    let response: unknown;
    try {
      response = await characteristic.handleSetRequest(request, hapSession as any);
    } finally {
      net.Server.prototype.listen = originalListen;
    }
    const decoded = tlv.decode(Buffer.from(String(response), 'base64'));
    if (decoded[1]?.[0] !== 0 || decoded[3]?.length !== 32) throw new Error('HDS setup rejected');
    const port = tlv.decode(decoded[2])[1].readUInt16LE();
    const address = listener?.address();
    if (address && (typeof address === 'string' || address.address !== '127.0.0.1' || address.port !== port)) {
      throw new Error('HDS listener escaped loopback binding');
    }
    const salt = Buffer.concat([controllerSalt, decoded[3]]);
    const writeKey = Buffer.from(hkdfSync('sha512', sharedSecret, salt, 'HDS-Write-Encryption-Key', 32));
    const readKey = Buffer.from(hkdfSync('sha512', sharedSecret, salt, 'HDS-Read-Encryption-Key', 32));
    let serverConnection: unknown;
    const management = camera.controller.recordingManagement!.dataStreamManagement;
    management.onServerEvent('connection-opened' as any, connection => { serverConnection ??= connection; });
    const remoteClosed = new Promise<void>(resolve => {
      management.onServerEvent('connection-closed' as any, connection => {
        if (connection === serverConnection) resolve();
      });
    });
    const socket = net.createConnection({ host: '127.0.0.1', port });
    const peer = new HdsTestPeer({ socket, writeKey, readKey, hapSession, remoteClosed, endpoint: { address: '127.0.0.1', port } });
    try {
      await once(socket, 'connect');
      const hello = await peer.request('control', 'hello', {});
      if (hello.header.status !== 0) throw new Error('HDS hello rejected');
      return peer;
    } catch (error) {
      await peer.close();
      throw error;
    }
  }

  private receive(data: Buffer): void {
    this.pending = Buffer.concat([this.pending, data]);
    if (this.pending.length > 4 * 1024 * 1024) throw new Error('HDS receive buffer bound exceeded');
    while (this.pending.length >= 4) {
      const header = this.pending.subarray(0, 4);
      const length = header.readUIntBE(1, 3);
      if (header[0] !== 1 || length > 0xfffff) throw new Error('Invalid HDS frame header');
      if (this.pending.length < 4 + length + 16) return;
      const cipherText = this.pending.subarray(4, 4 + length);
      const tag = this.pending.subarray(4 + length, 4 + length + 16);
      const decipher = createDecipheriv('chacha20-poly1305', this.readKey, nonce(this.readCounter++), { authTagLength: 16 });
      decipher.setAAD(header, { plaintextLength: length });
      decipher.setAuthTag(tag);
      const payload = Buffer.concat([decipher.update(cipherText), decipher.final()]);
      this.pending = this.pending.subarray(4 + length + 16);
      this.counters.received++;
      this.counters.authenticated++;
      const headerLength = payload[0];
      if (!headerLength || headerLength >= payload.length) throw new Error('Invalid HDS object header');
      const decodedHeader = DataStreamParser.decode(new DataStreamReader(payload.subarray(1, 1 + headerLength)));
      const decodedBody = DataStreamParser.decode(new DataStreamReader(payload.subarray(1 + headerLength)));
      this.queuedBytes += length;
      if (this.queuedBytes > 16 * 1024 * 1024 || this.queue.length >= 4096) throw new Error('HDS message queue bound exceeded');
      this.queue.push({ header: decodedHeader, message: decodedBody });
      this.changed.emit('change');
    }
  }

  private send(header: Dictionary, message: Dictionary, corruptTag = false): void {
    if (this.ended || this.socket.destroyed) throw new Error('HDS peer is closed');
    const encodedHeader = encodeObject(header);
    if (encodedHeader.length > 255) throw new Error('HDS object header too large');
    const payload = Buffer.concat([Buffer.from([encodedHeader.length]), encodedHeader, encodeObject(message)]);
    const frameHeader = Buffer.alloc(4);
    frameHeader[0] = 1;
    frameHeader.writeUIntBE(payload.length, 1, 3);
    const cipher = createCipheriv('chacha20-poly1305', this.writeKey, nonce(this.writeCounter++), { authTagLength: 16 });
    cipher.setAAD(frameHeader, { plaintextLength: payload.length });
    const encrypted = Buffer.concat([cipher.update(payload), cipher.final()]);
    const tag = cipher.getAuthTag();
    if (corruptTag) tag[0] ^= 1;
    this.socket.write(Buffer.concat([frameHeader, encrypted, tag]));
    this.counters.sent++;
  }

  async next(predicate: (message: HdsMessage) => boolean, timeoutMs = 3000): Promise<HdsMessage> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const index = this.queue.findIndex(predicate);
      if (index >= 0) {
        const [result] = this.queue.splice(index, 1);
        // The queue's exact encoded byte count is unnecessary after consumption;
        // retain a conservative estimate that cannot accumulate across sessions.
        this.queuedBytes = this.queue.reduce((sum, item) => sum + encodeObject(item.header).length + encodeObject(item.message).length + 1, 0);
        return result;
      }
      if (this.failure) throw this.failure;
      if (this.ended) throw new Error('HDS closed before expected message');
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw new Error('Timed out waiting for HDS message');
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => { this.changed.off('change', done); reject(new Error('Timed out waiting for HDS message')); }, remaining);
        const done = () => { clearTimeout(timer); resolve(); };
        this.changed.once('change', done);
      });
    }
  }

  async request(protocol: string, topic: string, message: Dictionary): Promise<HdsMessage> {
    const id = ++this.requestId;
    this.send({ protocol, request: topic, id: new Int64(id) }, message);
    return this.next(frame => frame.header.response === topic && frame.header.id === id);
  }

  openRecording(streamId: number): Promise<HdsMessage> {
    return this.request('dataSend', 'open', { streamId, type: 'ipcamera.recording', target: 'controller', reason: 'motion' });
  }

  acknowledge(streamId: number): void { this.send({ protocol: 'dataSend', event: 'ack' }, { streamId, endOfStream: true }); }
  cancel(streamId: number): void { this.send({ protocol: 'dataSend', event: 'close' }, { streamId, reason: 3 }); }
  sendCorruptFrame(): void { this.send({ protocol: 'dataSend', event: 'ack' }, { streamId: 1, endOfStream: true }, true); }

  async receiveRecording(streamId: number, messageTimeoutMs = 3000): Promise<ReceivedRecording> {
    if (!Number.isInteger(messageTimeoutMs) || messageTimeoutMs < 1 || messageTimeoutMs > 30_000)
      throw new Error('invalid-test-peer-timeout');
    const chunks: ReceivedRecording['chunks'] = [];
    let sequence = 1;
    let parts: Buffer[] = [];
    let expectedSize = 0;
    let kind = '';
    for (;;) {
      const frame = await this.next(value => value.header.protocol === 'dataSend' && ['data', 'close'].includes(value.header.event), messageTimeoutMs);
      if (frame.header.event === 'close') throw new Error(`HDS recording closed with reason ${frame.message.reason}`);
      if (frame.message.streamId !== streamId || frame.message.packets?.length !== 1) throw new Error('Unexpected HDS recording envelope');
      const packet = frame.message.packets[0];
      const meta = packet.metadata;
      if (!Buffer.isBuffer(packet.data) || meta.dataSequenceNumber !== sequence ||
          meta.dataChunkSequenceNumber !== parts.length + 1) throw new Error('HDS fragment sequence mismatch');
      if (parts.length === 0) {
        expectedSize = meta.dataTotalSize;
        kind = meta.dataType;
        if (kind !== (sequence === 1 ? 'mediaInitialization' : 'mediaFragment')) throw new Error('Invalid HDS fragment type');
      }
      parts.push(packet.data);
      if (frame.message.endOfStream && !meta.isLastDataChunk) throw new Error('Premature HDS end of stream');
      if (meta.isLastDataChunk) {
        const data = Buffer.concat(parts);
        if (data.length !== expectedSize) throw new Error('Truncated HDS fragment');
        chunks.push({ data, kind, sequence, isLast: frame.message.endOfStream === true, chunkCount: parts.length, receivedAtMs: performance.now() });
        if (frame.message.endOfStream === true) {
          if (sequence === 1) throw new Error('Recording lacks media fragments');
          return { chunks, bytes: Buffer.concat(chunks.map(chunk => chunk.data)), endOfStreamCount: 1 };
        }
        sequence++;
        parts = [];
      }
    }
  }

  async waitClosed(timeoutMs = 1000): Promise<void> {
    if (this.ended) return;
    await new Promise<void>((resolve, reject) => {
      const done = () => { clearTimeout(timer); resolve(); };
      const timer = setTimeout(() => { this.socket.off('close', done); reject(new Error('HDS socket did not close')); }, timeoutMs);
      this.socket.once('close', done);
    });
  }

  async close(): Promise<void> {
    if (!this.ended) {
      this.socket.destroy();
      await this.waitClosed();
    }
    this.hapSession.emit('closed');
    // Local TCP close does not prove the accessory has processed its close.
    // Wait for HAP's connection-closed event before destroying its controller.
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([this.remoteClosed, new Promise<void>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error('HAP did not release the HDS connection')), 1000);
      })]);
    } finally { clearTimeout(timer); }
    this.writeKey.fill(0);
    this.readKey.fill(0);
  }
}

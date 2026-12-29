import test from 'node:test';
import assert from 'node:assert/strict';
import {Duplex} from 'node:stream';
import {randomUUID} from 'node:crypto';
import {GuardedRingHandle} from '../src/guarded-ring.ts';
import {WorkerRpc} from '../src/worker-rpc.ts';
import type {CaptureProcess, CaptureExit} from '../src/capture-process.ts';
import type {LiveMediaRequest} from '../src/media/received-media.ts';
import {flush} from './fixtures.ts';

class Wire extends Duplex {
  peer!: Wire;
  _read() {}
  _write(bytes: Buffer, _encoding: BufferEncoding, done: (error?: Error | null) => void) {this.peer.push(Buffer.from(bytes)); done();}
}
function fixture() {
  const left = new Wire(), right = new Wire(); left.peer = right; right.peer = left;
  const parent = new WorkerRpc(left), worker = new WorkerRpc(right);
  let closed = false, finish!: (value: CaptureExit) => void;
  const done = new Promise<CaptureExit>(resolve => {finish = resolve;});
  const process: CaptureProcess = {rpc: parent, ready: Promise.resolve(), done, proveClosed: () => closed,
    async close() {closed = true; parent.close(); worker.close(); finish({reason: 'generated', workerPid: 0, code: 0, signal: null, exitObserved: true, groupIdle: true, deadlineNs: '0'});}};
  const source = new GuardedRingHandle(process);
  let current: {viewerId: string; request: LiveMediaRequest} | undefined;
  const starts: {viewerId: string; request: LiveMediaRequest}[] = [];
  let closes = 0;
  worker.handle('liveStart', body => {current = body as typeof current; starts.push(current!);});
  worker.handle('liveClose', body => {
    const request = body as {viewerId: string; sessionID: string};
    if (!current || request.viewerId !== current.viewerId || request.sessionID !== current.request.selected.sessionID)
      return {viewerId: request.viewerId, closed: false};
    closes++; current = undefined; return {viewerId: request.viewerId, closed: true};
  });
  const request = {selected: {sessionID: 'reused-generated-session'}} as LiveMediaRequest;
  return {source, worker, starts, request, closes: () => closes, async close() {await source.close();}};
}

test('private failure notification requires the exact current per-view capability and fixed reason', async () => {
  const f = fixture();
  try {
    const view = await f.source.startLive(f.request, new AbortController().signal); let failure: string | undefined;
    void view.failure.then(reason => {failure = reason;});
    const id = f.starts[0].viewerId;
    assert.deepEqual(await f.worker.call('liveEnded', {viewerId: randomUUID(), sessionID: 'reused-generated-session', reason: 'media-input-backpressure'}), {handled: false});
    assert.deepEqual(await f.worker.call('liveEnded', {viewerId: id, sessionID: 'other-generated-session', reason: 'media-input-backpressure'}), {handled: false});
    await assert.rejects(f.worker.call('liveEnded', {viewerId: id, sessionID: 'reused-generated-session', reason: 'arbitrary-generated-text'}), /worker-operation-failed/);
    await flush(); assert.equal(failure, undefined);
    assert.deepEqual(await f.worker.call('liveEnded', {viewerId: id, sessionID: 'reused-generated-session', reason: 'media-input-backpressure'}), {handled: true});
    assert.equal(await view.failure, 'media-input-backpressure');
    await view.close(); assert.equal(view.proveClosed(), true); assert.equal(f.closes(), 1);
  } finally {await f.close();}
});

test('intentional close is not a failure and old notification/close cannot affect a new same-session viewer', async () => {
  const f = fixture();
  try {
    const old = await f.source.startLive(f.request, new AbortController().signal); let oldFailure = false;
    void old.failure.then(() => {oldFailure = true;}); await old.close();
    const next = await f.source.startLive(f.request, new AbortController().signal); let nextFailure = false;
    void next.failure.then(() => {nextFailure = true;});
    assert.notEqual(f.starts[0].viewerId, f.starts[1].viewerId);
    assert.deepEqual(await f.worker.call('liveEnded', {viewerId: f.starts[0].viewerId, sessionID: 'reused-generated-session', reason: 'relay-send-failed'}), {handled: false});
    await old.close(); await flush();
    assert.equal(oldFailure, false); assert.equal(nextFailure, false); assert.equal(f.closes(), 1);
    await next.close(); assert.equal(f.closes(), 2); assert.equal(next.proveClosed(), true);
  } finally {await f.close();}
});

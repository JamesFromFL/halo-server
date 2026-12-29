import test from 'node:test';
import assert from 'node:assert/strict';
import { Duplex } from 'node:stream';
import { serialize, deserialize } from 'node:v8';
import { WorkerRpc } from '../src/worker-rpc.ts';

class Wire extends Duplex {
  writes: Buffer[] = [];
  _read() {}
  _write(data: Buffer, _encoding: BufferEncoding, callback: (error?: Error | null) => void) {
    this.writes.push(Buffer.from(data)); callback();
  }
  receive(message: object) { const body=serialize(message),length=Buffer.alloc(4);length.writeUInt32BE(body.length);this.emit('data',Buffer.concat([length,body])); }
  messages() { return this.writes.map(data=>deserialize(data.subarray(4)) as {id:number;method?:string;body?:unknown}); }
}
const flush=async()=>{for(let i=0;i<20;i++)await Promise.resolve();};

test('duplicate pending request ID closes the channel without executing a second side effect',async()=>{
  const wire=new Wire(),rpc=new WorkerRpc(wire);let calls=0,release!:()=>void;
  rpc.handle('open',async()=>{calls++;await new Promise<void>(resolve=>{release=resolve;});});
  wire.receive({id:1,method:'open'});await flush();assert.equal(calls,1);
  wire.receive({id:1,method:'open'});await flush();assert.equal(rpc.closed,true);assert.equal(calls,1);release();await flush();
});
test('completed and older request IDs cannot replay after a later request',async()=>{
  for(const replay of [1,2]){
    const wire=new Wire(),rpc=new WorkerRpc(wire);let calls=0;rpc.handle('write',()=>{calls++;});
    wire.receive({id:1,method:'write'});await flush();wire.receive({id:2,method:'write'});await flush();
    wire.receive({id:replay,method:'write'});await flush();assert.equal(rpc.closed,true);assert.equal(calls,2);
  }
});
test('out-of-order responses and overlapping bidirectional IDs remain valid',async()=>{
  const wire=new Wire(),rpc=new WorkerRpc(wire);let calls=0;rpc.handle('notice',()=>{calls++;});
  const first=rpc.call<string>('one'),second=rpc.call<string>('two');
  wire.receive({id:2,body:'second'});wire.receive({id:1,method:'notice'});wire.receive({id:1,body:'first'});
  await flush();assert.equal(await first,'first');assert.equal(await second,'second');assert.equal(calls,1);assert.equal(rpc.closed,false);rpc.close();
});
test('sixteen admitted requests still complete and the next increasing ID works',async()=>{
  const wire=new Wire(),rpc=new WorkerRpc(wire);let calls=0;rpc.handle('notice',()=>{calls++;});
  for(let id=1;id<=16;id++)wire.receive({id,method:'notice'});
  await flush();wire.receive({id:17,method:'notice'});await flush();
  assert.equal(calls,17);assert.equal(rpc.closed,false);assert.equal(wire.messages().length,17);rpc.close();
});

test('late telemetry leaves the media channel flowing and stop immediately available', async () => {
  for (const method of ['status', 'diagnostic']) {
    const wire = new Wire(), rpc = new WorkerRpc(wire);
    let frames = 0;
    rpc.handle('media', () => { ++frames; });
    const sample = rpc.call(method, undefined, 10);
    wire.receive({id:1, method:'media'});
    await assert.rejects(sample, /rpc-timeout/);
    for (let i = 0; i < 100; ++i) await assert.rejects(rpc.call(method), /sample-skipped/);
    assert.equal(wire.messages().filter(m => m.method === method).length, 1);
    wire.receive({id:2, method:'media'});
    const stopped = rpc.call('shutdown');
    wire.receive({id:2, body:true});
    assert.equal(await stopped, true);
    assert.equal(frames, 2);
    wire.receive({id:1, body:'stale'});
    const fresh = rpc.call(method);
    wire.receive({id:3, body:'current'});
    assert.equal(await fresh, 'current');
    assert.equal(rpc.closed, false);
    wire.receive({id:1, body:'duplicate'});
    assert.equal(rpc.closed, true);
  }
});
test('a mandatory operation deadline still retires the channel and outstanding reads', async () => {
  const wire = new Wire(), rpc = new WorkerRpc(wire);
  const sample = assert.rejects(rpc.call('status'), /rpc-closed/);
  await assert.rejects(rpc.call('start', undefined, 10), /rpc-timeout/);
  await sample;
  assert.equal(rpc.closed, true);
});

import test from 'node:test';
import assert from 'node:assert/strict';
import {randomBytes} from 'node:crypto';
import type {PrepareStreamRequest, StartStreamRequest} from '@homebridge/hap-nodejs';
import {SafetyGate} from '../src/safety.ts';
import type {Clock} from '../src/safety.ts';
import {SessionDirector} from '../src/sessions.ts';
import {SyntheticLiveDelegate} from '../src/live-prototype.ts';
import type {LiveSender, LiveSenderFactory} from '../src/live-prototype.ts';
class FakeClock implements Clock {
  time = 0; next = 0; timers = new Map<number, {at: number; callback: () => void}>();
  now() { return this.time; }
  setTimeout(callback: () => void, ms: number) { const id = ++this.next; this.timers.set(id, {at: this.time + ms, callback}); return id; }
  clearTimeout(id: unknown) { this.timers.delete(id as number); }
  async advance(ms: number) { const end = this.time + ms; for (;;) {
    const e = [...this.timers].filter(([,t]) => t.at <= end).sort((a,b) => a[1].at-b[1].at)[0];
    if (!e) break; this.time = e[1].at; this.timers.delete(e[0]); e[1].callback(); await flush();
  } this.time=end; await flush(); }
}
const flush = async () => { for(let n=0;n<50;n++) await Promise.resolve(); };
export const prepare = (sessionID='synthetic-live'): PrepareStreamRequest => ({sessionID,sourceAddress:'127.0.0.1',targetAddress:'127.0.0.1',addressVersion:'ipv4',
  video:{port:40000,srtpCryptoSuite:0,srtp_key:randomBytes(16),srtp_salt:randomBytes(14)},
  audio:{port:40002,srtpCryptoSuite:0,srtp_key:randomBytes(16),srtp_salt:randomBytes(14)}});
export const start = (sessionID='synthetic-live'): StartStreamRequest => ({sessionID,type:'start' as StartStreamRequest['type'],
  video:{codec:0,profile:0,level:0,packetizationMode:0,width:320,height:180,fps:15,pt:99,ssrc:1,max_bit_rate:256,rtcp_interval:0.5,mtu:1200},
  audio:{codec:'OPUS' as StartStreamRequest['audio']['codec'],channel:1,bit_rate:0,sample_rate:24,packet_time:20,pt:110,ssrc:2,max_bit_rate:24,rtcp_interval:0.5,comfort_pt:13,comfortNoiseEnabled:false}});
function fixture() {
  const clock=new FakeClock();let opens=0, sourceCloses=0, sends=0,senderCloses=0,reservations=0;
  const gate=new SafetyGate({clock,permit:{runId:'live-test',cameraId:'synthetic',expiresAtMs:100000,hardMaxSessionMs:100,maxOpens:10,totalCaptureMs:1000}});
  const director=new SessionDirector({clock,gate,provider:{kind:'synthetic',async acquire(){opens++;let closed=false;return{async close(){closed=true;sourceCloses++;},proveClosed:()=>closed};},proveIdle:()=>true}});
  const factory:LiveSenderFactory={async reserve(){reservations++;let done=false;return{video:40004,audio:40006,async close(){if(!done){done=true;reservations--;}}};},
    async start(){sends++;let closed=false;return{async close(){if(!closed){closed=true;senderCloses++;}},proveClosed:()=>closed};}};
  const live=new SyntheticLiveDelegate({director,cameraId:'synthetic',clock,factory,maximumSessionMs:1000,cleanupTimeoutMs:50});
  return{clock,director,gate,live,factory,get counts(){return{opens,sourceCloses,sends,senderCloses,reservations}}};
}
test('live prepare creates no source and abandoned prepare retires its ports',async()=>{
  const f=fixture();await f.live.prepare(prepare());assert.equal(f.counts.opens,0);assert.equal(f.counts.reservations,1);
  await f.clock.advance(10000);assert.equal(f.counts.reservations,0);assert.equal(f.live.status().sessions,0);await f.director.shutdown();
});
test('live start acquires once and repeated stop closes sender and source once',async()=>{
  const f=fixture();await f.live.prepare(prepare());await f.live.start(start());assert.equal(f.counts.opens,1);assert.equal(f.counts.sends,1);
  await Promise.all([f.live.stop('synthetic-live'),f.live.stop('synthetic-live')]);
  assert.deepEqual(f.counts,{opens:1,sourceCloses:1,sends:1,senderCloses:1,reservations:0});await f.director.shutdown();
});
test('source hard expiry stops already running live output without a Home stop',async()=>{
  const f=fixture();await f.live.prepare(prepare());await f.live.start(start());await f.clock.advance(100);
  assert.equal(f.counts.sourceCloses,1);assert.equal(f.counts.senderCloses,1);assert.equal(f.live.status().sessions,0);await f.director.shutdown();
});
test('stop during late sender startup closes the returned sender before completing',async()=>{
  const f=fixture();let resolve!:(sender:LiveSender)=>void;let closed=false;
  f.factory.start=()=>new Promise(yes=>{resolve=yes;});await f.live.prepare(prepare());const starting=f.live.start(start());
  const rejected=assert.rejects(starting,/live-cancelled/);await flush();const stopping=f.live.stop('synthetic-live');await flush();
  resolve({async close(){closed=true;},proveClosed:()=>closed});await stopping;await rejected;assert.equal(closed,true);assert.equal(f.counts.sourceCloses,1);await f.director.shutdown();
});
test('unsafe destination and unproved sender cleanup fail closed',async()=>{
  const f=fixture();const p=prepare();p.targetAddress='192.0.2.25';await assert.rejects(f.live.prepare(p),/loopback/);
  assert.equal(f.counts.reservations,0);await f.live.prepare(prepare());
  f.factory.start=async()=>({async close(){},proveClosed:()=>false});await f.live.start(start());
  await assert.rejects(f.live.stop('synthetic-live'),/cleanup-unproved/);
  assert.equal(f.live.status().quarantined,true);await assert.rejects(f.live.prepare(prepare('second')),/live-unavailable/);await f.director.shutdown();
});

test('stalled sender startup bounds stop, quarantines, and retires its late result',async()=>{
  const f=fixture();let resolve!:(sender:LiveSender)=>void;let closed=false;
  f.factory.start=()=>new Promise(yes=>{resolve=yes;});await f.live.prepare(prepare());const starting=f.live.start(start());
  const startRejected=assert.rejects(starting);await flush();const stop=f.live.stop('synthetic-live');const rejected=assert.rejects(stop,/cleanup-timeout/);
  await f.clock.advance(50);await rejected;assert.equal(f.live.status().quarantined,true);
  resolve({async close(){closed=true;},proveClosed:()=>closed});await flush();await startRejected;assert.equal(closed,true);
  await assert.rejects(f.live.prepare(prepare('another')),/live-unavailable/);await f.director.shutdown();
});
test('shutdown tracks pending prepare, times out fail closed and retires late ports',async()=>{
  const f=fixture();let resolve!:(ports:import('../src/live-prototype.ts').LivePorts)=>void;let closed=false;
  f.factory.reserve=()=>new Promise(yes=>{resolve=yes;});const preparing=f.live.prepare(prepare());const preparationRejected=assert.rejects(preparing,/live-cancelled/);
  const closing=f.live.close();const rejected=assert.rejects(closing,/cleanup-unproved/);await f.clock.advance(50);await rejected;
  assert.equal(f.live.status().quarantined,true);assert.equal(f.counts.opens,0);
  resolve({video:40000,audio:40002,async close(){closed=true;}});await preparationRejected;assert.equal(closed,true);await f.director.shutdown();
});
test('hanging sender close cannot make shutdown wait forever',async()=>{
  const f=fixture();f.factory.start=async()=>({close:()=>new Promise(()=>{}),proveClosed:()=>false});
  await f.live.prepare(prepare());await f.live.start(start());const stop=f.live.stop('synthetic-live');const rejected=assert.rejects(stop,/cleanup-timeout/);
  await f.clock.advance(50);await rejected;assert.equal(f.live.status().quarantined,true);assert.equal(f.live.status().sessions,1);await f.director.shutdown();
});

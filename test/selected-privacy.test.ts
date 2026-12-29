import test from 'node:test';
import assert from 'node:assert/strict';
import type { CameraData } from 'ring-client-api';
import { SafetyGate } from '../src/safety.ts';
import { GuardedRingSourceFactory } from '../src/guarded-ring.ts';
import { RunMetrics } from '../src/metrics.ts';

const row=(disabled:boolean)=>({id:123,kind:'stickup_cam',settings:{live_view_disabled:disabled},description:'Offline fixture'} as unknown as CameraData);
function fixture(cached:boolean,current:()=>Promise<CameraData>) {
  const gate=new SafetyGate({permit:{runId:'privacy_fixture',cameraId:'123',expiresAtMs:performance.now()+10000,
    hardMaxSessionMs:3000,maxOpens:1,totalCaptureMs:5000}});
  let metadataReads=0,tickets=0;
  const provider=new GuardedRingSourceFactory({gate,metrics:new RunMetrics(),kind:'synthetic',account:{selectedData:row(cached),isDoorbot:false,
    async refreshSelectedData(request){metadataReads++;assert.equal(request.cameraId,'123');return current();},
    async requestSignallingTicket(){tickets++;throw new Error('unexpected physical signalling');}}});
  const ticket=gate.beginOpen('123','viewer','synthetic'),abort=new AbortController();
  const request={runId:'privacy_fixture',cameraId:'123',purpose:'viewer' as const,ticket,signal:abort.signal};
  return{gate,provider,ticket,request,abort,get metadataReads(){return metadataReads;},get tickets(){return tickets;}};
}
test('fresh enabled metadata permits the selected synthetic source despite stale initial privacy denial', {timeout:8000},async()=>{
  const f=fixture(true,async()=>row(false));const source=await f.provider.acquire(f.request);
  try{assert.equal(f.metadataReads,1);assert.equal(f.tickets,0);assert.equal(f.provider.proveIdle(),false);}
  finally{await source.close();f.gate.finishOpen(f.ticket,true);}
  assert.equal(f.provider.proveIdle(),true);
});
test('fresh privacy denial prevents child creation despite stale initially enabled metadata',async()=>{
  const f=fixture(false,async()=>row(true));await assert.rejects(f.provider.acquire(f.request),/guarded-ring-acquisition-failed/);
  assert.equal(f.metadataReads,1);assert.equal(f.tickets,0);assert.equal(f.provider.proveIdle(),true);f.gate.finishOpen(f.ticket,true);
});
test('metadata lookup holds acquisition ownership and cancellation cannot launch a late source',async()=>{
  let resolve!:(data:CameraData)=>void;const f=fixture(false,()=>new Promise(yes=>{resolve=yes;}));
  const pending=f.provider.acquire(f.request);await assert.rejects(f.provider.acquire(f.request),/guarded-source-unavailable/);
  const rejected=assert.rejects(pending,/guarded-ring-acquisition-failed/);f.abort.abort();resolve(row(false));await rejected;
  assert.equal(f.metadataReads,1);assert.equal(f.tickets,0);assert.equal(f.provider.proveIdle(),true);f.gate.finishOpen(f.ticket,true);
});
test('privacy pause during metadata lookup is checked again before any child can be launched',async()=>{
  let resolve!:(data:CameraData)=>void;const f=fixture(false,()=>new Promise(yes=>{resolve=yes;}));
  const pending=f.provider.acquire(f.request);const rejected=assert.rejects(pending,/guarded-ring-acquisition-failed/);
  await f.gate.pause();resolve(row(false));await rejected;assert.equal(f.tickets,0);assert.equal(f.provider.proveIdle(),true);f.gate.finishOpen(f.ticket,true);
});

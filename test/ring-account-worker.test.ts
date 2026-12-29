import test from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import type {Duplex} from 'node:stream';
import {WorkerRpc} from '../src/worker-rpc.ts';
function child() {
  const process_=spawn(process.execPath,[fileURLToPath(new URL('../src/ring-account-worker.ts',import.meta.url))],{
    stdio:['ignore','pipe','pipe','pipe'],env:{HALO_CAPTURE_KIND:'account',HALO_CAMERA_ID:'200'},
  });
  let stdout='',stderr='';process_.stdout!.on('data',b=>{stdout+=b;});process_.stderr!.on('data',b=>{stderr+=b;});
  const done=new Promise<number|null>(resolve=>process_.once('close',resolve));
  const rpc=new WorkerRpc(process_.stdio[3] as Duplex);
  return{rpc,done,process_,get output(){return{stdout,stderr};}};
}
test('actual account worker starts inert, rejects selected without init and exits on private-pipe shutdown',{timeout:5000},async()=>{
  const c=child();try{await assert.rejects(c.rpc.call('selected'));assert.deepEqual(await c.rpc.call('shutdown'),{shutdownRequested:true});assert.equal(await c.done,0);assert.deepEqual(c.output,{stdout:'',stderr:''});}
  finally{c.rpc.close();c.process_.kill('SIGKILL');await c.done;}
});
test('actual account worker rejects cross-camera init before account access and exits',{timeout:5000},async()=>{
  const c=child();try{await assert.rejects(c.rpc.call('init',{expectedCamera:{name:'Generated',kind:'stickup_cam'},permit:{runId:'offline',cameraId:'999',allowAccountAccess:true},permitRemainingMs:1000,refreshToken:'FAKE-NEVER-USED',systemId:'offline',monitorEvents:false}));assert.equal(await c.done,1);assert.deepEqual(c.output,{stdout:'',stderr:''});}
  finally{c.rpc.close();c.process_.kill('SIGKILL');await c.done;}
});
test('actual account worker exits when its parent lifeline closes without opening an account',{timeout:5000},async()=>{
  const c=child();try{await assert.rejects(c.rpc.call('selected'));c.rpc.close();assert.equal(await c.done,22);assert.deepEqual(c.output,{stdout:'',stderr:''});}
  finally{c.process_.kill('SIGKILL');await c.done;}
});

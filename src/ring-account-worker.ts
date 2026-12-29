import {startupLimits} from './account-discovery.ts';
import type {ExpectedCamera} from './camera-inventory.ts';
import {Socket} from 'node:net';
import {fileURLToPath} from 'node:url';
import {resolve} from 'node:path';
import {WorkerRpc} from './worker-rpc.ts';
import {OneCameraRingAccount,createRingSdkAccountTransport} from './ring-account.ts';
import type {AccountCallbacks,RingAccountTransport,AccountPermit} from './ring-account.ts';
import type {Credentials} from '@eneris/push-receiver/dist/types.js';
import {SafetyError,systemClock} from './safety.ts';
import type {Clock} from './safety.ts';

type RpcPort=Pick<WorkerRpc,'call'|'handle'>;
export interface AccountWorkerInit {
  permit: Pick<AccountPermit,'runId'|'cameraId'|'allowAccountAccess'>;
  permitRemainingMs:number;
  refreshToken:string;
  systemId:string;
  monitorEvents:boolean;
  expectedCamera:ExpectedCamera;
  pushCredentials?:Credentials;
}
export interface AccountWorkerOptions {
  cameraId:string;
  exit(code:number):void;
  clock?:Clock;
  /** Only local test injection; the actual entrypoint always uses public Ring SDK bindings. */
  transport?:(options:AccountWorkerInit,callbacks:AccountCallbacks)=>RingAccountTransport;
}
const object=(value:unknown):Record<string,unknown>|undefined=>value!==null&&typeof value==='object'&&!Array.isArray(value)?value as Record<string,unknown>:undefined;
/** Installs only fixed selected-camera private-pipe methods. Construction and selected() are inert. */
export function installRingAccountWorker(rpc:RpcPort,options:AccountWorkerOptions) {
  if(!/^[1-9][0-9]{0,15}$/.test(options.cameraId)||!Number.isSafeInteger(Number(options.cameraId)))throw new SafetyError('invalid-account-camera');
  const clock=options.clock??systemClock;
  let account:OneCameraRingAccount|undefined,initialized=false,stopping=false,exited=false;
  let expiry=Infinity;
  const signalling=new Map<number,AbortController>();let lastSignallingId=0;
  let stopTask:Promise<void>|undefined;
  const exit=(code:number)=>{if(exited)return;exited=true;options.exit(code);};
  // Even a parent that opens the process but never sends init has a finite local idle lifetime.
  const idle=clock.setTimeout(()=>{void stop(1);},5000);
  const stop=(code:number):Promise<void>=>{
    if(stopTask)return stopTask;
    stopping=true;clock.clearTimeout(idle);
    for(const controller of signalling.values())controller.abort();
    stopTask=Promise.resolve().then(async()=>{
      let timer:unknown;
      try{await Promise.race([account?.close(),new Promise<void>(resolve=>{timer=clock.setTimeout(resolve,1000);})]);}
      catch{/* Only the parent process guard can prove complete SDK transport retirement. */}
      finally{clock.clearTimeout(timer);clock.setTimeout(()=>exit(code),10);}
    });return stopTask;
  };
  const call=async(method:string,body:unknown)=>{
    if(stopping)throw new SafetyError('account-worker-stopping');
    try{return await rpc.call(method,body,2000);}
    catch{void stop(1);throw new SafetyError('account-parent-unavailable');}
  };
  // One in flight regardless of how much unrelated push traffic arrives.
  // Count by fixed category, never queue messages, payloads or camera IDs.
  const counts = new Map<string, number>();
  let sending = false;
  const drain = async () => {
    if (sending) return;
    sending = true;
    try {
      while (!stopping && counts.size) {
        const [code, count] = counts.entries().next().value!;
        counts.delete(code);
        await rpc.call('diagnostic', { code, count }, 2000);
      }
    } catch { /* optional sample dropped; parent loss has its own shutdown hook */ }
    finally { sending = false; }
  };
  const diagnostic=(code:string)=>{
    if (!stopping && (counts.has(code) || counts.size < 32)) {
      counts.set(code, Math.min(Number.MAX_SAFE_INTEGER, (counts.get(code) ?? 0) + 1));
      void drain();
    }
    if(code==='account-transport-failed'||code==='account-closed')void stop(code==='account-closed'?0:1);
  };
  rpc.handle('init',async value=>{
    if(initialized||stopping)throw new SafetyError('account-already-initialized');
    initialized=true;clock.clearTimeout(idle);
    const raw=object(value),permit=object(raw?.permit);
    const expected=object(raw?.expectedCamera);
    if(!expected ||
        typeof expected.name !== 'string' || !expected.name || expected.name.length>128 ||
        typeof expected.kind !== 'string' || !/^[a-z0-9_.-]{1,100}$/i.test(expected.kind)) {
      void stop(1);throw new SafetyError('invalid-account-initialization');
    }
    if(!raw||!permit||permit.cameraId!==options.cameraId||permit.allowAccountAccess!==true
      ||typeof permit.runId!=='string'||permit.runId.length<1||permit.runId.length>128
      ||typeof raw.permitRemainingMs!=='number'||!Number.isFinite(raw.permitRemainingMs)||raw.permitRemainingMs<=0||raw.permitRemainingMs>600000
      ||typeof raw.refreshToken!=='string'||raw.refreshToken.length<1||raw.refreshToken.length>65536
      ||typeof raw.systemId!=='string'||raw.systemId.length<1||raw.systemId.length>128
      ||typeof raw.monitorEvents!=='boolean'){
      void stop(1);throw new SafetyError('invalid-account-initialization');
    }
    const init=raw as unknown as AccountWorkerInit;
    expiry=clock.now()+init.permitRemainingMs;
    const authorize=()=>{if(stopping||clock.now()>=expiry)throw new SafetyError('account-worker-lease-ended');};
    const transport=(callbacks:AccountCallbacks)=>{
      authorize();
      return options.transport?options.transport(init,callbacks):createRingSdkAccountTransport({
        refreshToken:init.refreshToken,systemId:init.systemId,pushCredentials:init.pushCredentials,callbacks,
        runtime:{assertAuthorized:authorize,sanitizedStdio:true,proveClosed:()=>false},
      });
    };
    account=new OneCameraRingAccount({permit:{runId:init.permit.runId,cameraId:options.cameraId,allowAccountAccess:true,expiresAtMs:expiry},
      clock,transport,expectedCamera:init.expectedCamera,monitorEvents:init.monitorEvents,maximumAttempts:1,startTimeoutMs:Math.min(startupLimits(init.monitorEvents).workerMs,init.permitRemainingMs),cleanupTimeoutMs:750,
      onEvent:event=>{void call('event',event).catch(()=>{});},
      onRefreshToken:async token=>{await call('refreshToken',{token});},
      onPushCredentials:async credentials=>{await call('pushCredentials',{credentials});},diagnostic});
    try{await account.start();authorize();return{data:account.selectedData,isDoorbot:account.isDoorbot};}
    catch {
      void stop(1);
      // Use the mandatory init response. Optional diagnostics can be queued
      // behind unrelated traffic and are deliberately dropped at shutdown.
      if (account.failedDiscovery) return {discoveryFailure: account.failedDiscovery};
      if (account.failedStartup) return {startupFailure: account.failedStartup};
      throw new SafetyError('account-initialization-failed');
    }
  });
  rpc.handle('selected',()=>{
    if(stopping||!account)throw new SafetyError('account-not-ready');
    return{data:account.selectedData,isDoorbot:account.isDoorbot};
  });
  rpc.handle('selectedCurrent',async value=>{
    const request=object(value);
    if(stopping||!account||request?.cameraId!==options.cameraId)throw new SafetyError('signalling-scope-denied');
    const id=request.requestId;
    if(typeof id!=='number'||!Number.isSafeInteger(id)||id<=lastSignallingId||signalling.size>=4)
      throw new SafetyError('signalling-request-denied');
    lastSignallingId=id;const controller=new AbortController();signalling.set(id,controller);
    try{
      const data=await account.refreshSelectedData({cameraId:options.cameraId,signal:controller.signal});
      if(stopping||controller.signal.aborted||clock.now()>=expiry)throw new SafetyError('signalling-cancelled');
      return{data,isDoorbot:account.isDoorbot};
    }finally{signalling.delete(id);}
  });
  rpc.handle('signalling',async value=>{
    const request=object(value);
    if(stopping||!account||request?.cameraId!==options.cameraId)throw new SafetyError('signalling-scope-denied');
    const id=request.requestId;
    if(typeof id!=='number'||!Number.isSafeInteger(id)||id<=lastSignallingId||signalling.size>=4)
      throw new SafetyError('signalling-request-denied');
    lastSignallingId=id;const controller=new AbortController();signalling.set(id,controller);
    try{
      const result=await account.requestSignallingTicket({cameraId:options.cameraId,signal:controller.signal});
      if(stopping||controller.signal.aborted||clock.now()>=expiry)throw new SafetyError('signalling-cancelled');
      return result;
    }finally{signalling.delete(id);}
  });
  rpc.handle('cancelSignalling',value=>{
    const id=object(value)?.requestId;
    if(typeof id!=='number'||!Number.isSafeInteger(id)||id<1)throw new SafetyError('invalid-signalling-cancel');
    const controller=signalling.get(id);controller?.abort();return{cancelled:!!controller};
  });
  rpc.handle('shutdown',()=>{void stop(0);return{shutdownRequested:true};});
  return {close:()=>stop(0),status:()=>({initialized,stopping,exited,account:account?.status()})};
}

// No account/device credentials are loaded at module import or process start.
if(process.argv[1]&&resolve(process.argv[1])===fileURLToPath(import.meta.url)) {
  if(process.env.HALO_CAPTURE_KIND!=='account'||!process.env.HALO_CAMERA_ID)process.exit(2);
  // Fixed codes preserve the failure class without exposing SDK error text.
  process.on('uncaughtException',()=>process.exit(20));
  process.on('unhandledRejection',()=>process.exit(21));
  process.on('SIGTERM',()=>process.exit(0));
  process.on('SIGINT',()=>process.exit(0));
  const socket=new Socket({fd:3,readable:true,writable:true});
  const rpc=new WorkerRpc(socket,()=>process.exit(22));
  installRingAccountWorker(rpc,{cameraId:process.env.HALO_CAMERA_ID,exit:code=>process.exit(code)});
}

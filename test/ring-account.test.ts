import test from 'node:test';
import assert from 'node:assert/strict';
import {Subject} from 'rxjs';
import {RingCamera,PushNotificationAction} from 'ring-client-api';
import type {CameraData} from 'ring-client-api';
import {startupLimits, isStartupFailure} from '../src/account-discovery.ts';
import {clientApi,appApi} from 'ring-client-api/rest-client';
import {OneCameraRingAccount,createRingSdkAccountTransport,decodeSelectedPush} from '../src/ring-account.ts';
import type {RingAccountTransport,AccountCallbacks,RingAccountOptions,SdkAccountBindings,SdkAccountTransportOptions} from '../src/ring-account.ts';
import type {Clock} from '../src/safety.ts';
class FakeClock implements Clock {
  time=0;next=0;timers=new Map<number,{at:number;callback:()=>void}>();now(){return this.time;}
  setTimeout(callback:()=>void,ms:number){const id=++this.next;this.timers.set(id,{at:this.time+ms,callback});return id;}
  clearTimeout(id:unknown){this.timers.delete(id as number);}
  async advance(ms:number){const end=this.time+ms;for(;;){const e=[...this.timers].filter(([,t])=>t.at<=end).sort((a,b)=>a[1].at-b[1].at)[0];if(!e)break;this.time=e[1].at;this.timers.delete(e[0]);e[1].callback();await flush();}this.time=end;await flush();}
}
const flush=async()=>{for(let n=0;n<60;n++)await Promise.resolve();};
const row=(id:number)=>({id,kind:'doorbell_v4',description:'Private camera name',settings:{live_view_disabled:false},alerts:{connection:'online'}} as unknown as CameraData);
const inventory=()=>({allCameras:[row(100),row(200),row(300)],doorbots:[row(100),row(200)],authorizedDoorbots:[]});
const notification=(id=200,ding='event-one')=>({message:{data:{android_config:JSON.stringify({category:PushNotificationAction.Motion}),
  data:JSON.stringify({device:{id},event:{ding:{id:ding,created_at:new Date(1700000000000).toISOString()}}})}}});
function fixture(patch:Partial<RingAccountOptions>={}) {
  const clock=new FakeClock();const events:unknown[]=[];const diagnostics:string[]=[];let factories=0,fetches=0,constructed:number[]=[],starts=0,closes=0,tickets=0,disconnected=0;
  let callbacks!:AccountCallbacks;let isClosed=false;
  const transport:RingAccountTransport={async fetchRingDevices(){fetches++;return inventory();},selectCamera(data,_isDoorbot,monitorEvents){if(!monitorEvents)return;constructed.push(data.id);return{disconnect(){disconnected++;}};},
    async startEvents(){starts++;},async requestSignallingTicket(){tickets++;return{ticket:'opaque-ticket'};},async close(){closes++;isClosed=true;},proveClosed:()=>isClosed};
  const account=new OneCameraRingAccount({permit:{runId:'test',cameraId:'200',expiresAtMs:10000,allowAccountAccess:true},clock,wallNow:()=>1700000000000,
    transport:c=>{callbacks=c;factories++;return transport;},onEvent:e=>events.push(e),onRefreshToken:async()=>{},onPushCredentials:async()=>{},diagnostic:c=>diagnostics.push(c),
    monitorEvents:true,startTimeoutMs:500,cleanupTimeoutMs:50,retryDelayMs:10,maximumAttempts:2,...patch});
  return{account,transport,clock,events,diagnostics,get callbacks(){return callbacks;},get counts(){return{factories,fetches,constructed,starts,closes,tickets,disconnected};}};
}
test('account construction and absent permit cause no SDK/account access',async()=>{
  const f=fixture({permit:undefined});assert.equal(f.counts.factories,0);await assert.rejects(f.account.start(),/permit-required/);assert.equal(f.counts.factories,0);await f.account.close();
});
test('raw inventory selects exactly one camera before construction and init never asks for media',async()=>{
  const f=fixture();await f.account.start();assert.deepEqual(f.counts.constructed,[200]);assert.equal(f.counts.tickets,0);assert.equal(f.account.selectedData.id,200);assert.equal(f.account.isDoorbot,true);
  const data=f.account.selectedData;data.id=999;assert.equal(f.account.selectedData.id,200);await f.account.close();assert.equal(f.counts.disconnected,1);assert.equal(f.account.status().state,'closed');
});
test('missing or duplicate selected inventory never constructs any camera',async()=>{
  for(const rows of [[row(100)],[row(200),row(200)]]){const f=fixture();f.transport.fetchRingDevices=async()=>({...inventory(),allCameras:rows});await assert.rejects(f.account.start(),/start-failed/);assert.deepEqual(f.counts.constructed,[]);assert.equal(f.counts.closes,1);}
});
test('push dispatch selects exact camera, rejects duplicates and never requests video',async()=>{
  const f=fixture();await f.account.start();f.callbacks.notification(notification(100));f.callbacks.notification(notification());f.callbacks.notification(notification());
  assert.equal(f.events.length,1);assert.equal(f.counts.tickets,0);assert.ok(f.diagnostics.includes('event-wrong-camera'));assert.ok(f.diagnostics.includes('event-duplicate'));
  assert.ok(!JSON.stringify(f.diagnostics).includes('Private camera'));await f.account.close();f.callbacks.notification(notification(200,'late'));assert.equal(f.events.length,1);
});
test('push parsing bounds malformed data and unsafe numeric identifiers',()=>{
  assert.equal(decodeSelectedPush({message:{data:{x:'x'.repeat(40000)}}},'200',0,1700000000000).accepted,false);
  assert.equal(decodeSelectedPush({message:{data:{data:{device:{id:200}}}}},'200',0,1700000000000).accepted,false);
  assert.equal(decodeSelectedPush(notification(9007199254740992),'200',0,1700000000000).accepted,false);
});
test('signalling is exact-camera only and token material is never diagnostic output',async()=>{
  const f=fixture();await f.account.start();await assert.rejects(f.account.requestSignallingTicket({cameraId:'100',signal:new AbortController().signal}),/scope-denied/);
  assert.equal(f.counts.tickets,0);assert.deepEqual(await f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal}),{ticket:'opaque-ticket'});
  assert.equal(f.counts.tickets,1);assert.ok(!JSON.stringify(f.diagnostics).includes('opaque-ticket'));await f.account.close();
});
test('failed startup retries only after closure proof and cooldown within original deadline',async()=>{
  const f=fixture();let attempts=0;f.transport.fetchRingDevices=async()=>{if(++attempts===1)throw new Error('private transport detail');return inventory();};
  const starting=f.account.start();await flush();assert.equal(attempts,1);await f.clock.advance(9);assert.equal(attempts,1);await f.clock.advance(1);await starting;
  assert.equal(attempts,2);assert.equal(f.counts.closes,1);assert.equal(f.counts.constructed.length,1);await f.account.close();assert.equal(f.counts.closes,2);
});
test('unproved failed-attempt cleanup quarantines without a retry',async()=>{
  const f=fixture();f.transport.fetchRingDevices=async()=>{throw new Error('network');};f.transport.proveClosed=()=>false;
  await assert.rejects(f.account.start(),/start-failed/);assert.equal(f.counts.factories,1);assert.equal(f.account.status().state,'quarantined');
});
test('expired account lease closes events without any media demand or automatic restart',async()=>{
  const f=fixture({permit:{runId:'test',cameraId:'200',expiresAtMs:100,allowAccountAccess:true}});await f.account.start();await f.clock.advance(100);
  assert.equal(f.counts.closes,1);assert.equal(f.account.status().state,'closed');assert.equal(f.counts.tickets,0);f.callbacks.notification(notification());assert.equal(f.events.length,0);
});
test('closing during discovery never constructs the late returned camera',async()=>{
  const f=fixture();let resolve!:(v:ReturnType<typeof inventory>)=>void;f.transport.fetchRingDevices=()=>new Promise(yes=>{resolve=yes;});
  const started=f.account.start();const rejected=assert.rejects(started,/start-failed/);await flush();const closed=f.account.close();resolve(inventory());await closed;await rejected;
  assert.deepEqual(f.counts.constructed,[]);assert.equal(f.counts.closes,1);
});
test('hanging transport close is bounded and cleanup remains unproved',async()=>{
  const f=fixture();await f.account.start();f.transport.close=()=>new Promise(()=>{});const closing=f.account.close();const rejected=assert.rejects(closing,/closure-unproved/);
  await flush();await f.clock.advance(50);await rejected;assert.equal(f.account.status().state,'quarantined');await assert.rejects(f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal}));
});
test('secret persistence failure closes the account with only fixed-code diagnostics',async()=>{
  const f=fixture({onRefreshToken:async()=>{throw new Error('SECRET-PASSWORD');}});await f.account.start();await assert.rejects(f.callbacks.refreshToken('SECRET-TOKEN'));await flush();
  assert.equal(f.account.status().state,'closed');assert.ok(!JSON.stringify(f.diagnostics).includes('SECRET'));
});
test('overlapping credential updates persist in arrival order and shutdown drains the latest value',async()=>{
  const started:string[]=[],stored:string[]=[];let release!:(()=>void);
  const firstWrite=new Promise<void>(resolve=>{release=resolve;});
  const f=fixture({onRefreshToken:async token=>{started.push(token);if(token==='OLDER-FAKE-TOKEN')await firstWrite;stored.push(token);}});
  await f.account.start();
  const older=f.callbacks.refreshToken('OLDER-FAKE-TOKEN'),newer=f.callbacks.refreshToken('NEWER-FAKE-TOKEN');
  await flush();assert.deepEqual(started,['OLDER-FAKE-TOKEN']);
  const closing=f.account.close();await flush();assert.deepEqual(stored,[]);
  release();await Promise.all([older,newer,closing]);
  assert.deepEqual(stored,['OLDER-FAKE-TOKEN','NEWER-FAKE-TOKEN']);
  assert.equal(f.account.status().state,'closed');assert.equal(f.counts.tickets,0);
});

function sdkFixture(withReceiver=true) {
  const onRefreshTokenUpdated=new Subject<{newRefreshToken:string}>(),onSession=new Subject();
  const requests:Array<{url:string;method?:string;json?:object}>=[];const credentials:unknown[]=[];const events:unknown[]=[];const secrets:string[]=[];const diagnostics:string[]=[];
  const listeners=new Map<string,(value:any)=>void>();let destroyed=0,apiCreated=0,camerasCreated=0,pushReceiversCreated=0,inventoryReads=0;
  let currentInventory=inventory();
  const rest={onSession,baseSessionMetadata:{api_version:11,device_model:'prototype'},clearTimeouts(){},async request(input:{url:string;method?:string;json?:object}){if(input.url===clientApi('ring_devices')){
    inventoryReads++;
    return {doorbots:currentInventory.allCameras.slice(0,2),stickup_cams:currentInventory.allCameras.slice(2),authorized_doorbots:currentInventory.authorizedDoorbots};
  }
  requests.push(input);return input.url===appApi('clap/ticket/request/signalsocket')?{ticket:'PRIVATE-TICKET'}:{};}};
  const push={whenReady:Promise.resolve(),fcmToken:'PRIVATE-FCM',onNotification(fn:(v:any)=>void){listeners.set('message',fn);return()=>listeners.delete('message');},
    onCredentialsChanged(fn:(v:any)=>void){listeners.set('credentials',fn);return()=>listeners.delete('credentials');},on(name:string,fn:(v:any)=>void){listeners.set(name,fn);return()=>listeners.delete(name);},async connect(){},destroy(){destroyed++;}};
  const bindings={createApi(){apiCreated++;return{restClient:rest,onRefreshTokenUpdated,disconnect(){}};},createPush:withReceiver ? (config:object)=>{
    assert.deepEqual(Object.keys(config).sort(),['credentials','debug']);
    pushReceiversCreated++;return push;
  } : undefined,
    createCamera(data:CameraData,isDoorbot:boolean,scoped:any){camerasCreated++;return new RingCamera(data,isDoorbot,scoped,true);}} as unknown as SdkAccountBindings;
  let failures=0;
  const callbacks:AccountCallbacks={notification:e=>events.push(e),failure(){failures++;},diagnostic:c=>diagnostics.push(c),async refreshToken(t){secrets.push(t);},async pushCredentials(c){credentials.push(c);}};
  const transport=createRingSdkAccountTransport({refreshToken:'FAKE-NOT-A-CREDENTIAL',systemId:'synthetic-host',runtime:{assertAuthorized(){},sanitizedStdio:true,proveClosed:()=>true},bindings,callbacks});
  return{transport,rest,requests,listeners,onSession,onRefreshTokenUpdated,events,secrets,credentials,push,diagnostics,
    setInventory(value:ReturnType<typeof inventory>){currentInventory=value;},
    get counts(){return{destroyed,apiCreated,camerasCreated,pushReceiversCreated,inventoryReads,failures};}};
}
test('missing push binding prevents event subscriptions while offline inventory remains usable',async()=>{
  const f=sdkFixture(false);
  try {
    const raw=await f.transport.fetchRingDevices(new AbortController().signal);
    assert.throws(()=>f.transport.selectCamera(raw.allCameras[1] as CameraData,true,true),/account-push-binding-required/);
    assert.equal(f.transport.selectCamera(raw.allCameras[1] as CameraData,true,false),undefined);
    assert.equal(f.counts.camerasCreated,0);
    assert.equal(f.counts.pushReceiversCreated,0);
    assert.deepEqual(f.requests,[]);
  } finally {await f.transport.close();}
});
test('actual SDK camera constructor integration subscribes only selected ID and push registration uses public API',async()=>{
  const f=sdkFixture();const raw=await f.transport.fetchRingDevices(new AbortController().signal);assert.equal(f.counts.camerasCreated,0);
  f.transport.selectCamera(raw.allCameras[1] as CameraData,true,true);await f.transport.startEvents(new AbortController().signal);
  assert.equal(f.counts.camerasCreated,1);assert.deepEqual(f.requests.map(r=>r.url),[clientApi('doorbots/200/subscribe'),clientApi('doorbots/200/motions_subscribe'),clientApi('device')]);
  assert.deepEqual(f.diagnostics,['account-device-list-started','account-event-subscriptions-started','account-push-connection-started','account-push-ready','account-push-registration-started']);
  f.listeners.get('message')!(notification());assert.equal(f.events.length,1);f.onRefreshTokenUpdated.next({newRefreshToken:'updated-private-token'});await flush();assert.deepEqual(f.secrets,['updated-private-token']);
  await f.transport.requestSignallingTicket(new AbortController().signal);assert.equal(f.requests.at(-1)!.url,appApi('clap/ticket/request/signalsocket'));assert.equal(f.requests.at(-1)!.json,undefined);
  await f.transport.close();assert.equal(await f.transport.proveClosed(),true);assert.equal(f.listeners.size,0);
});
test('a push receiver retry that bypasses disconnect does not reconnect or register again',async()=>{
  const f=sdkFixture();
  let connections=0;
  f.push.connect=async()=>{connections++;};
  try {
    f.transport.selectCamera(row(200),true,true);
    await f.transport.startEvents(new AbortController().signal);
    await f.push.connect();
    assert.equal(connections,1);
    assert.equal(f.counts.failures,1);
    assert.equal(f.counts.destroyed,1);
    assert.equal(f.requests.filter(row=>row.url===clientApi('device')).length,1);
    assert.equal(f.diagnostics.at(-1),'account-push-reconnect-blocked');
  } finally {await f.transport.close();}
});
test('session renewal re-registers only selected subscriptions and push token',async()=>{
  const f=sdkFixture();f.transport.selectCamera(row(200),true,true);await f.transport.startEvents(new AbortController().signal);f.onSession.next({});await flush();
  assert.deepEqual(f.requests.slice(-3).map(r=>r.url),[clientApi('doorbots/200/subscribe'),clientApi('doorbots/200/motions_subscribe'),clientApi('device')]);await f.transport.close();
});
test('late push connection after shutdown is destroyed again and cannot register device token',async()=>{
  const f=sdkFixture();let resolve!:()=>void;f.push.connect=()=>new Promise<void>(yes=>{resolve=yes;});f.transport.selectCamera(row(200),true,true);
  const opening=f.transport.startEvents(new AbortController().signal);const rejected=assert.rejects(opening);await flush();await f.transport.close();assert.equal(await f.transport.proveClosed(),false);
  resolve();await rejected;await flush();assert.ok(f.counts.destroyed>=2);assert.equal(f.requests.some(r=>r.url===clientApi('device')),false);assert.equal(await f.transport.proveClosed(),true);
});
test('actual transport refuses missing supervised-runtime guard before constructing any SDK account',()=>{
  assert.throws(()=>createRingSdkAccountTransport({refreshToken:'unused',systemId:'unused'} as SdkAccountTransportOptions),/supervised-account-runtime-required/);
});

// The worker's injected tests use only these fake transports; child-process tests never send a valid init.
const {installRingAccountWorker}=await import('../src/ring-account-worker.ts');
class FakeRpc {
  handlers=new Map<string,(body:unknown)=>unknown|Promise<unknown>>();calls:Array<{method:string;body:unknown}>=[];
  handle(method:string,handler:(body:unknown)=>unknown|Promise<unknown>){this.handlers.set(method,handler);}
  async call<T>(method:string,body?:unknown):Promise<T>{this.calls.push({method,body});return undefined as T;}
  async invoke(method:string,body?:unknown){const handler=this.handlers.get(method);if(!handler)throw new Error('missing handler');return handler(body);}
}
const workerInit=()=>({expectedCamera:{name:'Private camera name',kind:'doorbell_v4'},permit:{runId:'offline-run',cameraId:'200',allowAccountAccess:true},permitRemainingMs:1000,refreshToken:'FAKE-TEST-ONLY',systemId:'offline-host',monitorEvents:true});
function workerFixture() {
  const rpc=new FakeRpc(),clock=new FakeClock(),exits:number[]=[];let factories=0,tickets=0,callbacks!:AccountCallbacks;
  const transport:RingAccountTransport={async fetchRingDevices(){return inventory();},selectCamera(_data,_isDoorbot,monitorEvents){if(monitorEvents)return{disconnect(){}};},async startEvents(){},
    async requestSignallingTicket(){tickets++;return{ticket:'FAKE-PRIVATE-TICKET'};},async close(){},proveClosed:()=>true};
  const worker=installRingAccountWorker(rpc,{cameraId:'200',clock,exit:c=>exits.push(c),transport:(_init,c)=>{factories++;callbacks=c;return transport;}});
  return{rpc,clock,worker,transport,exits,get factories(){return factories;},get tickets(){return tickets;},get callbacks(){return callbacks;}};
}
test('account worker admits one selected init and exposes no general REST method',async()=>{
  const f=workerFixture();assert.equal(f.factories,0);assert.deepEqual([...f.rpc.handlers.keys()],['init','selected','selectedCurrent','signalling','cancelSignalling','shutdown']);
  await assert.rejects(f.rpc.invoke('selected'));const result=await f.rpc.invoke('init',workerInit()) as {data:CameraData};assert.equal(result.data.id,200);assert.equal(f.factories,1);assert.equal(f.tickets,0);
  await assert.rejects(f.rpc.invoke('init',workerInit()),/already-initialized/);await assert.rejects(f.rpc.invoke('signalling',{cameraId:'100'}),/scope-denied/);
  assert.deepEqual(await f.rpc.invoke('signalling',{cameraId:'200',requestId:1}),{ticket:'FAKE-PRIVATE-TICKET'});assert.equal(f.tickets,1);
  await f.rpc.invoke('shutdown');await flush();await f.clock.advance(10);assert.deepEqual(f.exits,[0]);
});
test('Live View-only worker selects and rechecks privacy through the SDK binding without push or subscriptions',async()=>{
  const sdk=sdkFixture(),rpc=new FakeRpc(),clock=new FakeClock();
  const worker=installRingAccountWorker(rpc,{cameraId:'200',clock,exit(){},transport:()=>sdk.transport});
  try {
    const selected=await rpc.invoke('init',{...workerInit(),monitorEvents:false}) as {data:CameraData};
    assert.equal(selected.data.id,200);
    assert.equal(sdk.counts.inventoryReads,1);
    assert.equal(sdk.requests.length,0);
    assert.equal(sdk.counts.camerasCreated,0);
    assert.equal(sdk.counts.pushReceiversCreated,0);
    await assert.rejects(sdk.transport.startEvents(new AbortController().signal),/account-events-not-authorized/);
    sdk.onSession.next({});await flush();assert.equal(sdk.requests.length,0);
    await assert.rejects(rpc.invoke('signalling',{cameraId:'100',requestId:1}),/scope-denied/);
    const privateInventory=inventory();privateInventory.allCameras[1].settings.live_view_disabled=true;
    sdk.setInventory(privateInventory);
    await assert.rejects(rpc.invoke('signalling',{cameraId:'200',requestId:1}),/signalling-request-failed/);
    assert.equal(sdk.counts.inventoryReads,2);assert.equal(sdk.requests.length,0);
    sdk.setInventory(inventory());
    assert.deepEqual(await rpc.invoke('signalling',{cameraId:'200',requestId:2}),{ticket:'PRIVATE-TICKET'});
    assert.equal(sdk.counts.inventoryReads,3);
    assert.deepEqual(sdk.requests.map(r=>r.url),[appApi('clap/ticket/request/signalsocket')]);
    assert.equal(sdk.counts.camerasCreated,0);
    assert.equal(sdk.counts.pushReceiversCreated,0);
  } finally {await worker.close();await clock.advance(10);}
});
test('worker mismatched camera or excessive relative lifetime never invokes SDK transport',async()=>{
  for(const patch of [{expectedCamera:undefined},{expectedCamera:{name:'bad'}},{permit:{runId:'offline',cameraId:'100',allowAccountAccess:true}},{permitRemainingMs:600001},{permitRemainingMs:NaN},{monitorEvents:undefined},{monitorEvents:'false'}]){
    const f=workerFixture();await assert.rejects(f.rpc.invoke('init',{...workerInit(),...patch}),/invalid-account-initialization/);assert.equal(f.factories,0);await flush();await f.clock.advance(10);assert.deepEqual(f.exits,[1]);
  }
});
test('worker forwards only private-pipe credential callbacks and selected normalized event',async()=>{
  const f=workerFixture();await f.rpc.invoke('init',workerInit());await f.callbacks.refreshToken('TEST-ROTATED-TOKEN');
  await f.callbacks.pushCredentials({opaque:'TEST-CREDENTIALS'} as any);const n=notification();const data=JSON.parse(n.message.data.data);data.event.ding.created_at=new Date().toISOString();n.message.data.data=JSON.stringify(data);
  f.callbacks.notification(n);await flush();
  assert.ok(f.rpc.calls.some(c=>c.method==='refreshToken'&&(c.body as any).token==='TEST-ROTATED-TOKEN'));
  assert.ok(f.rpc.calls.some(c=>c.method==='pushCredentials'));assert.ok(f.rpc.calls.some(c=>c.method==='event'&&(c.body as any).cameraId==='200'));
  assert.ok(!JSON.stringify(f.rpc.calls.filter(c=>c.method==='diagnostic')).includes('TOKEN'));assert.equal(f.tickets,0);await f.worker.close();await f.clock.advance(10);
});
test('worker relative lease expiry stops events and idle worker exits without SDK construction',async()=>{
  const f=workerFixture();await f.rpc.invoke('init',{...workerInit(),permitRemainingMs:100});await f.clock.advance(100);await f.clock.advance(10);assert.deepEqual(f.exits,[1]);
  const idle=workerFixture();await idle.clock.advance(5000);await idle.clock.advance(10);assert.equal(idle.factories,0);assert.deepEqual(idle.exits,[1]);
});

test('every signalling demand rechecks current Ring privacy without constructing more cameras',async()=>{
  const f=fixture();await f.account.start();let current=inventory();
  f.transport.fetchRingDevices=async()=>current;
  (current.allCameras[1].settings as unknown as {live_view_disabled:boolean}).live_view_disabled=true;
  await assert.rejects(f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal}),/signalling-request-failed/);
  assert.equal(f.counts.tickets,0);assert.deepEqual(f.counts.constructed,[200]);
  current=inventory();await f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal});assert.equal(f.counts.tickets,1);
  current={...inventory(),allCameras:[row(100),row(300)]};await assert.rejects(f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal}));
  assert.equal(f.counts.tickets,1);assert.deepEqual(f.counts.constructed,[200]);await f.account.close();
});
test('fresh selected metadata reflects privacy changes without signalling or constructing more cameras',async()=>{
  const f=fixture();let current=inventory();current.allCameras[1].settings.live_view_disabled=true;f.transport.fetchRingDevices=async()=>current;
  await f.account.start();assert.equal(f.account.selectedData.settings.live_view_disabled,true);
  current=inventory();const data=await f.account.refreshSelectedData({cameraId:'200',signal:new AbortController().signal});
  assert.equal(data.settings.live_view_disabled,false);assert.equal(f.account.selectedData.settings.live_view_disabled,false);
  data.settings.live_view_disabled=true;assert.equal(f.account.selectedData.settings.live_view_disabled,false);
  await assert.rejects(f.account.refreshSelectedData({cameraId:'100',signal:new AbortController().signal}),/scope-denied/);
  assert.equal(f.counts.tickets,0);assert.deepEqual(f.counts.constructed,[200]);await f.account.close();
});
test('cancellation during fresh privacy lookup cannot request a signalling ticket afterward',async()=>{
  const f=fixture();await f.account.start();let resolve!:(v:ReturnType<typeof inventory>)=>void;
  f.transport.fetchRingDevices=()=>new Promise(yes=>{resolve=yes;});const abort=new AbortController();
  const pending=f.account.requestSignallingTicket({cameraId:'200',signal:abort.signal});const rejected=assert.rejects(pending,/signalling-request-failed/);
  abort.abort();resolve(inventory());await rejected;assert.equal(f.counts.tickets,0);await f.account.close();
});

test('correlated worker cancellation during fresh lookup prevents ticket creation and rejects replay',async()=>{
  const f=workerFixture();await f.rpc.invoke('init',workerInit());let resolve!:(v:ReturnType<typeof inventory>)=>void,receivedSignal!:AbortSignal;
  f.transport.fetchRingDevices=signal=>{receivedSignal=signal;return new Promise(yes=>{resolve=yes;});};
  const pending=f.rpc.invoke('signalling',{cameraId:'200',requestId:1});const rejected=assert.rejects(pending,/signalling-request-failed/);
  await flush();assert.equal(receivedSignal.aborted,false);
  assert.deepEqual(await f.rpc.invoke('cancelSignalling',{requestId:1}),{cancelled:true});assert.equal(receivedSignal.aborted,true);
  resolve(inventory());await rejected;assert.equal(f.tickets,0);
  await assert.rejects(f.rpc.invoke('signalling',{cameraId:'200',requestId:1}),/signalling-request-denied/);
  assert.deepEqual(await f.rpc.invoke('cancelSignalling',{requestId:1}),{cancelled:false});await f.worker.close();await f.clock.advance(10);
});
test('correlated metadata refresh is selected-only, cancellable and shares the bounded request sequence',async()=>{
  const f=workerFixture();await f.rpc.invoke('init',workerInit());let resolve!:(v:ReturnType<typeof inventory>)=>void,receivedSignal!:AbortSignal;
  f.transport.fetchRingDevices=signal=>{receivedSignal=signal;return new Promise(yes=>{resolve=yes;});};
  const pending=f.rpc.invoke('selectedCurrent',{cameraId:'200',requestId:1});const rejected=assert.rejects(pending,/selected-data-request-failed/);
  await flush();await f.rpc.invoke('cancelSignalling',{requestId:1});assert.equal(receivedSignal.aborted,true);resolve(inventory());await rejected;
  await assert.rejects(f.rpc.invoke('selectedCurrent',{cameraId:'100',requestId:2}),/scope-denied/);
  await assert.rejects(f.rpc.invoke('signalling',{cameraId:'200',requestId:1}),/signalling-request-denied/);
  f.transport.fetchRingDevices=async()=>inventory();const current=await f.rpc.invoke('selectedCurrent',{cameraId:'200',requestId:2}) as {data:CameraData};
  assert.equal(current.data.id,200);assert.equal(f.tickets,0);await f.worker.close();await f.clock.advance(10);
});
test('late ticket after correlated cancellation is never returned by worker',async()=>{
  const f=workerFixture();await f.rpc.invoke('init',workerInit());let resolve!:(v:{ticket:string})=>void;
  f.transport.requestSignallingTicket=()=>new Promise(yes=>{resolve=yes;});
  const pending=f.rpc.invoke('signalling',{cameraId:'200',requestId:1});const rejected=assert.rejects(pending,/signalling-request-failed|signalling-cancelled/);
  await flush();await f.rpc.invoke('cancelSignalling',{requestId:1});resolve({ticket:'FAKE-LATE-PRIVATE'});await rejected;
  await f.worker.close();await f.clock.advance(10);
});
test('signalling request ownership is bounded at four and shutdown aborts every pending lookup',async()=>{
  const f=workerFixture();await f.rpc.invoke('init',workerInit());const signals:AbortSignal[]=[],resolves:Array<(v:ReturnType<typeof inventory>)=>void>=[];
  f.transport.fetchRingDevices=signal=>{signals.push(signal);return new Promise(yes=>resolves.push(yes));};
  const pending=[1,2,3,4].map(requestId=>f.rpc.invoke('signalling',{cameraId:'200',requestId}));
  const rejected=pending.map(p=>assert.rejects(p,/signalling-request-failed/));await flush();
  await assert.rejects(f.rpc.invoke('signalling',{cameraId:'200',requestId:5}),/signalling-request-denied/);assert.equal(signals.length,4);
  const closing=f.worker.close();assert.ok(signals.every(signal=>signal.aborted));resolves.forEach(resolve=>resolve(inventory()));await Promise.all(rejected);await closing;
  assert.equal(f.tickets,0);await f.clock.advance(10);
});

test('unrelated event bursts coalesce behind one outstanding diagnostic and leave control available', async () => {
  const f = workerFixture();
  await f.rpc.invoke('init', workerInit());
  await flush();
  f.rpc.calls.length = 0;
  let resume!: () => void;
  const paused = new Promise<void>(resolve => { resume = resolve; });
  const send = f.rpc.call.bind(f.rpc);
  f.rpc.call = async <T>(method: string, body?: unknown) => {
    const result = send<T>(method, body);
    if (method === 'diagnostic') await paused;
    return result;
  };
  const unrelated = notification(300);
  for (let i = 0; i < 10_000; ++i) f.callbacks.notification(unrelated);
  assert.equal(f.rpc.calls.length, 1);
  assert.equal(f.rpc.calls[0].method, 'diagnostic');
  await f.callbacks.refreshToken('TEST-ONLY');
  assert.equal(f.rpc.calls[1].method, 'refreshToken');
  resume();
  await flush();
  assert.deepEqual(f.rpc.calls.filter(c => c.method === 'diagnostic').map(c => c.body), [
    {code:'event-wrong-camera', count:1}, {code:'event-wrong-camera', count:9999},
  ]);
  assert.equal(f.worker.status().stopping, false);
  assert.equal(f.tickets, 0);
  assert.equal(f.rpc.calls.some(c => c.method === 'event'), false);
  await f.worker.close();
  await f.clock.advance(10);
  assert.deepEqual(f.exits, [0]);
});

test('failed discovery survives supervised retirement, even with pending diagnostics', async () => {
  const cases: [unknown, string][] = [
    [new Error('Refresh token is not valid.  Unable to authenticate with Ring servers.  PRIVATE'), 'account-refresh-failed'],
    [{response: {status: 401, body: 'PRIVATE'}}, 'account-inventory-unauthorized'],
    [{response: {status: 403}}, 'account-inventory-forbidden'],
    [{response: {status: 429}}, 'account-inventory-rate-limited'],
    [{response: {status: 503}}, 'account-inventory-unavailable'],
    [{cause: {code: 'ENOTFOUND'}}, 'account-inventory-dns'],
    [{code: 'ETIMEDOUT'}, 'account-inventory-timeout'],
    [{code: 'ECONNRESET'}, 'account-inventory-network'],
    [new Error('PRIVATE'), 'account-inventory-failed'],
    [{get response() { throw new Error('PRIVATE'); }}, 'account-inventory-failed'],
  ];
  for (const [error, reason] of cases) {
    const f = workerFixture();
    let reads = 0;
    f.rpc.call = async () => new Promise<never>(() => {});
    f.transport.fetchRingDevices = async () => { reads++; throw error; };
    f.transport.proveClosed = () => false;
    const result = await f.rpc.invoke('init', workerInit());
    assert.deepEqual(result, {discoveryFailure: reason});
    assert.equal(reads, 1);
    assert.equal(f.tickets, 0);
    await assert.rejects(f.rpc.invoke('selected'), /not-ready/);
    await flush(); await f.clock.advance(10);
    assert.deepEqual(f.exits, [1]);
  }
});

test('missing camera and invalid inventory are distinct from account failure', async () => {
  for (const [rows, reason] of [
    [[], 'account-camera-missing-or-ambiguous'],
    [[{id: 200, description: 'PRIVATE'}], 'account-inventory-invalid'],
  ] as const) {
    const f = workerFixture();
    f.transport.fetchRingDevices = async () => ({...inventory(), allCameras: [...rows]});
    assert.deepEqual(await f.rpc.invoke('init', workerInit()), {discoveryFailure: reason});
    assert.equal(f.tickets, 0);
    await f.worker.close(); await f.clock.advance(10);
  }
});

test('later push failure cannot be misclassified as inventory or refresh failure', async () => {
  const f = workerFixture();
  f.transport.startEvents = async () => { throw {response: {status: 401}}; };
  assert.deepEqual(await f.rpc.invoke('init', workerInit()), {startupFailure:'account-event-subscriptions-failed'});
  assert.equal(f.tickets, 0);
  await f.worker.close(); await f.clock.advance(10);
});

test('SDK construction failure is not reported as a request to Ring', async () => {
  const rpc = new FakeRpc(), clock = new FakeClock(), exits: number[] = [];
  installRingAccountWorker(rpc, {cameraId: '200', clock, exit: c => exits.push(c),
    transport: () => { throw new Error('PRIVATE'); }});
  assert.deepEqual(await rpc.invoke('init', workerInit()), {discoveryFailure: 'account-transport-setup-failed'});
  assert.ok(!JSON.stringify(rpc.calls).includes('account-inventory-started'));
  await flush(); await clock.advance(10);
  assert.deepEqual(exits, [1]);
});

test('mismatched expected identity stops before subscriptions or push, even with the right ID', async()=>{
  for (const expectedCamera of [{name:'renamed',kind:'doorbell_v4'}, {name:'Private camera name',kind:'unknown'}]) {
    const f=fixture({expectedCamera});
    await assert.rejects(f.account.start());
    assert.equal(f.account.failedDiscovery,'account-camera-identity-changed');
    assert.deepEqual(f.counts.constructed,[]);
    assert.equal(f.counts.starts,0);
    assert.equal(f.counts.tickets,0);
    await f.account.close();
  }
});

test('fresh privacy read refuses changed identity before any signalling request', async()=>{
  const f=fixture();
  await f.account.start();
  const other=inventory();
  other.allCameras[1].description='changed';
  f.transport.fetchRingDevices=async()=>other;
  await assert.rejects(f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal}));
  assert.equal(f.counts.tickets,0);
  await f.account.close();
});

test('the observed slow startup leaves enough time to complete push login and registration while disarmed', async () => {
  const f = workerFixture();
  const wait = (ms:number) => new Promise<void>(resolve => f.clock.setTimeout(resolve,ms));
  f.transport.fetchRingDevices = async () => { await wait(8924); return inventory(); };
  f.transport.startEvents = async () => {
    await wait(2148);
    f.callbacks.diagnostic?.('account-push-connection-started');
    await wait(3000);
    f.callbacks.diagnostic?.('account-push-registration-started');
    await wait(2000);
  };
  const pending = f.rpc.invoke('init', {...workerInit(), permitRemainingMs:300000});
  await flush();
  await f.clock.advance(11072);
  assert.ok(f.rpc.calls.some(c => (c.body as any).code === 'account-push-connection-started'));
  await f.clock.advance(3928);
  assert.equal(f.worker.status().account?.state,'starting');
  assert.equal(f.tickets,0);
  await f.clock.advance(1072);
  const result = await pending as {data:CameraData};
  assert.equal(result.data.id,200);
  assert.equal(f.worker.status().account?.state,'ready');
  assert.equal(f.factories,1);
  assert.equal(f.tickets,0);
  assert.deepEqual(f.exits,[]);
  await f.worker.close(); await f.clock.advance(10);
  assert.deepEqual(f.exits,[0]);
});

test('the former shared deadline reproduces the observed 13.75 s setup stop on a pending push login', async () => {
  const f = fixture({permit:{runId:'generated',cameraId:'200',expiresAtMs:300000,allowAccountAccess:true},
    startTimeoutMs:13000,cleanupTimeoutMs:750,maximumAttempts:1});
  f.transport.startEvents = async () => {
    await new Promise<void>(resolve => f.clock.setTimeout(resolve,11072));
    f.callbacks.diagnostic?.('account-push-connection-started');
    await new Promise<never>(()=>{});
  };
  const rejected = assert.rejects(f.account.start(),/start-failed/);
  await flush(); await f.clock.advance(13000);
  assert.equal(f.account.failedStartup,'account-push-connection-timeout');
  assert.equal(f.counts.closes,1);
  await f.clock.advance(749);
  assert.equal(f.account.status().state,'starting');
  await f.clock.advance(1); await rejected;
  assert.equal(f.account.status().state,'quarantined');
  assert.equal(f.counts.tickets,0);
});

test('stalled event startup has a hard total bound and reports its original stage despite stalled cleanup and telemetry', async () => {
  for (const stage of ['event-subscriptions','push-connection','push-registration']) {
    const f=workerFixture();
    f.rpc.call=async()=>new Promise<never>(()=>{});
    f.transport.startEvents=async()=>{
      f.callbacks.diagnostic?.('account-'+stage+'-started');
      return new Promise<never>(()=>{});
    };
    const pending=f.rpc.invoke('init',{...workerInit(),permitRemainingMs:300000});
    await flush(); await f.clock.advance(29999);
    assert.equal(f.worker.status().account?.state,'starting');
    await f.clock.advance(751);
    const result=await pending;
    assert.deepEqual(result,{startupFailure:'account-'+stage+'-timeout'});
    assert.equal(f.factories,1); assert.equal(f.tickets,0);
    await f.clock.advance(10);
    assert.deepEqual(f.exits,[1]);
  }
  assert.ok(!isStartupFailure('account-push-connection-PRIVATE'));
  assert.ok(isStartupFailure('account-push-connection-timeout'));
  assert.deepEqual(startupLimits(false),{workerMs:13000,rpcMs:15000});
  assert.deepEqual(startupLimits(true),{workerMs:30000,rpcMs:33000});
});

test('event startup cannot extend inventory, the short lease or a prior cancellation',async()=>{
  const f=workerFixture();
  f.transport.fetchRingDevices=async()=>new Promise<never>(()=>{});
  const pending=f.rpc.invoke('init',{...workerInit(),permitRemainingMs:300000});
  await flush();await f.clock.advance(13750);
  assert.deepEqual(await pending,{discoveryFailure:'account-inventory-timeout'});
  await f.clock.advance(10);
  assert.deepEqual(f.exits,[1]);assert.equal(f.tickets,0);
  for(const cancel of [false,true]){
    const g=workerFixture();
    let resume!:()=>void;
    g.transport.startEvents=async()=>new Promise<void>(resolve=>{resume=resolve;});
    const init=assert.rejects(g.rpc.invoke('init',{...workerInit(),permitRemainingMs:800}),/initialization-failed/);
    await flush();
    if(cancel) void g.worker.close();
    else await g.clock.advance(800);
    await flush();resume();await flush();await g.clock.advance(1000);await init;
    assert.equal(g.factories,1);assert.equal(g.tickets,0);
    assert.equal(g.worker.status().stopping,true);
    assert.equal(g.worker.status().exited,true);
    assert.ok(!g.rpc.calls.some(c=>(c.body as any).code==='account-ready'));
  }
});

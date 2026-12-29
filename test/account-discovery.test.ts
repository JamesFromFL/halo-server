import test from 'node:test';
import assert from 'node:assert/strict';
import {RingApi} from 'ring-client-api';
import {appApi,clientApi} from 'ring-client-api/rest-client';
import {cameraInventory, selectInventoryCamera} from '../src/camera-inventory.ts';
import {createRingSdkAccountTransport, OneCameraRingAccount} from '../src/ring-account.ts';
import type {SdkAccountBindings} from '../src/ring-account.ts';
import {isDiscoveryFailure} from '../src/account-discovery.ts';

const expectedCamera = {name:'Test camera',kind:'stickup_cam_mini_v3'};
const selected = {id:'200',description:expectedCamera.name,kind:expectedCamera.kind,settings:{live_view_disabled:false}};
const data = {stickup_cams:[{id:100},selected]};
const oauth='https://oauth.ring.com/oauth/token', session=clientApi('session'), devices=clientApi('ring_devices');
const ok = (url:string) => Response.json(url===oauth
  ? {access_token:'generated-access',refresh_token:'generated-refresh',expires_in:3600}
  : url===session ? {profile:{}} : data);

test('SDK full inventory fails on absent non-camera lists while the scoped camera projection succeeds',async()=>{
  const api = new RingApi({refreshToken:'generated',systemId:'fixture'});
  api.restClient.request = async () => data as never;
  try { await assert.rejects(api.fetchRingDevices(),TypeError); } finally { api.disconnect(); }
  for (const extra of [{},{other:null},{other:[null]}]) {
    const inventory=cameraInventory({...data,...extra});
    const result=selectInventoryCamera(inventory,'200',expectedCamera);
    assert.equal(result.data.id,200);
    assert.equal(result.isDoorbot,false);
    assert.equal(selected.id,'200');
  }
  assert.equal(selectInventoryCamera(cameraInventory({authorized_doorbots:[selected]}),'200').isDoorbot,true);
});

test('ambiguous, malformed, oversized or coercible camera inventory fails closed',()=>{
  for(const raw of [null,{},[],{other:[selected]},{...data,doorbots:null},{...data,authorized_doorbots:'wrong'},
    {...data,doorbots:[{...selected,id:200}]},{stickup_cams:[selected,...Array(10000)]},
    ...[true,['200'],'00200',' 200',200.5,Number.MAX_SAFE_INTEGER+1].map(id=>({stickup_cams:[{...selected,id}]}))])
    assert.throws(()=>selectInventoryCamera(cameraInventory(raw),'200',expectedCamera));
});

async function sdkCase(reply:(url:string,signal:AbortSignal)=>Response|Promise<Response>,
    check:(account:OneCameraRingAccount,calls:string[],updates:string[],codes:string[])=>Promise<void>) {
  const original=globalThis.fetch, calls:string[]=[], updates:string[]=[], codes:string[]=[];
  // All requests, including unexpected SDK retries, terminate inside this stub.
  globalThis.fetch=async(input,init)=>{
    const url=String(input);
    calls.push(url);
    assert.ok([oauth,session,devices].includes(url));
    assert.equal(init?.method,url===devices?'GET':'POST');
    assert.equal(init?.redirect,'error');
    assert.ok(init?.signal);
    return reply(url,init.signal);
  };
  const account=new OneCameraRingAccount({
    permit:{runId:'offline-worker',cameraId:'200',allowAccountAccess:true,expiresAtMs:performance.now()+8000},
    expectedCamera, monitorEvents:false, maximumAttempts:1, startTimeoutMs:2500,
    transport:callbacks=>createRingSdkAccountTransport({callbacks,systemId:'test-fixture',refreshToken:'generated',
      runtime:{sanitizedStdio:true,assertAuthorized(){},proveClosed:()=>true}}),
    onEvent(){assert.fail('no events');},async onPushCredentials(){assert.fail('no push');},
    async onRefreshToken(token){updates.push(token);},diagnostic(code){codes.push(code);},
  });
  try {await check(account,calls,updates,codes);}
  finally {
    try {await account.close();} finally {globalThis.fetch=original;}
    assert.equal(account.status().state,'closed');
    assert.equal(account.status().inFlight,0);
    assert.ok(!JSON.stringify(codes).includes('PRIVATE'));
  }
}

test('real SDK bootstrap rotates once, registers once and reuses its session for fresh read-only discovery',async()=>{
  await sdkCase(ok,async(account,calls,updates,codes)=>{
    assert.deepEqual(calls,[]);
    await account.start();
    assert.deepEqual(calls,[oauth,session,devices]);
    assert.equal(account.selectedData.id,200);
    assert.equal(updates.length,1);
    assert.ok(codes.includes('account-ready'));
    const refresh = ()=>account.refreshSelectedData({cameraId:'200',signal:new AbortController().signal});
    await Promise.all([refresh(),refresh()]);
    assert.deepEqual(calls,[oauth,session,devices,devices,devices]);
    assert.equal(updates.length,1);
  });
});

test('real SDK failures preserve stage, block retries and discard response details', {timeout:10000}, async()=>{
  const cases:[string,()=>Response,string][]=[
    [oauth,()=>{throw Object.assign(new Error('PRIVATE'),{cause:{code:'ENOTFOUND'}});},'account-refresh-dns'],
    [oauth,()=>Response.json({hint:'PRIVATE'},{status:401}),'account-refresh-unauthorized'],
    [oauth,()=>Response.json({access_token:'PRIVATE'}),'account-refresh-invalid'],
    [session,()=>Response.json({error:'PRIVATE'},{status:429}),'account-session-rate-limited'],
    [session,()=>Response.json({error:'PRIVATE'},{status:401}),'account-session-unauthorized'],
    [devices,()=>Response.json({error:'PRIVATE'},{status:401}),'account-inventory-unauthorized'],
    [devices,()=>Response.json({error:'PRIVATE'},{status:403}),'account-inventory-forbidden'],
    [devices,()=>Response.json({errors:[7050]},{status:404}),'account-inventory-not-found'],
    [devices,()=>Response.json({error:'PRIVATE'},{status:504}),'account-inventory-unavailable'],
    [devices,()=>{throw new DOMException('PRIVATE','TimeoutError');},'account-inventory-timeout'],
    [devices,()=>new Response('PRIVATE'.repeat(300000)),'account-inventory-invalid'],
    [devices,()=>Response.json({other:[],doorbots:[]}), 'account-camera-missing-or-ambiguous'],
    [devices,()=>Response.json({stickup_cams:[{...selected, description:'PRIVATE'}]}),'account-camera-identity-changed'],
  ];
  for(const [failed,reply,reason] of cases) {
    await sdkCase(url=>url===failed?reply():ok(url),async(account,calls,updates)=>{
      await assert.rejects(account.start(),/account-start-failed/);
      assert.equal(account.failedDiscovery,reason);
      assert.equal(isDiscoveryFailure(reason),true);
      assert.deepEqual(calls,[oauth,session,devices].slice(0,[oauth,session,devices].indexOf(failed)+1));
      assert.equal(updates.length,failed===oauth?0:1);
      assert.equal(account.status().selected,false);
    });
  }
  assert.equal(isDiscoveryFailure('account-session-PRIVATE'),false);
});

test('stopping during a real SDK inventory read aborts the request without a retry',async()=>{
  let began!:()=>void;
  const started=new Promise<void>(resolve=>{began=resolve;});
  await sdkCase((url,signal)=>url!==devices ? ok(url) : new Promise((_resolve,reject)=>{
    signal.addEventListener('abort',()=>reject(signal.reason),{once:true});
    began();
  }),async(account,calls)=>{
    const start=assert.rejects(account.start(),/account-start-failed/);
    await started;
    await account.close();
    await start;
    assert.deepEqual(calls,[oauth,session,devices]);
  });
});

test('real SDK camera subscriptions, push registration and signalling stay scoped and single-attempt',async()=>{
  const ticket=appApi('clap/ticket/request/signalsocket');
  const ding=clientApi('doorbots/200/subscribe'), motion=clientApi('doorbots/200/motions_subscribe');
  const device=clientApi('device'), checkin='https://android.clients.google.com/checkin';
  for(const status of [200,401,504]) {
    const original=globalThis.fetch, calls:string[]=[], events:unknown[]=[];
    let connects=0, destroys=0;
    globalThis.fetch=async(input,init)=>{
      const url=String(input);
      calls.push(init?.method+' '+url);
      if(url===checkin)return new Response('generated');
      if(url===oauth||url===devices)return ok(url);
      if(url===ticket)return Response.json({ticket:'fixture-only'},{status});
      if([session,ding,motion,device].includes(url))return new Response(null,{status:204});
      throw new Error('unexpected SDK call');
    };
    const listen=()=>()=>{};
    const bindings={createPush:()=>({
      whenReady:Promise.resolve(),fcmToken:'fixture-only',connect:async()=>{connects++;await fetch(checkin,{method:'POST'});},
      destroy(){destroys++;},onNotification:listen,onCredentialsChanged:listen,on:listen,
    })} as unknown as SdkAccountBindings;
    const account=new OneCameraRingAccount({
      permit:{runId:'offline-worker',cameraId:'200',allowAccountAccess:true,expiresAtMs:performance.now()+8000},
      expectedCamera,monitorEvents:true,maximumAttempts:1,startTimeoutMs:2500,
      transport:callbacks=>createRingSdkAccountTransport({callbacks,systemId:'test-fixture',refreshToken:'generated',
        bindings,runtime:{sanitizedStdio:true,assertAuthorized(){},proveClosed:()=>true}}),
      onEvent:e=>{events.push(e);},async onPushCredentials(){},async onRefreshToken(){},
    });
    try {
      await account.start();
      const startup=['POST '+oauth,'POST '+session,'GET '+devices,'POST '+ding,'POST '+motion,'POST '+checkin,'PATCH '+device];
      assert.deepEqual(calls,startup);
      assert.equal(connects,1);
      assert.deepEqual(events,[]);
      const result=account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal});
      if(status===200) assert.deepEqual(await result,{ticket:'fixture-only'});
      else await assert.rejects(result,/signalling-request-failed/);
      assert.deepEqual(calls,[...startup,'GET '+devices,'POST '+ticket]);
    } finally {
      try {await account.close();} finally {globalThis.fetch=original;}
    }
    assert.equal(destroys,1);
  }
});

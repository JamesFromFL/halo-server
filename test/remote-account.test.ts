import test from 'node:test';
import assert from 'node:assert/strict';
import { RemoteRingAccount } from '../src/remote-account.ts';
import type { CaptureProcess } from '../src/capture-process.ts';
import type { DeviceAuthorization } from '../src/test-authorization.ts';

function fixture() {
  const accountAbort=new AbortController();const calls:Array<{method:string;body:any}>=[];
  let resolve!:(value:unknown)=>void;
  const rpc={closed:false,async call(method:string,body:unknown){calls.push({method,body});
    if(method==='signalling'||method==='selectedCurrent')return new Promise<unknown>(yes=>{resolve=yes;});return{cancelled:true};}};
  const account=new RemoteRingAccount({expectedCamera:{name:'Generated',kind:'stickup_cam'},authorization:{cameraId:'200'} as DeviceAuthorization,signal:accountAbort.signal,
    refreshToken:'FAKE-NEVER-USED',systemId:'offline',onEvent(){},async onRefreshToken(){},async onPushCredentials(){},diagnostic(){}});
  // Inject only the already-owned private pipe; start() and the real process launcher are never called.
  (account as unknown as {child:CaptureProcess}).child={rpc} as unknown as CaptureProcess;
  return{account,accountAbort,rpc,calls,resolve:(value:unknown)=>resolve(value)};
}
test('parent propagates selected-source cancellation by correlation ID and rejects immediately',async()=>{
  const f=fixture(),abort=new AbortController();const pending=f.account.requestSignallingTicket({cameraId:'200',signal:abort.signal});
  const rejected=assert.rejects(pending,/signalling-cancelled/);abort.abort();await rejected;
  assert.deepEqual(f.calls,[{method:'signalling',body:{cameraId:'200',requestId:1}},{method:'cancelSignalling',body:{requestId:1}}]);
  f.resolve({ticket:'FAKE-LATE-TICKET'});await Promise.resolve();
});
test('cancellation after response resolution but before continuation never forwards a ticket',async()=>{
  const f=fixture(),abort=new AbortController();const pending=f.account.requestSignallingTicket({cameraId:'200',signal:abort.signal});
  const rejected=assert.rejects(pending,/signalling-cancelled/);f.resolve({ticket:'FAKE-TICKET'});abort.abort();await rejected;
});
test('account cancellation reaches pending source lookup without an extra camera request',async()=>{
  const f=fixture();const pending=f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal});
  const rejected=assert.rejects(pending,/signalling-cancelled/);f.accountAbort.abort();await rejected;
  assert.deepEqual(f.calls.map(call=>call.method),['signalling','cancelSignalling']);f.resolve({ticket:'FAKE-LATE-TICKET'});
});
test('completed signalling removes cancellation listener and next request has a new ID',async()=>{
  const f=fixture(),abort=new AbortController();const first=f.account.requestSignallingTicket({cameraId:'200',signal:abort.signal});
  f.resolve({ticket:'FAKE-FIRST'});assert.deepEqual(await first,{ticket:'FAKE-FIRST'});abort.abort();assert.equal(f.calls.length,1);
  const next=f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal});f.resolve({ticket:'FAKE-NEXT'});await next;
  assert.deepEqual(f.calls.map(call=>call.body.requestId),[1,2]);
});
test('fresh selected metadata updates parent cache and the next signalling request has a distinct ID',async()=>{
  const f=fixture();const pending=f.account.refreshSelectedData({cameraId:'200',signal:new AbortController().signal});
  f.resolve({data:{id:200,kind:'stickup_cam',settings:{live_view_disabled:false}},isDoorbot:false});const current=await pending;
  assert.equal(current.id,200);assert.equal(f.account.selectedData.settings.live_view_disabled,false);
  current.settings.live_view_disabled=true;assert.equal(f.account.selectedData.settings.live_view_disabled,false);
  const signalling=f.account.requestSignallingTicket({cameraId:'200',signal:new AbortController().signal});f.resolve({ticket:'FAKE'});await signalling;
  assert.deepEqual(f.calls.map(c=>({method:c.method,id:c.body.requestId})),[{method:'selectedCurrent',id:1},{method:'signalling',id:2}]);
});
test('parent cancellation aborts a metadata refresh before any signalling request',async()=>{
  const f=fixture(),abort=new AbortController();const pending=f.account.refreshSelectedData({cameraId:'200',signal:abort.signal});
  const rejected=assert.rejects(pending,/signalling-cancelled/);abort.abort();await rejected;
  assert.deepEqual(f.calls.map(c=>c.method),['selectedCurrent','cancelSignalling']);
  f.resolve({data:{id:200,settings:{live_view_disabled:false}},isDoorbot:false});await Promise.resolve();
});

function credentialFixture() {
  const abort = new AbortController();
  const handlers = new Map<string, (body: unknown) => Promise<void>>();
  const writes: string[] = [];
  function deferred() {
    let resolve!: () => void, reject!: (reason: Error) => void;
    const promise = new Promise<void>((ok, fail) => { resolve = ok; reject = fail; });
    return { promise, resolve, reject };
  }
  const token = deferred(), push = deferred();
  const account = new RemoteRingAccount({
    expectedCamera: { name: 'Generated', kind: 'stickup_cam' },
    authorization: { cameraId: '200' } as DeviceAuthorization, signal: abort.signal,
    refreshToken: 'FAKE-NEVER-USED', systemId: 'offline', onEvent() {}, diagnostic() {},
    onRefreshToken(value) { writes.push(value); return token.promise; },
    onPushCredentials() { writes.push('push'); return push.promise; },
  });
  // Exercise the real parent handlers with a fake worker that exits immediately.
  let stops = 0;
  const child = {
    rpc: { closed: false, handle(name: string, fn: (body: unknown) => Promise<void>) { handlers.set(name, fn); } },
    async close() { stops++; }, proveClosed() { return stops > 0; },
  } as unknown as CaptureProcess;
  const parent = account as unknown as {
    child: CaptureProcess; bindCredentialHandlers(rpc: CaptureProcess['rpc']): void;
  };
  parent.child = child;
  parent.bindCredentialHandlers(child.rpc);
  return { account, abort, token, push, writes, stops: () => stops,
    rotate: () => handlers.get('refreshToken')!({ token: 'generated-token' }),
    register: () => handlers.get('pushCredentials')!({ credentials: {} }) };
}

test('worker stops immediately but closure waits for every accepted parent credential write', async () => {
  const f = credentialFixture();
  const token = f.rotate(), push = f.register();
  await Promise.resolve();
  assert.deepEqual(f.writes, ['generated-token', 'push']);
  const closing = f.account.close();
  let finished = false;
  void closing.then(() => { finished = true; });
  assert.equal(f.stops(), 1);
  assert.equal(f.account.close(), closing);
  assert.equal(f.account.proveClosed(), false);
  await assert.rejects(f.rotate(), /account-closed/);
  f.token.resolve();
  await token;
  assert.equal(finished, false);
  assert.equal(f.account.proveClosed(), false);
  f.push.resolve();
  await Promise.all([push, closing]);
  assert.equal(f.account.proveClosed(), true);
  await assert.rejects(f.register(), /account-closed/);
  assert.deepEqual(f.writes, ['generated-token', 'push']);
});

test('credential persistence failure before child exit remains unproved and hides callback details', async () => {
  const f = credentialFixture();
  const rejected = assert.rejects(f.rotate(), { message: 'account-credential-write-failed' });
  await Promise.resolve();
  f.token.reject(new Error('generated-only-sensitive-detail'));
  await rejected;
  await assert.rejects(f.account.close(), { message: 'account-credential-closure-unproved' });
  assert.equal(f.stops(), 1);
  assert.equal(f.account.proveClosed(), false);
});

test('a stuck parent write times out without permitting a later proof of closure', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const f = credentialFixture();
  const writing = f.register();
  const closing = assert.rejects(f.account.close(), /account-credential-closure-unproved/);
  await Promise.resolve();
  assert.equal(f.stops(), 1);
  t.mock.timers.tick(3000);
  await closing;
  f.push.resolve();
  await writing;
  assert.equal(f.account.proveClosed(), false);
});

test('no new credential RPC is admitted after cancellation', async () => {
  const f = credentialFixture();
  f.abort.abort();
  await assert.rejects(f.rotate(), /account-closed/);
  await assert.rejects(f.register(), /account-closed/);
  await f.account.close();
  assert.deepEqual(f.writes, []);
});

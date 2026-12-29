import test from 'node:test';
import assert from 'node:assert/strict';
import {singleAttemptSdk} from '../src/account-http.ts';

const checkin = 'https://android.clients.google.com/checkin';
const gcm = 'https://android.clients.google.com/c2dm/register3';
const fresh = [checkin, gcm,
  'https://firebaseinstallations.googleapis.com/v1/projects/ring-17770/installations',
  'https://fcmregistrations.googleapis.com/v1/projects/ring-17770/registrations'];
const post = (url: string) => fetch(url, {method: 'POST'});

async function fixture(reply: (url: string, signal: AbortSignal) => Response | Promise<Response>,
  run: (http: ReturnType<typeof singleAttemptSdk>, calls: string[]) => Promise<void>) {
  const original = globalThis.fetch, calls: string[] = [];
  globalThis.fetch = async (input, init) => {
    const url = String(input);
    calls.push(url);
    assert.equal(init?.redirect, 'error');
    assert.ok(init?.signal);
    return reply(url, init.signal);
  };
  const http = singleAttemptSdk();
  try { await run(http, calls); }
  finally { http.close(); globalThis.fetch = original; }
}

test('push bootstrap accepts cached or fresh registration once, separately from Ring REST', async () => {
  for (const stages of [[checkin], fresh]) {
    await fixture(url => new Response(url === gcm ? 'token=generated' : 'fixture'), async (http, calls) => {
      const codes: string[] = [], signal = new AbortController().signal;
      const ring = 'https://fixture.invalid/devices';
      await http.connectPush(signal, async () => {
        for (const url of stages) await post(url);
        await http.run('request', 'GET', ring, signal, () => fetch(ring));
      }, code => codes.push(code));
      assert.deepEqual(codes, ['account-push-checkin-started', 'account-push-gcm-started',
        'account-push-installation-started', 'account-push-fcm-started'].slice(0, stages.length));
      await assert.rejects(http.connectPush(signal, async () => { await post(checkin); }), /account-push-denied/);
      assert.deepEqual(calls, [...stages, ring]);
    });
  }
});

test('push failure ends the caller before library backoff and blocks late retries after close', {timeout: 2000}, async () => {
  for (const reply of [() => { throw new Error('PRIVATE'); }, () => new Response('PRIVATE', {status: 503}),
    () => Response.redirect('https://fixture.invalid/'), () => new Response('Error=PRIVATE')]) {
    await fixture(url => url === checkin ? new Response('fixture') : reply(), async (http, calls) => {
      let wake!: () => void, retried!: () => void;
      const backoff = new Promise<void>(resolve => { wake = resolve; });
      const finished = new Promise<void>(resolve => { retried = resolve; });
      await assert.rejects(http.connectPush(new AbortController().signal, async () => {
        await post(checkin);
        try { await post(gcm); }
        catch {
          await backoff;
          await assert.rejects(post(gcm), /account-push-failed/);
          retried();
        }
      }), {message: 'account-push-failed'});
      http.close();
      wake();
      await finished;
      assert.deepEqual(calls, [checkin, gcm]);
    });
  }
});

test('push denies unexpected, repeated and out-of-order requests before dispatch', async () => {
  for (const attempt of [() => fetch(gcm), () => post(checkin), () => post(fresh[2]), () => post(gcm + '?extra')]) {
    await fixture(() => new Response('fixture'), async (http, calls) => {
      await assert.rejects(http.connectPush(new AbortController().signal, async () => {
        await post(checkin);
        await attempt();
      }), /account-push-failed/);
      assert.deepEqual(calls, [checkin]);
    });
  }
});

test('abort and worker close cancel a pending push fetch without waiting for the receiver', {timeout: 2000}, async () => {
  for (const abort of [true, false]) {
    let pending!: AbortSignal;
    await fixture((_url, signal) => {
      pending = signal;
      return new Promise<Response>(() => {});
    }, async (http, calls) => {
      const controller = new AbortController();
      const result = http.connectPush(controller.signal, async () => { await post(checkin); });
      if (abort) controller.abort(); else http.close();
      await assert.rejects(result, /account-push-failed/);
      assert.equal(pending.aborted, true);
      assert.deepEqual(calls, [checkin]);
    });
  }
});

test('installed push receiver uses the expected fresh and saved check-in sequences with generated responses', {timeout: 4000}, async () => {
  const {PushReceiver} = await import('@eneris/push-receiver');
  const {default: proto} = await import('@eneris/push-receiver/dist/protos.js');
  const check = proto.checkin_proto.AndroidCheckinResponse;
  const body = check.encode(check.fromObject({androidId:'123',securityToken:'456'})).finish();
  const firebase = {projectId:'ring-17770',appId:'fixture',apiKey:'fixture',messagingSenderId:'fixture'};
  let credentials: Awaited<ReturnType<InstanceType<typeof PushReceiver>['registerIfNeeded']>> | undefined;
  for (const stages of [fresh, [checkin]]) {
    await fixture(url => {
      if (url === checkin) return new Response(Buffer.from(body));
      if (url === gcm) return new Response('token=generated');
      if (url === fresh[2]) return Response.json({authToken:{token:'fixture',expiresIn:'3600s'},refreshToken:'generated',fid:'fixture'});
      return Response.json({token:'generated-registration'});
    }, async (http, calls) => {
      // Exercise the installed SDK's request builders and parsers, never its live socket.
      const receiver = new PushReceiver({firebase, credentials});
      void receiver.whenReady.catch(()=>{});
      try {
        await http.connectPush(new AbortController().signal, async () => {
          credentials = await receiver.registerIfNeeded();
        });
        assert.equal(receiver.fcmToken,'generated-registration');
        assert.deepEqual(calls, stages);
      } finally { receiver.destroy(); }
    });
  }
});

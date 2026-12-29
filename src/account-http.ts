import {AsyncLocalStorage} from 'node:async_hooks';
import {stageFailure} from './account-discovery.ts';
import type {DiscoveryFailure} from './account-discovery.ts';
import {SafetyError} from './safety.ts';

type Stage = 'refresh' | 'session' | 'inventory' | 'request';
interface Attempt {
  stage: Stage; url: string; method: string; signal: AbortSignal;
  used: boolean; done: boolean; failure?: DiscoveryFailure;
}

// @eneris checks in for saved credentials. First-time registration continues
// through the remaining three POSTs before opening the notification socket.
const pushSteps = [
  ['https://android.clients.google.com/checkin', 'account-push-checkin-started'],
  ['https://android.clients.google.com/c2dm/register3', 'account-push-gcm-started'],
  ['https://firebaseinstallations.googleapis.com/v1/projects/ring-17770/installations', 'account-push-installation-started'],
  ['https://fcmregistrations.googleapis.com/v1/projects/ring-17770/registrations', 'account-push-fcm-started'],
] as const;
interface PushAttempt {
  stage: 'push'; next: number; signal: AbortSignal;
  diagnostic?: (code: string) => void;
}

async function boundedResponse(response: Response, stage: Stage): Promise<Response> {
  if (!response.ok) {
    void response.body?.cancel().catch(() => {});
    throw {response: {status: response.status}};
  }
  if (!response.body) {
    if (stage === 'request' || stage === 'session') return response;
    throw new SafetyError('invalid-camera-inventory');
  }
  const reader = response.body.getReader(), chunks: Buffer[] = [];
  let size = 0;
  try {
    for (;;) {
      const {value, done} = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > (stage === 'refresh' ? 65536 : 2 * 1024 * 1024)) throw new SafetyError('invalid-camera-inventory');
      chunks.push(Buffer.from(value));
    }
  } finally { void reader.cancel().catch(() => {}); }
  const bytes = Buffer.concat(chunks);
  // Validate before the SDK can emit a broken replacement token.
  if (stage === 'refresh') {
    try {
      const body = JSON.parse(bytes.toString());
      if (!body || typeof body !== 'object' || Array.isArray(body) ||
          [body.access_token, body.refresh_token].some(t => typeof t !== 'string' || !t || /\s/.test(t) || t.length > 32768))
        throw new Error();
    } catch { throw new SafetyError('invalid-camera-inventory'); }
  }
  return new Response(bytes, {status: response.status, headers: response.headers});
}

// Install only inside the one-use account worker. SDK 14 retries below its
// public API, including refresh/auth, 401, 404 and 504. Bind the allowed
// request to its async call chain so concurrent privacy reads cannot share
// permits. Push bootstrap has a separate sequence in its own async context.
export function singleAttemptSdk() {
  const context = new AsyncLocalStorage<Attempt | PushAttempt>(), original = globalThis.fetch;
  const pushStop = new AbortController();
  let pushStarted = false;
  let active = 0, closing = false;
  const restore = () => {
    // @eneris retry timers can outlive connect() and destroy(). Keep their
    // blocked context until this dedicated one-use account worker exits.
    if (closing && !pushStarted && !active && globalThis.fetch === guarded) globalThis.fetch = original;
  };
  const guarded: typeof fetch = async (input, init) => {
    const attempt = context.getStore();
    if (!attempt) return original(input, init);
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
    const method = init?.method ?? (input instanceof Request ? input.method : 'GET');
    if (attempt.stage === 'push') {
      try {
        const step = pushSteps[attempt.next];
        if (closing || attempt.signal.aborted || !step || step[0] !== url || method !== 'POST')
          throw new SafetyError('account-push-denied');
        attempt.next++;
        attempt.diagnostic?.(step[1]);
        const signal = AbortSignal.any([attempt.signal, ...(init?.signal ? [init.signal] : [])]);
        signal.throwIfAborted();
        const result = await boundedResponse(await original(input, {...init, signal, redirect: 'error'}), 'request');
        // GCM can return a registration error with a successful HTTP status.
        if (step === pushSteps[1] && !(await result.clone().text()).startsWith('token='))
          throw new SafetyError('account-push-gcm-failed');
        signal.throwIfAborted();
        return result;
      } catch {
        pushStop.abort();
        throw new SafetyError('account-push-failed');
      }
    }
    try {
      if (attempt.done || attempt.used || url !== attempt.url || method !== attempt.method)
        throw new SafetyError('account-transport-denied');
      attempt.used = true;
      attempt.signal.throwIfAborted();
      const signal = AbortSignal.any([attempt.signal, ...(init?.signal ? [init.signal] : [])]);
      return await boundedResponse(await original(input, {...init, signal, redirect: 'error'}), attempt.stage);
    } catch (error) {
      if (attempt.stage !== 'request') attempt.failure ??= stageFailure(attempt.stage, error);
      // The SDK treats errors without a response as retryable forever.
      // Suppress its retry branches and keep the real category locally.
      throw Object.assign(new Error('account-request-ended'), {response: {}});
    }
  };
  globalThis.fetch = guarded;
  return {
    async connectPush(signal: AbortSignal, connect: () => Promise<void>, diagnostic?: (code: string) => void): Promise<void> {
      if (closing || pushStarted || signal.aborted) throw new SafetyError('account-push-denied');
      pushStarted = true;
      const attempt: PushAttempt = {stage: 'push', next: 0, signal: AbortSignal.any([signal, pushStop.signal]), diagnostic};
      // The library catches fetch failures and sleeps. End the outer operation
      // immediately, even when its pending socket login never settles.
      try {
        await new Promise<void>((resolve, reject) => {
          attempt.signal.addEventListener('abort', () => reject(new SafetyError('account-push-aborted')), {once: true});
          context.run(attempt, connect).then(resolve, reject);
        });
        if (attempt.signal.aborted || (attempt.next !== 1 && attempt.next !== pushSteps.length))
          throw new SafetyError('account-push-incomplete');
      } catch { throw new SafetyError('account-push-failed'); }
      finally { pushStop.abort(); }
    },
    async run<T>(stage: Stage, method: string, url: string, signal: AbortSignal, call: () => Promise<T>): Promise<T> {
      if (closing) throw new SafetyError('account-transport-closed');
      active++;
      const attempt: Attempt = {stage, method, url, signal, done: false, used: false};
      try {
        signal.throwIfAborted();
        const result = await context.run(attempt, call);
        signal.throwIfAborted();
        if (!attempt.used || attempt.failure) throw new SafetyError('account-transport-denied');
        return result;
      } catch (error) {
        if (stage === 'request') throw new SafetyError('ring-request-failed');
        throw new SafetyError(attempt.failure ?? stageFailure(stage, error));
      } finally { attempt.done = true; active--; restore(); }
    },
    close() { closing = true; pushStop.abort(); restore(); },
  };
}

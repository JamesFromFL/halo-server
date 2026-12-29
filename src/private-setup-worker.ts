import {cameraInventory, selectedRow} from './camera-inventory.ts';
import { Socket } from 'node:net';
import { spawn } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { resolve } from 'node:path';
import { WorkerRpc } from './worker-rpc.ts';

// A valid decimal for fixture parsing, explicitly rejected at both hardware boundaries.
const FIXTURE_ID = String(Number.MAX_SAFE_INTEGER);
const FIXTURE_NAME = 'Synthetic qualification camera';
export const SETUP_CAMERA_ID: string = FIXTURE_ID;
export const SETUP_CAMERA_NAME: string = FIXTURE_NAME;
export function requirePhysicalCamera(): void {
  if (SETUP_CAMERA_ID === FIXTURE_ID || SETUP_CAMERA_NAME === FIXTURE_NAME ||
      !/^[1-9]\d{0,15}$/.test(SETUP_CAMERA_ID) || !Number.isSafeInteger(Number(SETUP_CAMERA_ID)) ||
      !SETUP_CAMERA_NAME.trim()) throw new Error('physical-camera-not-configured');
}
export const SETUP_DISPLAY_NAME = 'Halo single-camera qualification';
export interface SetupMetadata {
  version: 1; systemId: string; cameraId: typeof SETUP_CAMERA_ID; name: typeof SETUP_CAMERA_NAME; kind: string; verifiedAt: string;
  online: boolean | null;
  privacy: {liveViewDisabled: boolean | null; motionDetectionEnabled: boolean | null};
  capabilities: Record<string, boolean | null>;
  sourceMediaTested: false; sourceCodecs: 'unknown'; sourceResolution: 'unknown';
}
export type SetupStep = {state: 'mfa-required'} | {state: 'verified'; refreshToken: string; metadata: SetupMetadata};
export type AuthStep = {state: 'mfa-required'} | {state: 'authenticated'; refreshToken: string; inventory: unknown};
export interface SetupAuthTransport {
  password(email: string, password: string): Promise<AuthStep>;
  mfa(code: string): Promise<AuthStep>;
  close(): void | Promise<void>;
}
const object = (value: unknown): Record<string, unknown> | undefined => value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
const flag = (value: unknown): boolean | null => typeof value === 'boolean' ? value : null;
const uuid = (value: unknown): value is string => typeof value === 'string' && /^[a-f\d]{8}(-[a-f\d]{4}){3}-[a-f\d]{12}$/i.test(value);
function failed(): never { throw new Error('private-setup-failed'); }

/** Only the exact approved camera is projected; raw account inventory never leaves the worker. */
export function selectedSetupMetadata(inventory: unknown, systemId: string): SetupMetadata {
  if (!uuid(systemId)) failed();
  let row: Record<string, unknown>;
  try { row = selectedRow(cameraInventory(inventory), SETUP_CAMERA_ID).row; } catch { failed(); }
  if (row.description !== SETUP_CAMERA_NAME || typeof row.kind !== 'string' || !/^[a-z\d_.-]{1,100}$/i.test(row.kind)) failed();
  const settings = object(row.settings), features = object(row.features) ?? {}, alerts = object(row.alerts) ?? {};
  if (!settings) failed();
  const capabilities: Record<string, boolean | null> = {};
  for (const key of ['motions_enabled', 'show_recordings', 'advanced_motion_enabled', 'people_only_enabled', 'night_vision_enabled']) capabilities[key] = flag(features[key]);
  capabilities.audio_recording_enabled = flag(settings.enable_audio_recording);
  capabilities.live_view_enabled = settings.enable_vod === 1 ? true : flag(settings.enable_vod);
  return {version: 1, systemId, cameraId: SETUP_CAMERA_ID, name: SETUP_CAMERA_NAME, kind: row.kind, verifiedAt: new Date().toISOString(),
    online: alerts.connection === 'online' ? true : alerts.connection === 'offline' ? false : null,
    privacy: {liveViewDisabled: flag(settings.live_view_disabled), motionDetectionEnabled: flag(settings.motion_detection_enabled ?? row.motion_detection_enabled)},
    capabilities, sourceMediaTested: false, sourceCodecs: 'unknown', sourceResolution: 'unknown'};
}

/** Independently finite operations; there is one password submission and one MFA submission. */
export function createSetupController(factory: (systemId: string) => SetupAuthTransport, systemId: string, operationMs = 20000) {
  if (!uuid(systemId) || !Number.isInteger(operationMs) || operationMs < 1 || operationMs > 20000) failed();
  let transport: SetupAuthTransport | undefined, state: 'idle' | 'busy' | 'mfa' | 'verified' | 'closed' = 'idle';
  let passwordUsed = false, mfaUsed = false, closeTask: Promise<void> | undefined;
  const close = () => closeTask ??= Promise.resolve().then(async () => { state = 'closed'; await transport?.close(); });
  const perform = async (operation: () => Promise<AuthStep>): Promise<SetupStep> => {
    state = 'busy'; let timer: NodeJS.Timeout | undefined;
    try {
      const result = await Promise.race([Promise.resolve().then(operation), new Promise<never>((_yes, no) => {
        timer = setTimeout(() => no(new Error('private-setup-operation-timeout')), operationMs);
      })]);
      if (state !== 'busy') failed();
      if (result.state === 'mfa-required') { state = 'mfa'; return {state: 'mfa-required'}; }
      if (typeof result.refreshToken !== 'string' || result.refreshToken.length < 1 || result.refreshToken.length > 32768 || /\s/.test(result.refreshToken)) failed();
      const metadata = selectedSetupMetadata(result.inventory, systemId); state = 'verified';
      return {state: 'verified', refreshToken: result.refreshToken, metadata};
    } catch { await close(); failed(); }
    finally { clearTimeout(timer); }
  };
  return {
    password: async (email: string, password: string): Promise<SetupStep> => {
      if (state !== 'idle' || passwordUsed) failed(); passwordUsed = true;
      if (typeof email !== 'string' || email.length < 3 || email.length > 320 || !email.includes('@') || /[\r\n]/.test(email)
          || typeof password !== 'string' || password.length < 1 || password.length > 1024) { await close(); failed(); }
      transport = factory(systemId); return perform(() => transport!.password(email, password));
    },
    mfa: async (code: string): Promise<SetupStep> => {
      if (state !== 'mfa' || mfaUsed) failed(); mfaUsed = true;
      if (typeof code !== 'string' || !/^\d{4,10}$/.test(code)) { await close(); failed(); }
      const result = await perform(() => transport!.mfa(code));
      if (result.state === 'mfa-required') { await close(); failed(); }
      return result;
    }, close,
  };
}

async function readBounded(response: Response, limit: number) {
  if (!response.body) failed();
  const reader = response.body.getReader(), chunks: Buffer[] = [];
  let bytes = 0;
  try {
    for (;;) {
      const item = await reader.read();
      if (item.done) break;
      bytes += item.value.length;
      if (bytes > limit) failed();
      chunks.push(Buffer.from(item.value));
    }
    return Buffer.concat(chunks);
  } finally { void reader.cancel().catch(() => {}); }
}

/** Actual transport is constructed only inside the supervised private worker after user input. */
export async function createSdkSetupTransport(systemId: string): Promise<SetupAuthTransport> {
  const {RingRestClient, clientApi} = await import('ring-client-api/rest-client');
  const {useLogger, generateUuid} = await import('ring-client-api/util');
  useLogger({logInfo() {}, logError() {}});
  const nativeFetch = globalThis.fetch, abort = new AbortController();
  const authUrl = 'https://oauth.ring.com/oauth/token', sessionUrl = clientApi('session'), inventoryUrl = clientApi('ring_devices');
  let oauthPermit = 0, sessionPermit = 0, inventoryPermit = 0, inventoryUsed = false, closed = false;
  // The SDK retries network failures internally. Permit only one actual OAuth
  // request per explicit submission; its retry cannot create another login.
  globalThis.fetch = async (input, options) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
    const method = options?.method ?? (input instanceof Request ? input.method : 'GET');
    if (closed || url === authUrl && (method !== 'POST' || oauthPermit-- !== 1)
        || url === sessionUrl && (method !== 'POST' || sessionPermit-- !== 1)
        || url === inventoryUrl && (method !== 'GET' || inventoryPermit-- !== 1) || ![authUrl, sessionUrl, inventoryUrl].includes(url)) failed();
    try {
      const response = await nativeFetch(input, {...options, redirect: 'error',
        signal: AbortSignal.any([abort.signal, AbortSignal.timeout(15000), ...(options?.signal ? [options.signal] : [])])});
      if (url !== authUrl) return response;
      // Preserve Ring's MFA challenge while bounding both success and error bodies.
      return new Response(await readBounded(response, 65536), {status: response.status, headers: response.headers});
    } catch {
      // SDK 14 retries transport errors indefinitely unless a response is present.
      throw Object.assign(new Error('private-setup-failed'), {response: {}});
    }
  };
  let rest: InstanceType<typeof RingRestClient> | undefined;
  const authenticated = async (auth: {refresh_token: string; access_token: string}): Promise<AuthStep> => {
    if (inventoryUsed || closed || !rest || typeof auth.access_token !== 'string' || !auth.access_token || auth.access_token.length > 32768
        || typeof auth.refresh_token !== 'string' || !auth.refresh_token || auth.refresh_token.length > 32768) failed();
    // A nonempty SDK envelope can still contain only a hardware ID when
    // OAuth omitted the refresh token. Never persist such a response.
    const config = object(JSON.parse(Buffer.from(auth.refresh_token, 'base64').toString('utf8')));
    if (!config || config.hid !== generateUuid(systemId) || typeof config.rt !== 'string' ||
        !config.rt || /\s/.test(config.rt) || /\s/.test(auth.access_token)) failed();
    inventoryUsed = true; sessionPermit = 1;
    // One fresh application registration, with the same documented SDK body.
    // Direct fetch avoids getSession()/request() silently refreshing OAuth or retrying.
    const registered = await globalThis.fetch(sessionUrl, {method: 'POST', headers: {authorization: `Bearer ${auth.access_token}`, 'Content-Type': 'application/json'},
      body: JSON.stringify({device: {hardware_id: generateUuid(systemId), metadata: rest.baseSessionMetadata, os: 'android'}})});
    if (!registered.ok) failed(); await registered.body?.cancel(); inventoryPermit = 1;
    const response = await globalThis.fetch(inventoryUrl, {method: 'GET', headers: {authorization: `Bearer ${auth.access_token}`,
      hardware_id: generateUuid(systemId), 'User-Agent': 'android:com.ringapp', Accept: 'application/json'}});
    if (!response.ok || !response.body) failed();
    return {state: 'authenticated', refreshToken: auth.refresh_token,
      inventory: JSON.parse((await readBounded(response, 2 * 1024 * 1024)).toString())};
  };
  const auth = async (code?: string): Promise<AuthStep> => {
    if (!rest || closed) failed(); oauthPermit = 1;
    try { return await authenticated(await rest.getAuth(code)); }
    catch { if (!code && rest.promptFor2fa) return {state: 'mfa-required'}; failed(); }
  };
  return {
    password: (email, password) => { if (rest || closed) failed(); rest = new RingRestClient({email, password, systemId, controlCenterDisplayName: SETUP_DISPLAY_NAME}); return auth(); },
    mfa: code => auth(code),
    // Leave the deny-only fetch gate installed until this worker exits: an SDK
    // retry already sleeping must not regain network access after cancellation.
    close: () => { closed = true; abort.abort(); rest?.clearTimeouts(); rest = undefined; },
  };
}

async function workerMain(): Promise<void> {
  if (process.env.HALO_PRIVATE_SETUP_WORKER !== '1') failed();
  let controller: ReturnType<typeof createSetupController> | undefined;
  let passwordStarted = false;
  let stopping: Promise<void> | undefined;
  const stop = () => stopping ??= (async () => { try { await controller?.close(); } finally { process.exit(0); } })();
  const rpc = new WorkerRpc(new Socket({fd: 3, readable: true, writable: true}), () => { void stop(); });
  rpc.handle('password', async body => {
    if (passwordStarted) failed(); passwordStarted = true; const value = object(body); if (!value || !uuid(value.systemId)) failed();
    requirePhysicalCamera();
    const transport = await createSdkSetupTransport(value.systemId);
    controller = createSetupController(() => transport, value.systemId);
    return controller.password(value.email as string, value.password as string);
  });
  rpc.handle('mfa', body => controller ? controller.mfa(object(body)?.code as string) : failed());
  rpc.handle('finish', () => { setImmediate(() => { void stop(); }); return {stopping: true}; });
  process.on('SIGTERM', () => { void stop(); }); process.on('SIGINT', () => { void stop(); });
  process.on('uncaughtException', () => { void stop(); }); process.on('unhandledRejection', () => { void stop(); });
}

/** Independent fixed-entry guard; it never receives browser credentials or RPC payloads. */
function guardMain(): void {
  let child: ReturnType<typeof spawn> | undefined, configured = false, stopped = false, exited = false, finished = false;
  let deadlineNs = '', input = ''; let timer: NodeJS.Timeout | undefined, escalation: NodeJS.Timeout | undefined;
  const bootstrap = setTimeout(() => process.exit(1), 5000);
  const groupIdle = () => {
    if (!child?.pid) return true;
    for (const pid of readdirSync('/proc')) {
      if (!/^\d+$/.test(pid)) continue;
      try { const raw = readFileSync(`/proc/${pid}/stat`, 'utf8'), fields = raw.slice(raw.lastIndexOf(')') + 2).split(' ');
        if (Number(fields[2]) === child.pid && !['Z', 'X'].includes(fields[0])) return false;
      } catch (error) { if (!['ENOENT', 'ESRCH'].includes((error as NodeJS.ErrnoException).code ?? '')) return false; }
    }
    return true;
  };
  const complete = (proved: boolean) => {
    if (finished) return; finished = true; clearTimeout(bootstrap); clearTimeout(timer); clearTimeout(escalation); process.stdin.destroy();
    process.stdout.write(JSON.stringify({proved: proved && exited, deadlineNs}) + '\n'); if (!proved || !exited) process.exitCode = 1;
  };
  const signal = (value: NodeJS.Signals) => { if (child?.pid) try { process.kill(-child.pid, value); } catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ESRCH') throw error; } };
  const verify = (until: number) => { if (exited && groupIdle()) complete(true); else if (performance.now() >= until) complete(false); else setTimeout(() => verify(until), 10); };
  const stop = () => { if (!configured || stopped || finished) return; stopped = true;
    try { signal('SIGTERM'); } catch { complete(false); return; }
    escalation = setTimeout(() => { try { signal('SIGKILL'); verify(performance.now() + 1500); } catch { complete(false); } }, 150);
  };
  process.stdin.setEncoding('utf8'); process.stdin.on('data', data => {
    input += data; if (input.length > 256) { stop(); return; }
    let at: number; while ((at = input.indexOf('\n')) >= 0) {
      const line = input.slice(0, at); input = input.slice(at + 1); if (configured) { stop(); continue; }
      try {
        const value = JSON.parse(line); if (!/^\d{1,30}$/.test(value.deadlineNs)) failed();
        const remaining = Number(BigInt(value.deadlineNs) - process.hrtime.bigint()) / 1e6;
        if (remaining > 300000) failed();
        configured = true; deadlineNs = value.deadlineNs; clearTimeout(bootstrap);
        if (remaining <= 0) {
          // The guard itself can start after its deadline on a busy machine.
          // There is no child group to reap. Never launch one to prove exit.
          finished = true;
          process.stdin.destroy();
          process.stdout.write(JSON.stringify({expiredBeforeSpawn: true, deadlineNs}) + '\n');
          return;
        }
        child = spawn(process.execPath, [fileURLToPath(import.meta.url), '--worker'], {detached: true, stdio: ['ignore', 'ignore', 'ignore', 3], env: {HALO_PRIVATE_SETUP_WORKER: '1'}});
        child.on('error', () => { exited = true; complete(false); });
        child.on('exit', () => { exited = true; try { signal('SIGKILL'); verify(performance.now() + 1500); } catch { complete(false); } });
        timer = setTimeout(stop, remaining);
      } catch { process.exitCode = 1; clearTimeout(bootstrap); process.stdin.destroy(); }
    }
  });
  process.stdin.on('end', () => { if (configured) stop(); else process.exit(1); }); process.stdin.on('error', stop); process.stdout.on('error', stop);
  process.on('SIGTERM', stop); process.on('SIGINT', stop);
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  if (process.argv[2] === '--guard') guardMain(); else if (process.argv[2] === '--worker') void workerMain().catch(() => process.exit(1)); else process.exitCode = 1;
}

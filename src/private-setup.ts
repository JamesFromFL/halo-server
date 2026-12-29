import {beginRingRenewal} from './ring-renewal.ts';
import {qualificationDirectory} from './qualification-state.ts';
import { createServer } from 'node:http';
import { Socket } from 'node:net';
import { spawn } from 'node:child_process';
import { randomBytes, randomUUID } from 'node:crypto';
import { lstat, realpath, open, link, unlink } from 'node:fs/promises';
import { constants } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { WorkerRpc } from './worker-rpc.ts';
import { SETUP_CAMERA_ID, SETUP_CAMERA_NAME } from './private-setup-worker.ts';
import type { SetupMetadata, SetupStep } from './private-setup-worker.ts';

export interface PrivateSetupWorker {
  password(value: {email: string; password: string; systemId: string}): Promise<SetupStep>;
  mfa(code: string): Promise<SetupStep>;
  close(): Promise<void>;
  readonly done?: Promise<void>;
}
export interface PrivateSetupResult {state: 'complete' | 'cancelled' | 'failed' | 'expired'; metadata?: SetupMetadata}
function denied(): never { throw new Error('private-setup-unavailable'); }

export function launchPrivateSetupWorker(lifetimeMs = 300000): PrivateSetupWorker {
  if (!Number.isInteger(lifetimeMs) || lifetimeMs < 1 || lifetimeMs > 300000) denied();
  const deadlineNs = String(process.hrtime.bigint() + BigInt(lifetimeMs) * 1000000n);
  const child = spawn(process.execPath, [fileURLToPath(new URL('./private-setup-worker.ts', import.meta.url)), '--guard'],
    {stdio: ['pipe', 'pipe', 'ignore', 'pipe'], env: {}});
  const input = child.stdin!, stdout = child.stdout!;
  const rpc = new WorkerRpc(child.stdio[3] as Socket, () => { if (!input.destroyed) input.end('cancel\n'); });
  let report: {proved?: boolean; expiredBeforeSpawn?: boolean; deadlineNs?: string} | undefined, output = '', invalid = false;
  const done = new Promise<void>((yes, no) => {
    child.on('error', () => { invalid = true; });
    stdout.on('data', data => {
      output += data.toString(); if (output.length > 1024) { invalid = true; input.end('cancel\n'); return; }
      const at = output.indexOf('\n'); if (at >= 0) {
        try { report = JSON.parse(output.slice(0, at)); if (output.slice(at + 1).trim()) invalid = true; }
        catch { invalid = true; }
      }
    });
    child.on('close', code => { rpc.close(); input.destroy();
      const noWorker = report?.expiredBeforeSpawn === true && report.proved === undefined &&
        process.hrtime.bigint() >= BigInt(deadlineNs);
      const workerClosed = report?.proved === true && report.expiredBeforeSpawn === undefined;
      if (invalid || code !== 0 || report?.deadlineNs !== deadlineNs || !(noWorker || workerClosed))
        no(new Error('private-setup-closure-unproved'));
      else yes();
    });
  });
  void done.catch(() => {}); input.on('error', () => {}); input.write(JSON.stringify({deadlineNs}) + '\n');
  let closing: Promise<void> | undefined;
  return {done,
    password: value => rpc.call('password', value, 22000), mfa: code => rpc.call('mfa', {code}, 22000),
    close: () => closing ??= (async () => {
      if (!rpc.closed) void rpc.call('finish', undefined, 1000).catch(() => {});
      if (!input.destroyed) input.end('cancel\n'); await done;
    })(),
  };
}

async function validatePrivateDirectory(path: string): Promise<void> {
  const stat = await lstat(path);
  if (!stat.isDirectory() || stat.isSymbolicLink() || stat.uid !== process.getuid?.() || stat.mode & 0o077 || await realpath(path) !== resolve(path)) denied();
}
async function absent(path: string): Promise<void> {
  try { await lstat(path); denied(); } catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error; }
}
async function saveNewSecret(directory: string, path: string, value: string): Promise<void> {
  const temporary = join(directory, `.setup-${randomBytes(16).toString('hex')}.tmp`);
  const file = await open(temporary, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
  try {
    await file.chmod(0o600); await file.writeFile(value); await file.sync(); await file.close();
    await link(temporary, path);
  } finally { await file.close().catch(() => {}); await unlink(temporary).catch(() => {}); }
  const parent = await open(directory, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { await parent.sync(); } finally { await parent.close(); }
}
function safeMetadata(value: SetupMetadata, systemId: string): SetupMetadata {
  if (!value || value.version !== 1 || value.systemId !== systemId || value.cameraId !== SETUP_CAMERA_ID || value.name !== SETUP_CAMERA_NAME
      || typeof value.kind !== 'string' || !/^[a-z\d_.-]{1,100}$/i.test(value.kind) || !Number.isFinite(Date.parse(value.verifiedAt))
      || value.sourceMediaTested !== false || value.sourceCodecs !== 'unknown' || value.sourceResolution !== 'unknown') denied();
  const flag = (v: unknown) => typeof v === 'boolean' ? v : null;
  const capabilities: Record<string, boolean | null> = {};
  for (const key of ['motions_enabled', 'show_recordings', 'advanced_motion_enabled', 'people_only_enabled', 'night_vision_enabled', 'audio_recording_enabled', 'live_view_enabled'])
    capabilities[key] = flag(value.capabilities?.[key]);
  return {version: 1, systemId, cameraId: SETUP_CAMERA_ID, name: SETUP_CAMERA_NAME, kind: value.kind, verifiedAt: value.verifiedAt,
    online: flag(value.online), privacy: {liveViewDisabled: flag(value.privacy?.liveViewDisabled), motionDetectionEnabled: flag(value.privacy?.motionDetectionEnabled)},
    capabilities, sourceMediaTested: false, sourceCodecs: 'unknown', sourceResolution: 'unknown'};
}
function page(nonce: string, renew: boolean): string {
  const title = renew ? 'Renew Ring sign-in' : 'Halo private Ring setup';
  const intro = renew
    ? 'Use the Ring account for Halo Qualification Camera. Halo will verify the camera and replace only the saved Ring sign-in. Your Apple Home pairing stays in place.'
    : 'Sign in directly with Ring for the separate Halo Qualification Camera qualification.';
  const success = renew
    ? 'Ring sign-in renewed. Your Apple Home pairing is unchanged. Close this page.'
    : 'Private setup complete. Source video, audio and HomeKit remain untested. Close this page.';
  return `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${title}</title>
<style nonce="${nonce}">:root{font:16px system-ui;color-scheme:dark;background:#222;color:#eee}body{max-width:560px;margin:5vh auto;padding:24px}h1{font-size:26px}form{background:#303033;border:1px solid #555;border-radius:14px;padding:24px}label{display:block;margin:14px 0}input{display:block;box-sizing:border-box;width:100%;padding:12px;margin-top:6px;background:#242426;color:inherit;border:1px solid #666;border-radius:8px;font:inherit}button{padding:12px 18px;border-radius:8px;border:0;font:inherit;cursor:pointer}button[type=submit]{background:#3584e4;color:white}p{line-height:1.5}pre{white-space:pre-wrap;overflow-wrap:anywhere}#cancel{margin-top:20px}</style>
<h1>${title}</h1><p>${intro} Nothing will open a camera, pair HomeKit, or start recording here. This page expires in five minutes.</p>
<form id="password" method="post" autocomplete="off"><label>Email<input name="email" type="email" autocomplete="off" required maxlength="320"></label><label>Password<input name="password" type="password" autocomplete="off" required maxlength="1024"></label><button type="submit">Sign in privately</button></form>
<form id="mfa" method="post" autocomplete="off" hidden><label>Ring verification code<input name="code" type="text" inputmode="numeric" autocomplete="one-time-code" required pattern="[0-9]{4,10}" maxlength="10"></label><button type="submit">Verify once</button></form>
<p id="status" role="status">One sign-in attempt and one verification submission are allowed. Keep credentials out of chat.</p><pre id="metadata"></pre><button id="cancel">Cancel setup</button>
<script nonce="${nonce}">const p=document.querySelector('#password'),m=document.querySelector('#mfa'),s=document.querySelector('#status'),c=document.querySelector('#cancel');
async function send(route,value){const response=await fetch(location.pathname+route,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(value),cache:'no-store',credentials:'omit'});if(!response.ok)throw Error();return response.json();}
function failed(){p.hidden=true;m.hidden=true;s.textContent='Setup stopped. No camera stream was requested. Close this page.';c.disabled=true;}
async function submit(event,route){event.preventDefault();const form=event.currentTarget,values=Object.fromEntries(new FormData(form));for(const input of form.querySelectorAll('input'))input.value='';for(const button of document.querySelectorAll('button[type=submit]'))button.disabled=true;
try{const result=await send(route,values);if(result.state==='mfa-required'){p.hidden=true;m.hidden=false;m.querySelector('button').disabled=false;s.textContent='Enter the code provided by Ring. One verification submission is available.';}else if(result.state==='complete'){p.hidden=true;m.hidden=true;s.textContent='${success}';if(result.metadata)document.querySelector('#metadata').textContent=JSON.stringify(result.metadata,null,2);c.disabled=true;}else failed();}catch{failed();}}
p.addEventListener('submit',event=>submit(event,'password'));m.addEventListener('submit',event=>submit(event,'mfa'));c.addEventListener('click',async()=>{try{await send('cancel',{});}finally{failed();}});</script></html>`;
}

/** Local one-use capability page. Construction/import alone has no account access. */
export async function startPrivateSetup(options: {privateDirectory: string; mode?: 'setup' | 'renew'; lifetimeMs?: number; workerFactory?: (lifetimeMs: number) => PrivateSetupWorker}) {
  const directory = resolve(options.privateDirectory), lifetimeMs = options.lifetimeMs ?? 300000;
  if (!Number.isInteger(lifetimeMs) || lifetimeMs < 1 || lifetimeMs > 300000) denied();
  await validatePrivateDirectory(directory);
  const tokenPath = join(directory, 'ring-refresh-token.txt'), metadataPath = join(directory, 'ring-setup.json');
  const renew = options.mode === 'renew';
  if (!renew) { await absent(tokenPath); await absent(metadataPath); }
  const capability = randomBytes(32).toString('base64url'), base = `/${capability}/`;
  const renewal = renew ? await beginRingRenewal(directory) : undefined;
  const systemId = renewal?.systemId ?? randomUUID();
  const deadline = performance.now() + lifetimeMs;
  let worker: PrivateSetupWorker;
  try { worker = (options.workerFactory ?? launchPrivateSetupWorker)(lifetimeMs); }
  catch { renewal?.release(); denied(); }
  let closure: Promise<void> | undefined, released = false;
  const closeWorker = () => closure ??= Promise.resolve().then(() => worker.close());
  const release = () => {
    if (released) return;
    released = true;
    renewal?.release();
  };
  let state: 'idle' | 'busy' | 'mfa' | 'closed' = 'idle', expectedWorkerClose = false;
  let stopping: Promise<void> | undefined, timer: NodeJS.Timeout | undefined;
  let finish!: (result: PrivateSetupResult) => void; const done = new Promise<PrivateSetupResult>(yes => { finish = yes; });
  const server = createServer(); server.requestTimeout = 5000; server.headersTimeout = 5000; server.maxHeadersCount = 24;
  let origin = '';
  const stop = (result: PrivateSetupResult = {state: 'cancelled'}) => stopping ??= (async () => {
    state = 'closed'; clearTimeout(timer); expectedWorkerClose = true;
    let outcome = result;
    try { await closeWorker(); release(); } catch { outcome = {state: 'failed'}; }
    await new Promise<void>(yes => { server.close(() => yes()); server.closeAllConnections(); }); finish(outcome);
  })();
  server.on('request', (request, response) => {
    const headers = {'Cache-Control': 'no-store, max-age=0', Pragma: 'no-cache', 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff', 'Cross-Origin-Resource-Policy': 'same-origin'};
    const send = (code: number, body: object) => { response.writeHead(code, {...headers, 'Content-Type': 'application/json'}); response.end(JSON.stringify(body)); };
    if (request.socket.remoteAddress !== '127.0.0.1' || request.headers.host !== origin.slice(7) || state === 'closed') { send(404, {error: 'unavailable'}); return; }
    if (request.method === 'GET' && request.url === base) {
      const nonce = randomBytes(16).toString('base64');
      response.writeHead(200, {...headers, 'Content-Type': 'text/html; charset=utf-8',
        'Content-Security-Policy': `default-src 'none'; script-src 'nonce-${nonce}'; style-src 'nonce-${nonce}'; connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'`});
      response.end(page(nonce, renew)); return;
    }
    if (request.method !== 'POST' || ![`${base}password`, `${base}mfa`, `${base}cancel`].includes(request.url ?? '')
        || request.headers.origin !== origin || request.headers['sec-fetch-site'] && request.headers['sec-fetch-site'] !== 'same-origin'
        || request.headers['content-type']?.split(';')[0] !== 'application/json') { send(403, {error: 'unavailable'}); return; }
    void (async () => {
      let chunks: Buffer[] = [], size = 0;
      try {
        for await (const part of request) { size += part.length; if (size > 8192) throw new Error(); chunks.push(Buffer.from(part)); }
        const value = JSON.parse(Buffer.concat(chunks).toString()); chunks = [];
        if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error();
        if (request.url === `${base}cancel`) { send(200, {state: 'cancelled'}); void stop(); return; }
        const password = request.url === `${base}password`;
        if (password ? state !== 'idle' : state !== 'mfa') { send(409, {error: 'unavailable'}); return; }
        state = 'busy';
        response.once('close', () => { if (!response.writableFinished) void stop(); });
        const result = password ? await worker.password({email: value.email, password: value.password, systemId}) : await worker.mfa(value.code);
        for (const key of Object.keys(value)) value[key] = undefined;
        if (state !== 'busy') throw new Error();
        if (result.state === 'mfa-required' && password) { state = 'mfa'; send(200, result); return; }
        if (result.state !== 'verified' || typeof result.refreshToken !== 'string' || !result.refreshToken || result.refreshToken.length > 32768 || /\s/.test(result.refreshToken)) throw new Error();
        const metadata = safeMetadata(result.metadata, systemId);
        expectedWorkerClose = true;
        await closeWorker();
        const allowed = () => state === 'busy' && !response.destroyed && performance.now() < deadline;
        if (!allowed()) denied();
        if (renewal) {
          renewal.commit(metadata, result.refreshToken, allowed);
          release();
        } else {
          await validatePrivateDirectory(directory);
          if (!allowed()) denied();
          await saveNewSecret(directory, tokenPath, result.refreshToken + '\n');
          await saveNewSecret(directory, metadataPath, JSON.stringify(metadata, null, 2) + '\n');
        }
        const complete = renew ? {state: 'complete' as const} : {state: 'complete' as const, metadata};
        send(200, complete);
        void stop(complete);
      } catch {
        if (!response.headersSent && !response.destroyed) send(400, {error: 'Setup stopped. No camera stream was requested.'});
        void stop({state: 'failed'});
      }
    })();
  });
  try { await new Promise<void>((yes, no) => { server.once('error', no); server.listen(0, '127.0.0.1', () => yes()); }); }
  catch { await closeWorker(); release(); denied(); }
  const address = server.address(); if (!address || typeof address === 'string') { await stop({state: 'failed'}); denied(); }
  origin = `http://127.0.0.1:${address.port}`;
  timer = setTimeout(() => { void stop({state: 'expired'}); }, Math.max(1, deadline - performance.now()));
  if (worker.done) void worker.done.then(() => { if (!expectedWorkerClose) void stop({state: 'failed'}); }, () => { if (!expectedWorkerClose) void stop({state: 'failed'}); });
  return {url: origin + base, done, close: () => stop()};
}

async function main() {
  const [mode, directory] = process.argv.slice(2);
  if (process.argv.length !== 4 || (mode !== '--serve' && mode !== '--renew') || !directory) denied();
  if (resolve(directory) !== qualificationDirectory) denied();
  const setup = await startPrivateSetup({privateDirectory: directory, mode: mode === '--renew' ? 'renew' : 'setup'});
  const cancel = () => { void setup.close(); }; process.once('SIGINT', cancel); process.once('SIGTERM', cancel);
  console.log(`Private setup: ${setup.url}`);
  const result = await setup.done; process.removeListener('SIGINT', cancel); process.removeListener('SIGTERM', cancel);
  const success = mode === '--renew' ? 'Ring sign-in renewed. HomeKit pairing unchanged.' : 'Private setup complete. Source media remains untested.';
  console.log(result.state === 'complete' ? success : 'Private setup stopped. No camera stream was requested.');
  if (result.state === 'failed') process.exitCode = 1;
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) void main().catch(() => { console.error('Private setup could not start. No camera stream was requested.'); process.exitCode = 1; });

import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, lstat, rm, chmod, symlink } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { randomUUID } from 'node:crypto';
import { request } from 'node:http';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import { startPrivateSetup, launchPrivateSetupWorker } from '../src/private-setup.ts';
import type { PrivateSetupWorker } from '../src/private-setup.ts';
import { createSetupController, selectedSetupMetadata, createSdkSetupTransport, SETUP_CAMERA_ID, SETUP_CAMERA_NAME } from '../src/private-setup-worker.ts';

const inventory = () => ({stickup_cams: [{id: Number(SETUP_CAMERA_ID), description: SETUP_CAMERA_NAME, kind: 'stickup_cam_mini',
  settings: {live_view_disabled: false, motion_detection_enabled: true, enable_audio_recording: true, enable_vod: 1},
  alerts: {connection: 'online'}, features: {motions_enabled: true}, address: 'PRIVATE_ADDRESS', latitude: 123, device_id: 'PRIVATE_ID'},
  {id: 987, description: 'PRIVATE_OTHER_CAMERA', kind: 'private', settings: {}}], doorbots: [], authorized_doorbots: []});
const authenticated = () => ({state: 'authenticated' as const, refreshToken: 'GENERATED_PRIVATE_TOKEN', inventory: inventory()});
const exec = promisify(execFile);
function http(url: string, options: {method?: string; headers?: Record<string, string>; body?: string} = {}) {
  return new Promise<{code: number; headers: import('node:http').IncomingHttpHeaders; body: string}>((yes, no) => {
    const req = request(url, {method: options.method ?? 'GET', headers: options.headers, timeout: 3000}, response => {
      let body = ''; response.setEncoding('utf8'); response.on('data', data => { body += data; }); response.on('end', () => yes({code: response.statusCode!, headers: response.headers, body}));
    });
    req.on('error', no); req.on('timeout', () => req.destroy(new Error('generated-http-timeout'))); req.end(options.body);
  });
}
const headers = (url: string) => ({Origin: new URL(url).origin, 'Content-Type': 'application/json', 'Sec-Fetch-Site': 'same-origin'});

test('selected metadata projection rejects wrong/ambiguous IDs and names and never exposes other devices', () => {
  const systemId = randomUUID(), result = selectedSetupMetadata(inventory(), systemId);
  assert.equal(result.cameraId, SETUP_CAMERA_ID); assert.equal(result.name, SETUP_CAMERA_NAME); assert.equal(result.systemId, systemId);
  assert.equal(result.sourceMediaTested, false); assert.equal(result.sourceCodecs, 'unknown'); assert.equal(result.sourceResolution, 'unknown');
  assert.equal(result.online, true); assert.equal(result.privacy.liveViewDisabled, false);
  assert.doesNotMatch(JSON.stringify(result), /PRIVATE_|latitude|address|device_id/);
  const wrong = inventory(); wrong.stickup_cams[0].description = 'Other Camera'; assert.throws(() => selectedSetupMetadata(wrong, systemId));
  const duplicate = inventory(); duplicate.stickup_cams.push(duplicate.stickup_cams[0]); assert.throws(() => selectedSetupMetadata(duplicate, systemId));
  assert.throws(() => selectedSetupMetadata({stickup_cams: []}, systemId)); assert.throws(() => selectedSetupMetadata(inventory(), 'invalid'));
});

test('controller enforces one password plus one MFA, cancellation and bounded operation failure', async () => {
  let passwords = 0, codes = 0, closed = 0;
  const controller = createSetupController(() => ({password: async () => { passwords++; return {state: 'mfa-required'}; },
    mfa: async () => { codes++; return authenticated(); }, close: () => { closed++; }}), randomUUID());
  assert.deepEqual(await controller.password('fixture@example.test', 'GENERATED_PASSWORD'), {state: 'mfa-required'});
  await assert.rejects(() => controller.password('fixture@example.test', 'again'));
  const verified = await controller.mfa('123456'); assert.equal(verified.state, 'verified');
  await assert.rejects(() => controller.mfa('123456')); await controller.close();
  assert.deepEqual({passwords, codes, closed}, {passwords: 1, codes: 1, closed: 1});
  const timeout = createSetupController(() => ({password: () => new Promise(() => {}), mfa: async () => authenticated(), close() {}}), randomUUID(), 20);
  await assert.rejects(() => timeout.password('fixture@example.test', 'GENERATED_PASSWORD'), /private-setup-failed/);
  let late!: (value: ReturnType<typeof authenticated>) => void;
  const cancelled = createSetupController(() => ({password: () => new Promise(yes => { late = yes; }), mfa: async () => authenticated(), close() {}}), randomUUID());
  const pending = cancelled.password('fixture@example.test', 'GENERATED_PASSWORD'); await new Promise(yes => setImmediate(yes));
  await cancelled.close(); late(authenticated()); await assert.rejects(() => pending);
});

test('actual SDK auth contract uses fresh identity and exactly the allowed mocked endpoints', {timeout: 5000}, async () => {
  const native = globalThis.fetch, calls: Array<{url: string; method: string}> = [], systemId = randomUUID(); let registration: unknown;
  globalThis.fetch = async (input, options) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
    calls.push({url, method: options?.method ?? 'GET'});
    if (calls.length === 1) return new Response(JSON.stringify({tsv_state: 'totp'}), {status: 412});
    if (url === 'https://oauth.ring.com/oauth/token') return new Response(JSON.stringify({access_token: 'GENERATED_ACCESS', refresh_token: 'GENERATED_REFRESH', expires_in: 3600}));
    if (url === 'https://api.ring.com/clients_api/session') { registration = JSON.parse(options?.body as string); return new Response('{}'); }
    assert.equal(url, 'https://api.ring.com/clients_api/ring_devices'); return new Response(JSON.stringify(inventory()));
  };
  const transport = await createSdkSetupTransport(systemId);
  try {
    assert.deepEqual(await transport.password('fixture@example.test', 'GENERATED_PASSWORD'), {state: 'mfa-required'});
    const result = await transport.mfa('123456'); assert.equal(result.state, 'authenticated');
    if (result.state === 'authenticated') {
      const token = JSON.parse(Buffer.from(result.refreshToken, 'base64').toString());
      const {generateUuid} = await import('ring-client-api/util'); assert.equal(token.hid, generateUuid(systemId));
      assert.deepEqual(registration, {device: {hardware_id: generateUuid(systemId), metadata: {api_version: 11, device_model: 'Halo single-camera qualification'}, os: 'android'}});
    }
    assert.deepEqual(calls, [{url: 'https://oauth.ring.com/oauth/token', method: 'POST'}, {url: 'https://oauth.ring.com/oauth/token', method: 'POST'},
      {url: 'https://api.ring.com/clients_api/session', method: 'POST'},
      {url: 'https://api.ring.com/clients_api/ring_devices', method: 'GET'}]);
    await assert.rejects(() => globalThis.fetch('https://example.com/never-requested'));
    await transport.close(); await assert.rejects(() => globalThis.fetch('https://api.ring.com/clients_api/ring_devices'));
    assert.equal(calls.length, 4);
  } finally { await transport.close(); globalThis.fetch = native; }
});

test('a failed fresh application registration never retries or reads inventory', async () => {
  const native = globalThis.fetch, calls: string[] = [];
  globalThis.fetch = async input => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url; calls.push(url);
    return url.endsWith('/oauth/token') ? new Response(JSON.stringify({access_token: 'GENERATED_ACCESS', refresh_token: 'GENERATED_REFRESH'})) : new Response('{}', {status: 500});
  };
  const transport = await createSdkSetupTransport(randomUUID());
  try {
    await assert.rejects(() => transport.password('fixture@example.test', 'GENERATED_PASSWORD'));
    assert.deepEqual(calls, ['https://oauth.ring.com/oauth/token', 'https://api.ring.com/clients_api/session']);
  } finally { await transport.close(); globalThis.fetch = native; }
});

test('local capability UI rejects cross-origin/host requests and saves only private token plus safe selected metadata', {timeout: 10000}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-private-browser-')); let closed = 0, attempts = 0, codes = 0;
  let systemId = '';
  const worker: PrivateSetupWorker = {password: async value => { attempts++; systemId = value.systemId; assert.equal(value.password, 'GENERATED_PASSWORD'); return {state: 'mfa-required'}; },
    mfa: async code => { codes++; assert.equal(code, '123456'); return {state: 'verified', refreshToken: 'GENERATED_PRIVATE_TOKEN', metadata: selectedSetupMetadata(inventory(), systemId)}; },
    close: async () => { closed++; }};
  const session = await startPrivateSetup({privateDirectory: directory, workerFactory: () => worker});
  try {
    const initial = await http(session.url); assert.equal(initial.code, 200); assert.match(String(initial.headers['content-security-policy']), /frame-ancestors 'none'/);
    assert.equal(initial.headers['cache-control'], 'no-store, max-age=0'); assert.match(initial.body, /type="password"/);
    assert.equal((initial.body.match(/<form[^>]*method="post"/g) ?? []).length, 2, 'script failure cannot put credentials in a query string');
    assert.doesNotMatch(initial.body, /GENERATED_PASSWORD|GENERATED_PRIVATE_TOKEN/);
    assert.equal((await http(session.url + 'password', {method: 'POST', headers: {...headers(session.url), Origin: 'https://evil.test'}, body: '{}'})).code, 403);
    assert.equal((await http(session.url, {headers: {Host: 'evil.test'}})).code, 404);
    assert.equal((await http(new URL('/wrong/', session.url).href)).code, 403);
    const password = await http(session.url + 'password', {method: 'POST', headers: headers(session.url), body: JSON.stringify({email: 'fixture@example.test', password: 'GENERATED_PASSWORD'})});
    assert.deepEqual(JSON.parse(password.body), {state: 'mfa-required'});
    assert.equal((await http(session.url + 'password', {method: 'POST', headers: headers(session.url), body: '{}'})).code, 409);
    const verified = await http(session.url + 'mfa', {method: 'POST', headers: headers(session.url), body: '{"code":"123456"}'});
    assert.equal(verified.code, 200); assert.equal(JSON.parse(verified.body).state, 'complete');
    assert.doesNotMatch(verified.body, /GENERATED_PRIVATE_TOKEN|PRIVATE_OTHER_CAMERA|PRIVATE_ADDRESS/);
    assert.equal((await session.done).state, 'complete'); assert.equal(attempts, 1); assert.equal(codes, 1); assert.ok(closed >= 1);
    assert.equal(await readFile(join(directory, 'ring-refresh-token.txt'), 'utf8'), 'GENERATED_PRIVATE_TOKEN\n');
    const metadata = JSON.parse(await readFile(join(directory, 'ring-setup.json'), 'utf8')); assert.equal(metadata.systemId, systemId); assert.equal(metadata.cameraId, SETUP_CAMERA_ID);
    for (const file of ['ring-refresh-token.txt', 'ring-setup.json']) assert.equal((await lstat(join(directory, file))).mode & 0o777, 0o600);
    await assert.rejects(() => startPrivateSetup({privateDirectory: directory, workerFactory: () => worker}));
  } finally { await session.close(); await rm(directory, {recursive: true, force: true}); }
});

test('cancel, expiry, oversized input and private-directory failures never save credentials', {timeout: 10000}, async () => {
  for (const action of ['cancel', 'expired', 'oversized']) {
    const directory = await mkdtemp(join(tmpdir(), 'halo-private-stop-'));
    const worker: PrivateSetupWorker = {password: async () => { throw new Error('never'); }, mfa: async () => { throw new Error('never'); }, close: async () => {}};
    const session = await startPrivateSetup({privateDirectory: directory, lifetimeMs: action === 'expired' ? 30 : 300000, workerFactory: () => worker});
    try {
      if (action === 'cancel') await http(session.url + 'cancel', {method: 'POST', headers: headers(session.url), body: '{}'});
      if (action === 'oversized') await http(session.url + 'password', {method: 'POST', headers: headers(session.url), body: 'x'.repeat(9000)}).catch(() => {});
      assert.equal((await session.done).state, action === 'cancel' ? 'cancelled' : action === 'expired' ? 'expired' : 'failed');
      await assert.rejects(() => lstat(join(directory, 'ring-refresh-token.txt')), {code: 'ENOENT'});
      await assert.rejects(() => lstat(join(directory, 'ring-setup.json')), {code: 'ENOENT'});
    } finally { await session.close(); await rm(directory, {recursive: true, force: true}); }
  }
  const directory = await mkdtemp(join(tmpdir(), 'halo-private-permission-'));
  try {
    await chmod(directory, 0o755); await assert.rejects(() => startPrivateSetup({privateDirectory: directory})); await chmod(directory, 0o700);
    await symlink(directory, join(directory, 'symlink')); await assert.rejects(() => startPrivateSetup({privateDirectory: join(directory, 'symlink')}));
  } finally { await rm(directory, {recursive: true, force: true}); }
});

test('setup expiry before a worker can spawn proves no process was started and leaves the RPC closed', {timeout: 5000}, async () => {
  const expired = launchPrivateSetupWorker(1);
  await expired.done;
  await assert.rejects(expired.mfa('000000'), /rpc-unavailable/);
  await expired.close();
});

test('independent real setup guard closes inert workers on deadline and explicit cancellation without account access', {timeout: 10000}, async () => {
  const deadline = launchPrivateSetupWorker(250); await deadline.done; await deadline.close();
  const cancelled = launchPrivateSetupWorker(3000); await cancelled.close(); await cancelled.done;
});

test('executable refuses any credential destination outside this prototype private directory', {timeout: 5000}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-wrong-setup-cli-'));
  try {
    const entry = fileURLToPath(new URL('../src/private-setup.ts', import.meta.url));
    for (const mode of ['--serve', '--renew']) await assert.rejects(() => exec(process.execPath, [entry, mode, directory], {timeout: 3000, env: {}}));
    await assert.rejects(() => lstat(join(directory, 'ring-refresh-token.txt')), {code: 'ENOENT'});
  } finally { await rm(directory, {recursive: true, force: true}); }
});

import test from 'node:test';
import type {TestContext} from 'node:test';
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {cp, chmod, link, lstat, mkdir, mkdtemp, readFile, readdir, rm, symlink, unlink, writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {createInterface} from 'node:readline';
import {tmpdir} from 'node:os';
import {claimPhysicalRun} from '../src/physical-run-claim.ts';
import {startPrivateSetup} from '../src/private-setup.ts';
import type {PrivateSetupWorker} from '../src/private-setup.ts';
import {createSdkSetupTransport, createSetupController, selectedSetupMetadata, SETUP_CAMERA_ID, SETUP_CAMERA_NAME} from '../src/private-setup-worker.ts';
import type {SetupStep} from '../src/private-setup-worker.ts';

const inventory = () => ({stickup_cams: [{id: Number(SETUP_CAMERA_ID), description: SETUP_CAMERA_NAME,
  kind: 'stickup_cam_mini_v3', settings: {motion_detection_enabled: true}}]});
const token = 'ring-refresh-token.txt';
const setup = 'ring-setup.json';
const marker = 'physical-run-claims/active.json';
const post = async (base: string, path: string, body: object = {}) => fetch(base + path, {
  method: 'POST', headers: {'Content-Type': 'application/json', Origin: new URL(base).origin}, body: JSON.stringify(body),
});

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return {promise, resolve};
}

async function fixture(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), 'halo-generated-renewal-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const directory = join(root, 'private');
  await mkdir(directory, {mode: 0o700});
  const path = (name: string) => join(directory, name);
  const systemId = randomUUID();
  const metadata = selectedSetupMetadata(inventory(), systemId);
  const files: Record<string, string> = {
    [token]: 'generated-expired\n', [setup]: JSON.stringify(metadata),
    'ring-push.json': 'generated-push', 'physical-run-claims/run-finished.json': 'generated-stale-grant',
    'replacement-identity.json': JSON.stringify({systemId, cameraId: SETUP_CAMERA_ID, username: 'generated'}),
    'homekit-replacement/AccessoryInfo.generated.json': 'generated-controller',
    'test-identity.json': 'generated-prior-identity', 'homekit-qualification/AccessoryInfo.generated.json': 'generated-prior-controller',
  };
  for (const name of ['homekit-replacement', 'homekit-qualification', 'physical-run-claims']) await mkdir(path(name), {mode: 0o700});
  for (const [name, data] of Object.entries(files)) await writeFile(path(name), data, {mode: 0o600});
  const fingerprint = async (name: string) => {
    const stat = await lstat(path(name), {bigint: true});
    return [stat.ino, stat.ctimeNs, stat.mode, await readFile(path(name), 'utf8')];
  };
  const original = await Promise.all(Object.keys(files).map(fingerprint));
  const unchanged = async (...except: string[]) => {
    for (const [i, name] of Object.keys(files).entries())
      if (!except.includes(name)) assert.deepEqual(await fingerprint(name), original[i], name);
    assert.ok(!(await readdir(directory)).some(name => name.startsWith('.renew-')));
  };
  const verified = {state: 'verified' as const, metadata, refreshToken: 'generated-new'};
  const begin = async (overrides: Partial<PrivateSetupWorker> = {}, lifetimeMs = 5000) => {
    const session = await startPrivateSetup({privateDirectory: directory, mode: 'renew', lifetimeMs,
      workerFactory: () => ({password: async () => verified, mfa: async () => assert.fail(), close: async () => {}, ...overrides})});
    t.after(session.close);
    return session;
  };
  return {root, directory, path, systemId, metadata, begin, unchanged, verified};
}

test('renewal runs SDK password and MFA against generated responses, replacing only the token under the same Ring hardware ID', async t => {
  const f = await fixture(t);
  const native = globalThis.fetch, calls: string[] = [];
  const {generateUuid} = await import('ring-client-api/util');
  const hardware = generateUuid(f.systemId);
  const before = await lstat(f.path(token));
  globalThis.fetch = async (input, options) => {
    const url = String(input);
    calls.push(url);
    if (url.endsWith('/oauth/token')) {
      assert.equal(new Headers(options?.headers).get('hardware_id'), hardware);
      if (calls.length === 1) return Response.json({tsv_state: 'totp'}, {status: 412});
      return Response.json({access_token: 'generated-access', refresh_token: 'generated-rotated', expires_in: 3600});
    }
    if (url.endsWith('/session')) return Response.json({});
    assert.ok(url.endsWith('/ring_devices'));
    return Response.json(inventory());
  };
  const transport = await createSdkSetupTransport(f.systemId);
  const controller = createSetupController(() => transport, f.systemId);
  try {
    const session = await f.begin({
      password: value => {assert.equal(value.systemId, f.systemId); return controller.password(value.email, value.password);},
      mfa: controller.mfa, close: controller.close,
    });
    // Only this captured, unpatched fetch reaches the disposable loopback UI.
    const send = async (path: string, value: object) => native(session.url + path, {method: 'POST',
      headers: {Origin: new URL(session.url).origin, 'Content-Type': 'application/json'}, body: JSON.stringify(value)});
    const page = await native(session.url);
    assert.match(await page.text(), /Renew Ring sign-in/);
    assert.equal(calls.length, 0);
    assert.equal((await send('mfa', {code: '123456'})).status, 409);
    const password = await send('password', {email: 'fixture@example.test', password: 'generated-password'});
    assert.deepEqual(await password.json(), {state: 'mfa-required'});
    assert.equal((await send('password', {})).status, 409);
    await f.unchanged();
    assert.deepEqual(await (await send('mfa', {code: '123456'})).json(), {state: 'complete'});
    assert.deepEqual(await session.done, {state: 'complete'});
    assert.deepEqual(calls.map(url => new URL(url).pathname), ['/oauth/token', '/oauth/token', '/clients_api/session', '/clients_api/ring_devices']);
    const after = await lstat(f.path(token));
    assert.notEqual(after.ino, before.ino);
    assert.equal(after.mode & 0o777, 0o600);
    const wrapped = JSON.parse(Buffer.from(await readFile(f.path(token), 'utf8'), 'base64').toString());
    assert.equal(wrapped.hid, hardware);
    assert.equal(wrapped.rt, 'generated-rotated');
    await f.unchanged(token);
    await assert.rejects(lstat(f.path(marker)), {code: 'ENOENT'});
    await assert.rejects(startPrivateSetup({privateDirectory: f.directory}));
  } finally { await transport.close(); globalThis.fetch = native; }
});

test('an OAuth response with a missing or unusable raw refresh token stops before registration', async () => {
  const native = globalThis.fetch;
  for (const refresh_token of [undefined, null, ' ', 'invalid\nvalue', 1]) {
    let calls = 0;
    globalThis.fetch = async () => { calls++; return Response.json({access_token: 'generated', refresh_token}); };
    const transport = await createSdkSetupTransport(randomUUID());
    try {
      await assert.rejects(transport.password('fixture@example.test', 'generated'));
      assert.equal(calls, 1);
    } finally { await transport.close(); globalThis.fetch = native; }
  }
  assert.throws(() => selectedSetupMetadata({stickup_cams: [{...inventory().stickup_cams[0], settings: null}]}, randomUUID()));
});

test('failed auth, unusable response and mismatched fresh identities keep credentials and both pairing stores intact', async t => {
  const f = await fixture(t);
  for (const changed of [{systemId: randomUUID()}, {cameraId: 'wrong'}, {kind: 'other'}, {name: 'renamed'}, {version: 2}, null, false]) {
    const session = await f.begin({password: async () => {
      if (changed === null) throw new Error('generated-sensitive-failure');
      if (typeof changed === 'boolean') return {...f.verified, refreshToken: ''};
      return {...f.verified, metadata: {...f.metadata, ...changed}} as SetupStep;
    }});
    const result = await post(session.url, 'password');
    assert.equal(result.status, 400);
    assert.doesNotMatch(await result.text(), /generated/);
    assert.deepEqual(await session.done, {state: 'failed'});
    await f.unchanged();
    await assert.rejects(lstat(f.path(marker)), {code: 'ENOENT'});
  }
});

test('a cancelled or expired page and a late worker result cannot publish a token', async t => {
  const f = await fixture(t);
  for (const action of ['cancel', 'expire', 'close-during-shutdown']) {
    const gate = deferred(), started = deferred();
    const session = await f.begin({
      password: async () => {
        if (action !== 'close-during-shutdown') { started.resolve(); await gate.promise; }
        return f.verified;
      },
      close: async () => { if (action === 'close-during-shutdown') { started.resolve(); await gate.promise; } },
    }, action === 'expire' ? 300 : 5000);
    const pending = post(session.url, 'password').catch(() => undefined);
    await started.promise;
    if (action === 'cancel') assert.equal((await post(session.url, 'cancel')).status, 200);
    if (action === 'close-during-shutdown') {
      const closing = session.close();
      await assert.rejects(f.begin());
      gate.resolve();
      await closing;
    }
    assert.equal((await session.done).state, action === 'expire' ? 'expired' : 'cancelled');
    gate.resolve();
    await pending;
    await f.unchanged();
    await assert.rejects(lstat(f.path(marker)), {code: 'ENOENT'});
  }
});

test('unproved worker closure retains the block and leaves the expired credential intact', async t => {
  const f = await fixture(t);
  const session = await f.begin({close: async () => {throw Error('unproved');}});
  assert.equal((await post(session.url, 'password')).status, 400);
  assert.equal((await session.done).state, 'failed');
  await f.unchanged();
  await assert.rejects(f.begin());
  assert.ok((await lstat(f.path(marker))).isFile());
});

test('renewal and physical commands exclude each other and cannot clear a preexisting claim or stop record', async t => {
  const f = await fixture(t);
  const grant = {version: 1, approved: true, cameraId: SETUP_CAMERA_ID, runId: 'fixture_run_1',
    expiresAt: new Date(Date.now() + 600000).toISOString(), localAddress: '192.168.242.2', controllerAddresses: ['192.168.242.3'],
    runMs: 1000, maximumSessionMs: 1000, maximumOpens: 1, totalCaptureMs: 1000, allowRecording: false, allowSourceDiagnostic: false};
  const claim = await claimPhysicalRun(f.directory, grant);
  const active = await readFile(f.path(marker));
  await assert.rejects(f.begin());
  assert.deepEqual(await readFile(f.path(marker)), active);
  await claim.completeProved();
  const session = await f.begin();
  await assert.rejects(f.begin());
  await assert.rejects(claimPhysicalRun(f.directory, {...grant, runId: 'fixture_run_2'}), /claim-denied/);
  await session.close();
  await writeFile(f.path('qualification-stop.json'), 'generated');
  await assert.rejects(f.begin());
  await f.unchanged();
});

test('renewal rejects stale or unsafe saved state before any worker or token replacement', async t => {
  const f = await fixture(t);
  let launched = false;
  const denied = () => assert.rejects(startPrivateSetup({mode: 'renew', privateDirectory: f.directory,
    workerFactory: () => { launched = true; throw Error(); }}));
  await chmod(f.path(token), 0o644);
  await denied();
  await chmod(f.path(token), 0o600);
  for (const change of [{kind: 'wrong'}, {name: 'other'}, {cameraId: '123'}, {systemId: 'invalid'}]) {
    await writeFile(f.path(setup), JSON.stringify({...f.metadata, ...change}));
    await denied();
  }
  await writeFile(f.path(setup), JSON.stringify(f.metadata));
  await unlink(f.path(token));
  await denied();
  await symlink(f.path(setup), f.path(token));
  await denied();
  await unlink(f.path(token));
  await link(f.path(setup), f.path(token));
  await denied();
  assert.equal(launched, false);
  await assert.rejects(lstat(f.path(marker)), {code: 'ENOENT'});
});

test('a concurrent change to token, metadata, or owner marker is never overwritten or cleared', async t => {
  const f = await fixture(t);
  for (const name of [token, setup, marker]) {
    const session = await f.begin();
    const other = name === setup ? JSON.stringify({...f.metadata, systemId: randomUUID()}) : 'generated-other';
    await writeFile(f.path(name), other);
    assert.equal((await post(session.url, 'password')).status, 400);
    assert.equal((await session.done).state, 'failed');
    assert.equal(await readFile(f.path(name), 'utf8'), other);
    if (name === setup) await writeFile(f.path(setup), JSON.stringify(f.metadata));
    if (name === marker) await assert.rejects(f.begin());
    await f.unchanged(token, setup);
  }
});

test('network failures and oversized OAuth responses cannot trigger SDK retries or registration', {timeout: 3000}, async () => {
  const native = globalThis.fetch;
  for (const scenario of ['offline', 'oversized']) {
    let calls = 0;
    globalThis.fetch = async () => {
      calls++;
      if (scenario === 'offline') throw new Error('generated-network-failure');
      return Response.json({access_token: 'generated', refresh_token: 'generated', extra: 'x'.repeat(65536)});
    };
    const transport = await createSdkSetupTransport(randomUUID());
    try {
      await assert.rejects(transport.password('fixture@example.test', 'generated'), /private-setup-failed/);
      assert.equal(calls, 1);
    } finally { await transport.close(); globalThis.fetch = native; }
  }
});

test('the real renewal entry and supervised worker start inert and retire their marker on browser cancellation', {timeout: 10000}, async t => {
  const f = await fixture(t);
  // An isolated checkout resolves its own generated private directory. Run only
  // the real guard and browser entry, without ever submitting credentials.
  await cp(new URL('../src/', import.meta.url), join(f.root, 'src'), {recursive: true});
  const child = spawn(process.execPath, ['src/private-setup.ts', '--renew', f.directory],
    {cwd: f.root, env: {}, stdio: ['ignore', 'pipe', 'pipe'], timeout: 7000});
  const exit = once(child, 'exit');
  const lines = createInterface({input: child.stdout});
  try {
    const iterator = lines[Symbol.asyncIterator]();
    const initial = await iterator.next();
    const url = /^Private setup: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]+\/)$/.exec(initial.value ?? '')?.[1];
    assert.ok(url);
    const page = await fetch(url);
    assert.match(await page.text(), /Renew Ring sign-in/);
    assert.ok((await lstat(f.path(marker))).isFile());
    assert.equal((await post(url, 'cancel')).status, 200);
    assert.deepEqual(await exit, [0, null]);
    assert.equal((await iterator.next()).value, 'Private setup stopped. No camera stream was requested.');
    await f.unchanged();
    await assert.rejects(lstat(f.path(marker)), {code: 'ENOENT'});
  } finally {
    lines.close();
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
    await exit;
  }
});

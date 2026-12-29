import test from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {mkdtemp, readFile, writeFile, rm} from 'node:fs/promises';
import {existsSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {connect, createServer} from 'node:net';
import type {Socket} from 'node:net';
import {setTimeout as delay} from 'node:timers/promises';
import {channel} from 'node:diagnostics_channel';
import type {IncomingMessage} from 'node:http';
import {startQualificationConsole} from '../src/qualification-console.ts';
import {randomUUID} from 'node:crypto';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {startPrivateSetup} from '../src/private-setup.ts';
import type {PrivateSetupWorker} from '../src/private-setup.ts';
import {selectedSetupMetadata, SETUP_CAMERA_ID, SETUP_CAMERA_NAME} from '../src/private-setup-worker.ts';

const offlineFirefox = {
  skip: process.env.HALO_PROTOTYPE_OFFLINE !== '1' ? 'requires the isolated offline namespace'
    : !existsSync('/usr/bin/firefox') ? 'optional native Firefox qualification requires Firefox' : false,
  timeout: 20000,
};
type Command = (name: string, parameters?: object) => Promise<{value?: unknown}>;

async function elementId(command: Command, selector: string) {
  const found = await command('WebDriver:FindElement', {using: 'css selector', value: selector});
  const element = found as Record<string, unknown>;
  const value = element.value && typeof element.value === 'object' ? element.value as Record<string, unknown> : element;
  const id = value['element-6066-11e4-a52e-4f735466cecf'] ?? value.ELEMENT;
  assert.ok(typeof id === 'string');
  return id;
}

async function withFirefox(run: (command: Command) => Promise<void>) {
  assertPrivateLoopback();
  const profile = await mkdtemp(join(tmpdir(), 'halo-generated-firefox-'));
  const reserve = createServer(); await new Promise<void>(resolve => reserve.listen(0, '127.0.0.1', resolve));
  const address = reserve.address(); assert.ok(address && typeof address !== 'string');
  const port = address.port; await new Promise<void>(resolve => reserve.close(() => resolve()));
  await writeFile(join(profile, 'user.js'), [
    `user_pref("marionette.port", ${port});`,
    'user_pref("browser.shell.checkDefaultBrowser", false);',
    'user_pref("browser.startup.homepage_override.mstone", "ignore");',
    'user_pref("browser.startup.homepage", "about:blank");',
    'user_pref("browser.newtabpage.enabled", false);',
    'user_pref("datareporting.policy.dataSubmissionEnabled", false);',
    'user_pref("toolkit.telemetry.enabled", false);',
    'user_pref("app.update.auto", false);',
  ].join('\n'), {mode: 0o600});
  const browser = spawn('/usr/bin/firefox', ['--headless', '--no-remote', '--profile', profile, '--marionette', 'about:blank'], {
    stdio: ['ignore', 'ignore', 'ignore'], env: {...process.env, MOZ_CRASHREPORTER_DISABLE: '1'},
  });
  let socket: Socket | undefined;
  const exited = new Promise<void>(resolve => browser.once('exit', () => resolve()));
  browser.once('error', () => {});
  try {
    const deadline = performance.now() + 10000;
    while (!socket) {
      if (browser.exitCode !== null || performance.now() >= deadline) throw new Error('fresh-offline-firefox-start-failed');
      try {
        socket = await new Promise<Socket>((resolve, reject) => {
          const candidate = connect({host: '127.0.0.1', port});
          candidate.once('connect', () => resolve(candidate)); candidate.once('error', reject);
        });
      } catch {await delay(50);}
    }
    let incoming = Buffer.alloc(0), waiting: ((frame: unknown) => void) | undefined;
    const frames: unknown[] = [];
    socket.on('data', chunk => {
      incoming = Buffer.concat([incoming, chunk]);
      while (true) {
        const split = incoming.indexOf(58); if (split < 0) return;
        const length = Number(incoming.subarray(0, split).toString());
        if (!Number.isSafeInteger(length) || length < 0 || length > 1024 * 1024) {socket!.destroy(); return;}
        if (incoming.length < split + 1 + length) return;
        const frame = JSON.parse(incoming.subarray(split + 1, split + 1 + length).toString());
        incoming = incoming.subarray(split + 1 + length);
        if (waiting) {const resolve = waiting; waiting = undefined; resolve(frame);} else frames.push(frame);
      }
    });
    const next = () => frames.length ? Promise.resolve(frames.shift()) : new Promise<unknown>(resolve => {waiting = resolve;});
    const hello = await next() as {marionetteProtocol?: number}; assert.equal(hello.marionetteProtocol, 3);
    let id = 0;
    const command = async (name: string, parameters: object = {}) => {
      const current = ++id, payload = JSON.stringify([0, current, name, parameters]);
      socket!.write(`${Buffer.byteLength(payload)}:${payload}`);
      const response = await next() as [number, number, unknown, {value?: unknown}];
      assert.equal(response[0], 1); assert.equal(response[1], current);
      assert.equal(response[2], null, `generated browser command ${name} failed`); return response[3];
    };
    await command('WebDriver:NewSession');
    await run(command);
    await command('WebDriver:DeleteSession');
  } finally {
    socket?.destroy(); browser.kill('SIGTERM');
    await Promise.race([exited, delay(1000)]);
    if (browser.exitCode === null) {browser.kill('SIGKILL'); await exited;}
    await rm(profile, {recursive: true, force: true});
  }
}

/** Fresh browser profile, generated PIN and private-loopback-only fixture. */
test('Firefox native same-origin form click arms the generated console without relaxing Origin checks', offlineFirefox, async () => {
  assertPrivateLoopback();
  const commands: string[] = [];
  const console = await startQualificationConsole({cameraName: 'Generated camera', pairingPin: 'generated-only-pin',
    status: () => ({armsUsed: commands.length}), command: async command => {commands.push(command); if (command === 'motion') throw new Error('generated denial');}});
  const posts: {origin: string | undefined; contentType: string | undefined}[] = [];
  const requests = channel('http.server.request.start');
  const observe = (message: unknown) => {
    const request = (message as {request: IncomingMessage}).request;
    if (request.method === 'POST' && request.url === new URL(console.url).pathname)
      posts.push({origin: request.headers.origin, contentType: request.headers['content-type']});
  };
  requests.subscribe(observe);
  try {
    await withFirefox(async command => {
      await command('WebDriver:Navigate', {url: console.url}); assert.deepEqual(commands, []);
      const clickButton = async (choice: 'live'|'motion'|'stop') => {
        await command('WebDriver:ElementClick', {id: await elementId(command, 'button[value="' + choice + '"]')});
      };
      await clickButton('live');
      const page = await command('WebDriver:GetPageSource');
      assert.deepEqual(posts, [{origin: new URL(console.url).origin, contentType: 'application/x-www-form-urlencoded'}],
        'native Firefox POST must retain its same-origin identity');
      assert.deepEqual(commands, ['live'], 'native Firefox form submission must reach the strict same-origin command handler');
      assert.ok(!String(page.value).includes('Local same-origin form required'));
      await command('WebDriver:Navigate', {url: console.url}); assert.deepEqual(commands, ['live']);
      const rejected = await fetch(console.url, {method: 'POST', headers: {'Content-Type': 'application/x-www-form-urlencoded', Origin: 'null'}, body: 'command=live'});
      assert.equal(rejected.status, 403); assert.deepEqual(commands, ['live']);
      await clickButton('motion');
      const denied = String((await command('WebDriver:GetPageSource')).value);
      assert.match(denied, /Command denied/);
      assert.match(denied, /STOP ENTIRE TEST/);
      await command('WebDriver:Refresh');
      assert.deepEqual(commands, ['live', 'motion'], 'refresh after denial must not repeat the motion request');
      await clickButton('stop');
      assert.deepEqual(commands, ['live', 'motion', 'stop']);
    });
  } finally {
    requests.unsubscribe(observe);
    await console.close();
  }
});

test('Firefox renews a generated Ring sign-in through both forms and keeps the existing identity', offlineFirefox, async () => {
  assertPrivateLoopback();
  const directory = await mkdtemp(join(tmpdir(), 'halo-generated-renewal-'));
  const systemId = randomUUID(), tokenPath = join(directory, 'ring-refresh-token.txt'), setupPath = join(directory, 'ring-setup.json');
  const metadata = selectedSetupMetadata({stickup_cams: [{
    id: SETUP_CAMERA_ID, description: SETUP_CAMERA_NAME, kind: 'stickup_cam_mini_v3', settings: {},
  }]}, systemId);
  const saved = JSON.stringify({...metadata, verifiedAt: '2025-01-01T00:00:00.000Z'});
  const calls: string[] = [];
  const mock: PrivateSetupWorker = {
    async password(input) {
      calls.push('password');
      assert.deepEqual(input, {email: 'fixture@example.test', password: 'generated-password', systemId});
      return {state: 'mfa-required'};
    },
    async mfa(code) {
      calls.push('mfa');
      assert.equal(code, '123456');
      return {state: 'verified', refreshToken: 'generated-renewed-token', metadata};
    },
    async close() { calls.push('close'); },
  };
  try {
    await writeFile(setupPath, saved, {mode: 0o600});
    await writeFile(tokenPath, 'generated-prior-token\n', {mode: 0o600});
    const setup = await startPrivateSetup({privateDirectory: directory, mode: 'renew', workerFactory: () => mock});
    try {
      await withFirefox(async command => {
        const fill = async (name: string, text: string) => command('WebDriver:ElementSendKeys',
          {id: await elementId(command, 'input[name="' + name + '"]'), text});
        const submit = async (form: string, expected: RegExp) => {
          await command('WebDriver:ElementClick', {id: await elementId(command, form + ' button')});
          const id = await elementId(command, '#status'), deadline = performance.now() + 3000;
          let status = '';
          do {
            status = String((await command('WebDriver:GetElementText', {id})).value);
            if (expected.test(status) || status.includes('stopped')) break;
            await delay(50);
          } while (performance.now() < deadline);
          assert.match(status, expected);
        };
        await command('WebDriver:Navigate', {url: setup.url});
        assert.equal((await command('WebDriver:GetTitle')).value, 'Renew Ring sign-in');
        assert.deepEqual(calls, []);
        await fill('email', 'fixture@example.test');
        await fill('password', 'generated-password');
        await submit('#password', /Enter the code provided by Ring/);
        assert.equal(await readFile(tokenPath, 'utf8'), 'generated-prior-token\n');
        await fill('code', '123456');
        await submit('#mfa', /Ring sign-in renewed.*Apple Home pairing is unchanged/);
        assert.doesNotMatch(String((await command('WebDriver:GetPageSource')).value), /generated-(prior-token|renewed-token|password)/);
      });
      assert.equal((await setup.done).state, 'complete');
      assert.deepEqual(calls, ['password', 'mfa', 'close']);
      assert.equal(await readFile(setupPath, 'utf8'), saved);
      assert.equal(await readFile(tokenPath, 'utf8'), 'generated-renewed-token\n');
    } finally { await setup.close(); }
  } finally { await rm(directory, {recursive: true, force: true}); }
});

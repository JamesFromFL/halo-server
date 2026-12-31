/** Shell recovery and session races using isolated loopback and fully mocked APIs. */
import assert from 'node:assert/strict';
import { readFile, mkdir, writeFile } from 'node:fs/promises';
import { testBrowser, browserName } from './browser-engine.mjs';

const url = process.env.HALO_TEST_URL;
if (!url || !/^https?:\/\/(127\.0\.0\.1|localhost):[0-9]+\/?$/.test(url))
  throw new Error('Shell tests require an isolated loopback interface');
const output = process.env.HALO_BROWSER_OUTPUT;
if (!output?.startsWith('/')) throw new Error('An absolute evidence directory is required');
await mkdir(output, { recursive: true });
const origin = new URL(url).origin;
const stamp = Date.now() / 1000;
const state = process.env.HALO_STATE_FIXTURE
  ? JSON.parse(await readFile(process.env.HALO_STATE_FIXTURE, 'utf8'))
  : {
      schema: 1,
      web: { observation_age_seconds: 0, boot_id: 'fixture-web', observed_at: stamp },
      daemon: { available: true, stale: false, observed_at: stamp, error: null },
      cursor: 'fixture-web:1',
      state: {
        schema: 1,
        epoch: 'fixture-account',
        observed_at: stamp,
        daemon: {
          boot_id: 'fixture-daemon',
          version: 'fixture-version',
          uptime_seconds: 1,
          stopping: false,
          release: { managed: true },
        },
        ring: {
          authenticated: true,
          restoring: false,
          events: 'connected',
          inventory_complete: true,
        },
        scope: { profile_id: 'fixture-profile', account_generation: 1 },
        homekit: {
          enabled: true,
          adapter_boot_id: 'fixture-adapter',
          state: 'published',
          registry_revision: 1,
          selected_count: 0,
          published_count: 0,
          recording_revision: 0,
        },
        devices: [],
        activity: {
          epoch: 'fixture',
          cursor: 1,
          capacity: 256,
          entries: [
            {
              sequence: 1,
              at: stamp,
              category: 'fixture',
              action: 'fixture_status',
              outcome: 'accepted',
              camera_id: null,
            },
          ],
          truncated: false,
        },
        truncated: false,
      },
    };
state.web.observed_at = stamp;
state.web.observation_age_seconds = 0;
let stateSequence = 1;
state.cursor = state.web.boot_id + ':' + stateSequence;
// Give the activity row its own timestamp so the failure injection cannot
// break the shell footer when a fresh observation arrives during the test.
const activityTime = Math.floor(state.state.observed_at) - 60;
state.state.activity.entries[0].at = activityTime;
const configuration = {
  version: 1,
  revision: 1,
  mode: 'dual',
  plugin_host: '127.0.0.1',
  plugin_port: 18443,
  rtsp_host: '127.0.0.1',
  rtsp_port: 18554,
};
let smoothing = { available: false, code: 'unsupported' };
let pendingId;
const smoothingIds = new Set();
let session = {
  authenticated: true,
  setup_required: false,
  csrf_token: 'fixture-csrf-one',
  reauthenticated: true,
  session_id: 'fixture-session-one',
};
let delayLogin;
let delayRingLogin;
let ringLoginStatus = 'mfa_required';
let expireState = false;
const writes = [],
  errors = [],
  checks = [];
const browser = await testBrowser.launch({ headless: true });
const context = await browser.newContext({
  ignoreHTTPSErrors: true,
  viewport: { width: 1440, height: 1000 },
});
const page = await context.newPage();
page.on('pageerror', (error) => errors.push(error.message));
await context.route('**/*', async (route) => {
  const request = route.request(),
    target = new URL(request.url());
  if (target.origin !== origin) return route.abort();
  if (!target.pathname.startsWith('/api/web/v1/')) return route.continue();
  const path = target.pathname.slice('/api/web/v1/'.length);
  let result;
  if (request.method() !== 'GET') {
    writes.push(path);
    assert.equal(request.headers()['x-halo-csrf'], session.csrf_token);
    if (path === 'logout') session = { ...session, authenticated: false };
    else if (path === 'login') {
      if (delayLogin) await delayLogin;
      session = { ...session, authenticated: true, csrf_token: 'fixture-login-csrf' };
    } else if (path === 'password') {
      assert.equal(
        await page.evaluate(() => window.__shellFeeds.filter((feed) => !feed.closed).length),
        0,
        'old feed closes before password rotation',
      );
      session = {
        ...session,
        csrf_token: 'fixture-password-csrf',
        session_id: 'fixture-password-session',
      };
    } else if (path === 'configuration') {
      const params = request.postDataJSON();
      assert.equal(params.configuration.plugin_port, 18445);
      Object.assign(configuration, params.configuration, { revision: 2 });
      return route.fulfill({
        json: {
          ok: true,
          result: {
            operation_id: params.operation_id,
            status: 'completed',
            result: { saved: configuration, applied: configuration, restart_required: false },
          },
        },
      });
    } else if (path === 'live-smoothing') {
      const { operation_id, expected_revision, enabled } = request.postDataJSON();
      assert.equal(typeof operation_id, 'string');
      assert.ok(!smoothingIds.has(operation_id));
      smoothingIds.add(operation_id);
      assert.equal(enabled, smoothingIds.size === 3);
      assert.equal(expected_revision, smoothingIds.size - 1);
      if (expected_revision !== smoothing.revision)
        return route.fulfill({
          json: {
            ok: true,
            result: { operation_id, status: 'rejected', code: 'configuration_conflict' },
          },
        });
      smoothing = {
        ...smoothing,
        saved: enabled,
        revision: expected_revision + 1,
        restart_required: true,
      };
      if (enabled) {
        pendingId = operation_id;
        return route.fulfill({ json: { ok: true, result: { operation_id, status: 'pending' } } });
      }
      return route.fulfill({
        json: { ok: true, result: { operation_id, status: 'completed', result: smoothing } },
      });
    } else if (path === 'reauth') {
      session = { ...session, csrf_token: 'fixture-reauth', session_id: 'reauth-session' };
    } else if (path === 'restart') {
      assert.equal(request.postDataJSON().expected_revision, 7);
      smoothing = { ...smoothing, applied: smoothing.saved, restart_required: false };
      return route.fulfill({ json: { ok: true, result: { status: 'completed' } } });
    } else if (path === 'ring/resume') {
      assert.deepEqual(request.postDataJSON(), { challenge_id: 'fixture-challenge' });
      return route.fulfill({
        json: {
          ok: true,
          result: {
            status: 'mfa_required',
            challenge_id: 'fixture-challenge',
            remaining_seconds: 45,
          },
        },
      });
    } else if (path === 'ring/login') {
      if (delayRingLogin) await delayRingLogin;
      return route.fulfill({
        json: {
          ok: true,
          result: {
            status: ringLoginStatus,
            ...(ringLoginStatus === 'mfa_required'
              ? { challenge_id: 'fixture-challenge', expires_at: Date.now() / 1000 + 60 }
              : {}),
          },
        },
      });
    } else if (path === 'ring/challenge/fixture-challenge') {
      return route.fulfill({ json: { ok: true, result: { cancelled: true } } });
    } else
      return route.fulfill({
        status: 400,
        json: {
          ok: false,
          error: { code: 'unexpected_fixture_write', message: 'Unexpected test action' },
        },
      });
    return route.fulfill({ json: { ok: true, result: session } });
  }
  if (path === 'session') result = session;
  else if (path === 'state') {
    if (expireState) {
      session = { ...session, authenticated: false };
      return route.fulfill({
        status: 401,
        json: { ok: false, error: { code: 'session_required', message: 'Sign in again' } },
      });
    }
    state.web.observed_at = Date.now() / 1000;
    state.cursor = state.web.boot_id + ':' + ++stateSequence;
    result = state;
  } else if (path === 'configuration')
    result = { saved: configuration, applied: configuration, restart_required: false };
  else if (path === 'live-smoothing') result = smoothing;
  else if (pendingId && path === `operations/${pendingId}`)
    result = { operation_id: pendingId, status: 'completed', result: smoothing };
  else if (path === 'access') result = { canonical_url: origin, lan_enabled: false };
  else if (path === 'restart') result = { available: true, code: null, selection_revision: 7 };
  else if (path === 'sessions')
    result = { sessions: [{ session_id: session.session_id, current: true, created_at: stamp }] };
  else if (path === 'operations') result = { operations: [] };
  else
    return route.fulfill({
      status: 404,
      json: { ok: false, error: { code: 'not_found', message: 'Fixture read unavailable' } },
    });
  return route.fulfill({ json: { ok: true, result } });
});
await page.addInitScript((state) => {
  window.__shellState = state;
  window.__shellFeeds = [];
  window.EventSource = class extends EventTarget {
    closed = false;
    constructor() {
      super();
      window.__shellFeeds.push(this);
      setTimeout(() => this.push(), 50);
    }
    push() {
      if (this.closed) return;
      window.__shellState.web.observed_at = Date.now() / 1000;
      this.dispatchEvent(new MessageEvent('state', { data: JSON.stringify(window.__shellState) }));
    }
    close() {
      this.closed = true;
    }
  };
  const fetch = window.fetch.bind(window);
  window.fetch = (input, init) => {
    if (window.__delayConfiguration && String(input).endsWith('/configuration')) {
      window.__delayConfiguration = false;
      return fetch(input, init).then(
        (response) =>
          new Promise((resolve) => {
            window.__releaseConfiguration = () => resolve(response);
          }),
      );
    }
    if (window.__delayState && String(input).endsWith('/state')) {
      window.__delayState = false;
      const older = structuredClone(window.__shellState);
      older.state.daemon.version = 'obsolete-observation';
      // Ignore AbortSignal deliberately: the response could already be buffered.
      return new Promise((resolve) => {
        window.__releaseState = () =>
          resolve(new Response(JSON.stringify({ ok: true, result: older })));
      });
    }
    return fetch(input, init);
  };
}, state);
async function navigate(route) {
  await page.evaluate((route) => {
    location.hash = `/${route}`;
  }, route);
  await page.waitForFunction(
    (route) => document.querySelector('#page-title')?.textContent?.toLowerCase() === route,
    route,
  );
}
async function holdState() {
  await page.evaluate(() => {
    window.__delayState = true;
    window.__releaseState = null;
  });
  await page.getByRole('button', { name: 'Refresh server state' }).click();
  await page.waitForFunction(() => typeof window.__releaseState === 'function');
}
try {
  await page.goto(url);
  await page.getByRole('heading', { name: 'Your Halo Server' }).waitFor();
  assert.equal(await page.locator('#startup-status').count(), 0);
  checks.push('authenticated real-shaped state renders without leaving the startup fallback');

  await holdState();
  state.state.daemon.version = 'newest-observation';
  state.cursor = state.web.boot_id + ':' + ++stateSequence;
  await page.evaluate((state) => {
    window.__shellState = state;
    for (const feed of window.__shellFeeds) feed.push();
    window.__releaseState();
  }, state);
  await page.waitForFunction(() =>
    document.querySelector('.footer')?.textContent.includes('newest-observation'),
  );
  await page.waitForTimeout(100);
  assert.ok(!(await page.locator('.footer').innerText()).includes('obsolete-observation'));
  checks.push(
    'a late state read cannot overwrite newer pushed observations even when abort is ignored',
  );

  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole('button', { name: 'Open navigation' }).click();
  assert.equal(await page.locator('.main').getAttribute('inert'), '');
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.waitForFunction(() => !document.querySelector('.main')?.hasAttribute('inert'));
  checks.push('resizing an open mobile drawer to desktop restores page interaction');

  await navigate('settings');
  await page.getByRole('button', { name: 'Reload saved settings', exact: true }).waitFor();
  const smooth = page.getByRole('switch', { name: 'Smooth live video', exact: true });
  const saveSmoothing = page.getByRole('button', { name: 'Save smoothing', exact: true });
  const reloadSmoothing = page.getByRole('button', { name: 'Reload smoothing', exact: true });
  await page
    .getByText('This version of Halo does not support live smoothing.')
    .waitFor({ timeout: 5000 });
  assert.equal(await smooth.count(), 0);
  assert.ok(await page.getByLabel('Operating mode').isEnabled());
  smoothing = { available: false, code: 'unreadable', applied: true };
  await reloadSmoothing.click();
  await page
    .getByText('Halo could not read the saved smoothing setting.', { exact: false })
    .waitFor();
  assert.equal(await smooth.count(), 0);
  smoothing = { available: true, saved: true, applied: true, revision: 0, restart_required: false };
  await reloadSmoothing.click();
  await smooth.waitFor();
  assert.equal(await smooth.isChecked(), true);
  assert.equal(await saveSmoothing.isDisabled(), true);
  checks.push('older daemons and unreadable smoothing settings leave the mode controls usable');

  await smooth.press('Space');
  assert.equal(await smooth.isChecked(), false);
  const dialog = page.waitForEvent('dialog');
  await page.evaluate(() => {
    location.hash = '/overview';
  });
  await (await dialog).dismiss();
  await page.waitForURL('**/#/settings');
  assert.equal(await smooth.isChecked(), false);
  assert.ok(await page.getByRole('button', { name: 'Save settings', exact: true }).isDisabled());
  await page.getByLabel('Operating mode').selectOption('ring-only');
  smoothing.revision++;
  await saveSmoothing.click();
  await page.getByText('Live smoothing changed in another session.', { exact: false }).waitFor();
  assert.equal(await smooth.isChecked(), false);
  page.once('dialog', (dialog) => dialog.accept());
  await reloadSmoothing.click();
  await page.waitForFunction(() => document.querySelector('input[role="switch"]')?.checked);
  assert.equal(await page.getByLabel('Operating mode').inputValue(), 'ring-only');
  await page.getByLabel('Operating mode').selectOption('dual');
  checks.push(
    'keyboard access, guard, revision conflict and independent draft recovery for smoothing',
  );

  await smooth.uncheck();
  await saveSmoothing.click();
  const pending = page.getByText('Smoothing is on. Restart Halo to turn it off.');
  await pending.waitFor();
  assert.ok(await saveSmoothing.isDisabled());
  assert.equal(
    await page
      .getByText('Saved settings differ from the running server.', { exact: false })
      .count(),
    0,
  );
  assert.deepEqual(writes, ['live-smoothing', 'live-smoothing']);
  await page.locator('.toast').waitFor({ state: 'hidden' });
  for (const [width, height] of [
    [1440, 720],
    [390, 844],
  ]) {
    await page.setViewportSize({ width, height });
    await page.getByRole('heading', { name: 'Live video', exact: true }).evaluate((el) => {
      window.scrollBy(0, el.getBoundingClientRect().top - 77);
    });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1));
    await page.screenshot({ path: `${output}/smoothing-${width}.png` });
  }
  checks.push(
    'saving smoothing shows the running value and pending restart without issuing other commands',
  );
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.evaluate(() => window.__shellFeeds.at(-1).push());
  await page.evaluate(() => {
    window.__delayConfiguration = true;
  });
  await page.getByRole('button', { name: 'Reload saved settings', exact: true }).click();
  await page.waitForFunction(() => typeof window.__releaseConfiguration === 'function');
  await page.getByLabel('Operating mode', { exact: true }).selectOption('ring-only');
  await page.evaluate(() => window.__releaseConfiguration());
  await page.waitForFunction(
    () => ![...document.querySelectorAll('p')].some((p) => p.textContent === 'Loading settings…'),
  );
  assert.equal(await page.getByLabel('Operating mode', { exact: true }).inputValue(), 'ring-only');
  await page.getByLabel('Operating mode', { exact: true }).selectOption('dual');
  checks.push('a delayed settings reload preserves edits made after the read began');

  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByLabel('Plugin port', { exact: true }).fill('18445');
  await page.evaluate(() => {
    window.__releaseConfiguration = null;
    window.__delayConfiguration = true;
  });
  await page.getByRole('button', { name: 'Save settings', exact: true }).click();
  await page.waitForFunction(() => typeof window.__releaseConfiguration === 'function');
  for (const label of [
    'Operating mode',
    'Plugin loopback host',
    'Plugin port',
    'RTSP loopback host',
    'RTSP port',
  ])
    assert.equal(await page.getByLabel(label, { exact: true }).isDisabled(), true);
  await page.evaluate(() => window.__releaseConfiguration());
  await page.waitForFunction(
    () => !document.querySelector('select[aria-label="Operating mode"]').disabled,
  );
  assert.equal(await page.getByLabel('Plugin port', { exact: true }).inputValue(), '18445');
  checks.push('mobile save locks all compatibility fields until the reply settles');
  await page.getByRole('button', { name: 'Restart…', exact: true }).click();
  await page.getByRole('button', { name: 'Restart Halo', exact: true }).click();
  await page.getByLabel('Password', { exact: true }).fill('synthetic-reauth-password');
  assert.ok(!writes.includes('restart'));
  await page.getByRole('button', { name: 'Confirm', exact: true }).click();
  await page.getByText('Restart: completed', { exact: true }).waitFor();
  await pending.waitFor({ state: 'hidden' });
  await page.waitForFunction(() => !document.querySelector('input[role="switch"]')?.disabled);
  assert.equal(await smooth.isChecked(), false);
  assert.deepEqual(writes.slice(-2), ['reauth', 'restart']);
  checks.push('mobile restart waits for reauthentication and uses the original selection revision');
  await smooth.check();
  await saveSmoothing.click();
  await page.getByRole('button', { name: 'Check outcome', exact: true }).click();
  await page.getByText('Smoothing is off. Restart Halo to turn it on.').waitFor();
  assert.equal(await smooth.isChecked(), true);
  assert.equal(writes.filter((path) => path === 'live-smoothing').length, 3);
  assert.equal(writes.filter((path) => path === 'restart').length, 1);
  checks.push('a pending smoothing receipt can be checked without sending another save or restart');
  await page.getByRole('button', { name: 'Connect account…', exact: true }).click();
  await page.getByLabel('Ring email', { exact: true }).fill('fixture@example.invalid');
  await page.getByLabel('Ring password', { exact: true }).fill('synthetic-ring-password');
  await page.getByRole('button', { name: 'Connect Ring', exact: true }).click();
  await page.getByLabel('Verification code', { exact: true }).fill('111111');
  for (const hidden of [true, false]) {
    await page.evaluate((hidden) => {
      Object.defineProperty(document, 'hidden', { configurable: true, value: hidden });
      document.dispatchEvent(new Event('visibilitychange'));
    }, hidden);
  }
  await page.getByRole('button', { name: 'Resume verification' }).click();
  assert.equal(await page.getByLabel('Verification code', { exact: true }).inputValue(), '');
  assert.deepEqual(writes.slice(-2), ['ring/login', 'ring/resume']);
  await page.getByRole('button', { name: 'Cancel verification' }).click();
  await page.getByRole('button', { name: 'Connect account…', exact: true }).click();
  checks.push(
    'leaving mobile Settings clears the code and requires explicit same-session resumption',
  );
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.getByRole('button', { name: 'Connect account…', exact: true }).click();
  await page.getByLabel('Ring email', { exact: true }).fill('fixture@example.invalid');
  await page.getByLabel('Ring password', { exact: true }).fill('synthetic-ring-password');
  let finishRingLogin;
  delayRingLogin = new Promise((resolve) => {
    finishRingLogin = resolve;
  });
  await page.getByRole('button', { name: 'Connect Ring', exact: true }).click();
  await page.waitForTimeout(100);
  await page.evaluate(() => {
    Object.defineProperty(document, 'hidden', { configurable: true, value: true });
    document.dispatchEvent(new Event('visibilitychange'));
  });
  assert.equal(await page.getByLabel('Ring password', { exact: true }).inputValue(), '');
  finishRingLogin();
  await page.getByRole('button', { name: 'Resume verification' }).waitFor();
  assert.equal(await page.getByLabel('Verification code', { exact: true }).count(), 0);
  assert.equal(writes.at(-1), 'ring/login');
  await page.evaluate(() => {
    Object.defineProperty(document, 'hidden', { configurable: true, value: false });
    document.dispatchEvent(new Event('visibilitychange'));
  });
  await page.getByRole('button', { name: 'Cancel verification' }).click();
  checks.push('a valid challenge arriving after hide stays paused without resurfacing credentials');

  ringLoginStatus = 'connected';
  delayRingLogin = new Promise((resolve) => {
    finishRingLogin = resolve;
  });
  await page.getByLabel('Ring email', { exact: true }).fill('next-fixture@example.invalid');
  await page.getByLabel('Ring password', { exact: true }).fill('synthetic-ring-password');
  const connecting = page.waitForRequest((request) => request.url().endsWith('/ring/login'));
  const connectedReply = page.waitForResponse((response) => response.url().endsWith('/ring/login'));
  await page.getByRole('button', { name: 'Connect Ring', exact: true }).click();
  await connecting;
  state.state.epoch = 'replacement-account-epoch';
  state.cursor = state.web.boot_id + ':' + ++stateSequence;
  await page.evaluate((state) => {
    window.__shellState = state;
    for (const feed of window.__shellFeeds) feed.push();
  }, state);
  await page.getByLabel('Ring email', { exact: true }).waitFor({ state: 'hidden' });
  finishRingLogin();
  await connectedReply;
  await page.getByRole('button', { name: 'Connect account…', exact: true }).click();
  assert.equal(await page.getByLabel('Ring email', { exact: true }).inputValue(), '');
  await page.getByRole('button', { name: 'Connect account…', exact: true }).click();
  checks.push(
    'an account-changing SSE retires the old Ring login form before its connected HTTP reply',
  );

  await page.getByRole('button', { name: 'Change password…' }).click();
  await page.getByLabel('Current Halo password', { exact: true }).fill('synthetic-old-password');
  await page.getByLabel('New Halo password', { exact: true }).fill('synthetic-new-password');
  await page.getByLabel('Repeat new password', { exact: true }).fill('synthetic-new-password');
  await page.getByRole('button', { name: 'Change password', exact: true }).click();
  await page
    .getByText('Web password changed. Other sessions are revoked.', { exact: true })
    .waitFor();
  await page.waitForFunction(() => window.__shellFeeds.filter((feed) => !feed.closed).length === 1);
  assert.equal(writes.filter((path) => path === 'password').length, 1);
  checks.push(
    'password rotation closes the old stream, adopts the new session and starts exactly one replacement',
  );

  await holdState();
  await page.getByRole('button', { name: 'Sign out', exact: true }).click();
  await page.getByRole('heading', { name: 'Welcome back' }).waitFor();
  await page.evaluate(() => window.__releaseState());
  await page.waitForTimeout(100);
  assert.equal(await page.locator('.app').count(), 0);
  checks.push('sign-out discards delayed authenticated state');

  let finishLogin;
  delayLogin = new Promise((resolve) => {
    finishLogin = resolve;
  });
  await page.getByLabel('Username', { exact: true }).fill('admin');
  await page.getByLabel('Password', { exact: true }).fill('synthetic-test-password');
  await page.locator('form').evaluate((form) => {
    form.requestSubmit();
    form.requestSubmit();
  });
  await page.waitForTimeout(100);
  assert.equal(writes.filter((path) => path === 'login').length, 1);
  finishLogin();
  await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
  checks.push(
    'duplicate login submissions send credentials once and successful login adopts its returned session',
  );

  await navigate('overview');
  await page.locator('.footer').getByText('Halo newest-observation', { exact: true }).waitFor();
  await page.evaluate((activityTime) => {
    window.__originalDateString = Date.prototype.toLocaleString;
    Date.prototype.toLocaleString = function (...args) {
      if (location.hash === '#/activity' && this.getTime() === activityTime * 1000)
        throw new Error('Synthetic page-render failure');
      return window.__originalDateString.apply(this, args);
    };
    location.hash = '/activity';
  }, activityTime);
  await page.getByRole('heading', { name: 'This page could not be displayed' }).waitFor();
  assert.equal(await page.getByRole('navigation').count(), 1);
  await page.evaluate(() => {
    Date.prototype.toLocaleString = window.__originalDateString;
  });
  await page.getByRole('button', { name: 'Try this page again' }).click();
  await page.getByRole('heading', { name: 'Activity', exact: true, level: 2 }).waitFor();
  checks.push(
    'a page rendering failure keeps navigation visible and can recover without changing server state',
  );

  expireState = true;
  await page.getByRole('button', { name: 'Refresh server state' }).click();
  await page.getByRole('heading', { name: 'Welcome back' }).waitFor();
  checks.push('an expired session returns to sign-in instead of retaining authenticated controls');

  const blocked = await context.newPage();
  await blocked.route('**/*', (route) =>
    route.request().resourceType() === 'script' ? route.abort() : route.fallback(),
  );
  await blocked.goto(url);
  await blocked.getByRole('link', { name: 'Reload Halo', exact: true }).waitFor();
  assert.equal(await blocked.locator('#app').innerText(), '');
  await blocked.close();
  checks.push('missing JavaScript leaves a usable plain-HTML reload link');
  assert.deepEqual(errors, []);
  const receipt = {
    passed: true,
    browser: browserName,
    checks,
    page_errors: errors,
    all_api_requests_mocked: true,
    production_contacted: false,
    camera_count: state.state.devices.length,
    noncamera_count: state.state.noncamera?.devices.length ?? 0,
  };
  await writeFile(`${output}/shell-${browserName}.json`, JSON.stringify(receipt, null, 2));
  console.log(JSON.stringify(receipt, null, 2));
} finally {
  await context.close();
  await browser.close();
}

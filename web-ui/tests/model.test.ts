import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  authority,
  configurationBody,
  isFresh,
  managementSummary,
  needsAttention,
  pairingIdentity,
  selectionBody,
  stateSequence,
  tri,
  validState,
  samePairingScope,
  canResumeReset,
} from '../src/lib/model.ts';
import type {
  CameraPage,
  ConfigurationView,
  Device,
  PairingCamera,
  StateEnvelope,
} from '../src/lib/types.ts';
const state = {
  schema: 1,
  web: { observation_age_seconds: 0, boot_id: 'web-one', observed_at: 10 },
  daemon: { available: true, stale: false, observed_at: 10, error: null },
  state: {
    schema: 1,
    observed_at: 10,
    daemon: {
      boot_id: 'daemon',
      version: 'test',
      uptime_seconds: 1,
      stopping: false,
      release: { managed: false },
    },
    ring: { authenticated: true, restoring: false, events: 'connected', inventory_complete: true },
    truncated: false,
    epoch: 'account-one',
    scope: { profile_id: 'p', account_generation: 3 },
    homekit: { adapter_boot_id: 'a', registry_revision: 4, state: 'published' },
    devices: [],
    activity: { entries: [] },
  },
  cursor: 'web-one:1',
} as unknown as StateEnvelope;
test('dashboard sequences are numeric and tied to the current boot', () => {
  assert.ok(
    stateSequence({ ...state, cursor: 'web-one:10' }) >
      stateSequence({ ...state, cursor: 'web-one:9' }),
  );
  for (const cursor of [
    null,
    1,
    '1',
    'other:2',
    'web-one:0',
    'web-one:-1',
    'web-one:1e3',
    'web-one:01',
    'web-one:9007199254740992',
  ]) {
    assert.equal(validState({ ...state, cursor }), false);
  }
});
test('stale/disconnected data never appears current and unknown is not false', () => {
  assert.equal(isFresh(state, true, 10_000, 12_000), true);
  assert.equal(isFresh(state, false, 10_000, 12_000), false);
  assert.equal(isFresh(state, true, 10_000, 26_000), false);
  assert.equal(
    isFresh({ ...state, daemon: { ...state.daemon, stale: true } }, true, 10_000, 12_000),
    false,
  );
  assert.equal(tri(null), 'Unknown');
  assert.equal(tri(false), 'No');
});
test('authority changes on account/adapter/registry rather than observation time', () => {
  assert.equal(authority(state), authority({ ...state, web: { ...state.web, observed_at: 11 } }));
  assert.notEqual(authority(state), authority({ ...state, web: { ...state.web, boot_id: 'new' } }));
  assert.notEqual(
    authority(state),
    authority({ ...state, state: { ...state.state!, epoch: 'new-account' } }),
  );
});
test('selection sends a scoped toggle and revision, never replacement camera list', () => {
  const device = {
    camera_id: '42',
    scope: { profile_id: 'p', account_generation: 3, device_generation: 9 },
  } as Device;
  assert.deepEqual(selectionBody(device, 8, false, 'op'), {
    camera_id: '42',
    enabled: false,
    profile_id: 'p',
    account_generation: 3,
    expected_revision: 8,
    operation_id: 'op',
  });
});
test('configuration retains original revision and limits editable fields', () => {
  const saved = {
    version: 1,
    revision: 7,
    mode: 'homekit',
    plugin_host: '127.0.0.1',
    plugin_port: 18443,
    rtsp_host: '127.0.0.1',
    rtsp_port: 18554,
  };
  const view: ConfigurationView = { saved, applied: { ...saved }, restart_required: false };
  const draft = { ...saved, mode: 'ring-only' };
  const body = configurationBody(view, draft, 'op');
  assert.equal(body.expected_revision, 7);
  assert.equal(body.configuration.mode, 'ring-only');
  assert.equal('revision' in body.configuration, false);
  assert.equal(view.saved.mode, 'homekit');
  assert.equal(draft.mode, 'ring-only');
});
test('pairing requires current boot, revision, and selected camera', () => {
  const page = {
    profile_id: 'p',
    account_generation: 3,
    registry_revision: 4,
    boot_id: 'boot',
  } as CameraPage<PairingCamera>;
  const camera = { camera_id: '42', selected: true, pairing_revision: 9 } as PairingCamera;
  assert.equal(pairingIdentity(page, camera).pairing_revision, 9);
  assert.throws(() => pairingIdentity(page, { ...camera, pairing_revision: null }));
  assert.throws(() => pairingIdentity({ ...page, boot_id: null }, camera));
  assert.throws(() => pairingIdentity(page, { ...camera, selected: false }));
});
test('state rejects oversized and malformed summaries', () => {
  assert.equal(validState(state), true);
  assert.equal(validState({ ...state, schema: 2 }), false);
  assert.equal(
    validState({ ...state, state: { ...state.state, devices: Array(257).fill({}) } }),
    false,
  );
  assert.equal(validState(null), false);
});

test('late pairing replies cannot cross camera, scope, or panel refresh boundaries', () => {
  const request = { generation: 'account1:adapter1', deviceId: '42', serial: 1 };
  assert.equal(samePairingScope(request, { ...request }), true);
  assert.equal(samePairingScope(request, { ...request, deviceId: '43' }), false);
  assert.equal(samePairingScope(request, { ...request, generation: 'account2:adapter2' }), false);
  assert.equal(samePairingScope(request, { ...request, serial: 2 }), false);
});
test('only the original pending reset operation is resumable', () => {
  const camera = { pending_reset: true, reset_operation_id: 'reset-one' } as PairingCamera;
  assert.equal(canResumeReset(camera, 'reset-one'), true);
  assert.equal(canResumeReset(camera, 'reset-two'), false);
  assert.equal(canResumeReset({ ...camera, pending_reset: false }, 'reset-one'), false);
  assert.equal(canResumeReset(undefined, 'reset-one'), false);
});

test('browser clock skew cannot renew a stale observation or age a brand-new one', () => {
  for (const skew of [-60, 20, 60]) {
    const sample = {
      ...state,
      web: { ...state.web, observed_at: 10 + skew, observation_age_seconds: 0 },
    };
    assert.ok(isFresh(sample, true, 5000, 5001));
    sample.web.observation_age_seconds = 30;
    assert.equal(isFresh(sample, true, 5000, 5001), false);
    sample.web.observation_age_seconds = 10;
    assert.equal(isFresh(sample, true, 5000, 10000), false);
    for (const age of [-1, Infinity, NaN]) {
      sample.web.observation_age_seconds = age;
      assert.equal(isFresh(sample, true, 5000, 5001), false);
    }
  }
});

test('overview reports broken services even on a fresh feed and flags affected cameras', () => {
  const sample = structuredClone(state);
  sample.state!.homekit.state = 'stopped';
  assert.match(managementSummary(sample, true)[0], /HomeKit/);
  sample.state!.ring.events = 'offline';
  assert.match(managementSummary(sample, true)[0], /Ring events offline/);
  sample.web.accepting_operations = false;
  assert.match(managementSummary(sample, true)[0], /changes unavailable/);
  const device = {
    observed: { source_available: true, live_allowed: true },
    homekit: { selected: true, published: true },
  } as Device;
  assert.equal(needsAttention(device, true), false);
  device.homekit.delivery_failure = 'audio_alignment';
  assert.equal(needsAttention(device, true), true);
  device.homekit.delivery_failure = null;
  device.observed.source_available = null;
  assert.equal(needsAttention(device, true), true);
});

import { neededPages, expandPages } from '../src/lib/pages.ts';

test('only requested views read continuations and stale replies cannot splice activity', async () => {
  const input = structuredClone(state);
  const base = input.state!;
  const version = 'a'.repeat(64);
  base.pages = { activity: { version, total: 3, next: 1 } } as NonNullable<typeof base.pages>;
  const record = {
    at: 1,
    category: 'event',
    action: 'motion',
    outcome: 'received',
    camera_id: '42',
  };
  base.activity.entries = [{ ...record, sequence: 3 }];
  const signal = new AbortController().signal;
  const reply = {
    epoch: base.epoch,
    resource: 'activity' as const,
    version,
    offset: 1,
    total: 3,
    next: null,
    rows: [1, 2].map((sequence) => ({ ...record, sequence })),
  };
  assert.deepEqual(neededPages(input, 'overview'), []);
  assert.deepEqual(neededPages(input, 'devices'), []);
  const sections = neededPages(input, 'activity');
  const result = await expandPages(
    input,
    sections,
    async (path) => {
      assert.equal(path, 'state/activity/' + version + '/1');
      return reply;
    },
    signal,
  );
  assert.deepEqual(
    result.state!.activity.entries.map((e) => e.sequence),
    [1, 2, 3],
  );
  assert.equal(base.activity.entries.length, 1);
  for (const changed of [
    { epoch: 'other' },
    { version: 'b'.repeat(64) },
    { rows: [] },
    { next: 1 },
    { offset: 0 },
  ]) {
    await assert.rejects(
      expandPages(input, sections, async () => ({ ...reply, ...changed }), signal),
    );
  }
  await assert.rejects(expandPages(input, sections, async () => reply, AbortSignal.abort()));
});

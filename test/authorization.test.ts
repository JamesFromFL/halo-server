import test from 'node:test';
import assert from 'node:assert/strict';
import { chmodSync, mkdtempSync, writeFileSync, mkdirSync, symlinkSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { authorizedPhases, validateDeviceAuthorization, readDeviceAuthorization } from '../src/test-authorization.ts';

const good = () => ({ version: 1, approved: true, cameraId: '123', runId: 'test_123456', expiresAt: new Date(Date.now() + 600_000).toISOString(),
  localAddress: '192.168.242.25', controllerAddresses: ['192.168.242.50'], runMs: 600_000, maximumSessionMs: 90_000,
  maximumOpens: 3, totalCaptureMs: 180_000, allowRecording: true, allowSourceDiagnostic: false });
test('physical test authorization pins exactly one camera and bounded nonrenewing budgets', () => {
  const grant = validateDeviceAuthorization(good());
  assert.ok(Object.isFrozen(grant)); assert.ok(Object.isFrozen(grant.controllerAddresses));
  for (const change of [ { approved: false }, { cameraId: '*' }, { cameraId: ['123', '456'] }, { cameras: ['123'] },
    { maximumSessionMs: 90_001 }, { maximumOpens: 4 }, { totalCaptureMs: 180_001 }, { runMs: 600_001 },
    { expiresAt: new Date(Date.now() - 1).toISOString() }, { expiresAt: new Date(Date.now() + 1_300_000).toISOString() },
    { localAddress: '0.0.0.0' }, { controllerAddresses: ['8.8.8.8'] }, { controllerAddresses: ['home.local'] }, { allowRecording: undefined } ])
    assert.throws(() => validateDeviceAuthorization({ ...good(), ...change }));
});

test('grants isolate Live View, standalone recording and explicitly combined stages', () => {
  assert.deepEqual(authorizedPhases(validateDeviceAuthorization({ ...good(), allowRecording: false })), ['live']);
  assert.deepEqual(authorizedPhases(validateDeviceAuthorization(good())), ['live', 'motion']);
  for (const phase of ['live', 'motion', 'combined']) {
    const grant = validateDeviceAuthorization({ ...good(), allowedPhases: [phase] });
    assert.deepEqual(authorizedPhases(grant), [phase]);
    assert.ok(Object.isFrozen(grant.allowedPhases));
  }
  for (const allowedPhases of [[], ['live', 'live'], ['unknown'], 'live', null]) {
    assert.throws(() => validateDeviceAuthorization({ ...good(), allowedPhases }));
  }
  for (const phase of ['motion', 'combined']) {
    assert.throws(() => validateDeviceAuthorization({ ...good(), allowRecording: false, allowedPhases: [phase] }));
  }
});
test('authorization only reads owner-private files inside the isolated private directory', () => {
  const base = mkdtempSync(join(tmpdir(), 'halo-grants-'));
  try {
    const privateDirectory = join(base, 'private'); mkdirSync(privateDirectory, { mode: 0o700 });
    const allowed = join(privateDirectory, 'grant.json'); writeFileSync(allowed, JSON.stringify(good()), { mode: 0o600 });
    assert.equal(readDeviceAuthorization(allowed, privateDirectory).cameraId, '123');
    const external = join(base, 'production.json'); writeFileSync(external, JSON.stringify(good()), { mode: 0o600 });
    assert.throws(() => readDeviceAuthorization(external, privateDirectory));
    const linked = join(privateDirectory, 'linked.json'); symlinkSync(external, linked);
    assert.throws(() => readDeviceAuthorization(linked, privateDirectory));
    const shared = join(privateDirectory, 'shared.json'); writeFileSync(shared, JSON.stringify(good()), { mode: 0o644 });
    chmodSync(shared, 0o644); // A restrictive umask must not turn this negative case into a private file.
    assert.throws(() => readDeviceAuthorization(shared, privateDirectory));
  } finally { rmSync(base, { recursive: true, force: true }); }
});

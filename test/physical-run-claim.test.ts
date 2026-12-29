import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, lstat, rm, writeFile, chmod, mkdir, symlink, rename } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { createHash } from 'node:crypto';
import { claimPhysicalRun } from '../src/physical-run-claim.ts';

const exec = promisify(execFile);
function grant(runId = 'fixture_run_1') {
  return {version: 1, approved: true, cameraId: '123', runId, expiresAt: new Date(Date.now() + 600_000).toISOString(),
    localAddress: '192.168.242.2', controllerAddresses: ['192.168.242.3'], runMs: 1000, maximumSessionMs: 1000,
    maximumOpens: 1, totalCaptureMs: 1000, allowRecording: false, allowSourceDiagnostic: false};
}
const activePath = (directory: string) => join(directory, 'physical-run-claims', 'active.json');

test('one-use claim binds exact validated grant and permanently consumes runId after proved close', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-one-use-'));
  try {
    const authorization = grant(); const claim = await claimPhysicalRun(directory, authorization);
    const active = JSON.parse(await readFile(activePath(directory), 'utf8'));
    assert.equal(active.state, 'active'); assert.deepEqual(active.grant, authorization);
    const canonical = Object.fromEntries(Object.entries(authorization).sort(([a], [b]) => a.localeCompare(b)));
    assert.equal(active.grantDigest, createHash('sha256').update(JSON.stringify(canonical)).digest('hex'));
    assert.equal((await lstat(activePath(directory))).mode & 0o777, 0o600);
    assert.equal((await lstat(join(directory, 'physical-run-claims'))).mode & 0o777, 0o700);
    assert.doesNotMatch(JSON.stringify(active), /refreshToken|password|pincode/);
    await claim.completeProved(); await claim.completeProved();
    await assert.rejects(() => lstat(activePath(directory)), {code: 'ENOENT'});
    const consumed = JSON.parse(await readFile(join(directory, 'physical-run-claims', `run-${authorization.runId}.json`), 'utf8'));
    assert.equal(consumed.state, 'closure-proved'); assert.deepEqual(consumed.grant, authorization);
    await assert.rejects(() => claimPhysicalRun(directory, authorization), /claim-denied/);
    await assert.rejects(() => claimPhysicalRun(directory, {...authorization, maximumOpens: 2}), /claim-denied/);
    const next = await claimPhysicalRun(directory, grant('fixture_run_2')); await next.completeProved();
  } finally { await rm(directory, {recursive: true, force: true}); }
});

test('an active run blocks another runId and a failed contender never clears its marker', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-active-claim-'));
  try {
    const first = await claimPhysicalRun(directory, grant());
    const before = await readFile(activePath(directory));
    await assert.rejects(() => claimPhysicalRun(directory, grant('fixture_other')), /claim-denied/);
    assert.deepEqual(await readFile(activePath(directory)), before);
    await first.completeProved();
    // A failed concurrent attempt is also consumed; it cannot silently gain a new budget.
    await assert.rejects(() => claimPhysicalRun(directory, grant('fixture_other')), /claim-denied/);
  } finally { await rm(directory, {recursive: true, force: true}); }
});

test('concurrent duplicate and distinct claims admit only one owner', async () => {
  for (const duplicate of [true, false]) {
    const directory = await mkdtemp(join(tmpdir(), 'halo-concurrent-claim-'));
    try {
      const authorization = grant(), second = duplicate ? authorization : grant('fixture_run_2');
      const attempts = await Promise.allSettled([claimPhysicalRun(directory, authorization), claimPhysicalRun(directory, second)]);
      const winners = attempts.filter((result): result is PromiseFulfilledResult<Awaited<ReturnType<typeof claimPhysicalRun>>> => result.status === 'fulfilled');
      assert.equal(winners.length, 1); assert.equal(attempts.filter(result => result.status === 'rejected').length, 1);
      const active = JSON.parse(await readFile(activePath(directory), 'utf8'));
      assert.ok([authorization.runId, second.runId].includes(active.grant.runId));
      await winners[0].value.completeProved();
      await assert.rejects(() => claimPhysicalRun(directory, authorization), /claim-denied/);
      await assert.rejects(() => claimPhysicalRun(directory, second), /claim-denied/);
    } finally { await rm(directory, {recursive: true, force: true}); }
  }
});

test('an actual claimant process crash blocks replay and every new runId without automatic recovery', {timeout: 10000}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-crashed-claim-'));
  try {
    const authorization = grant(), helper = fileURLToPath(new URL('../src/physical-run-claim.ts', import.meta.url));
    const code = `import {claimPhysicalRun} from ${JSON.stringify(helper)}; await claimPhysicalRun(process.argv[1],JSON.parse(process.argv[2])); process.kill(process.pid,'SIGKILL');`;
    await assert.rejects(() => exec(process.execPath, ['--input-type=module', '-e', code, directory, JSON.stringify(authorization)],
      {timeout: 5000, env: {}}), error => (error as NodeJS.ErrnoException & {signal?: string}).signal === 'SIGKILL');
    const marker = await readFile(activePath(directory)); assert.equal(JSON.parse(marker.toString()).state, 'active');
    await assert.rejects(() => claimPhysicalRun(directory, authorization), /claim-denied/);
    await assert.rejects(() => claimPhysicalRun(directory, grant('fixture_after_crash')), /claim-denied/);
    assert.deepEqual(await readFile(activePath(directory)), marker);
  } finally { await rm(directory, {recursive: true, force: true}); }
});

test('claim validation and private nonsymlink filesystem boundaries fail before admission', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-private-claim-'));
  try {
    await assert.rejects(() => claimPhysicalRun(directory, {...grant(), approved: false}));
    await assert.rejects(() => lstat(join(directory, 'physical-run-claims')), {code: 'ENOENT'});
    await chmod(directory, 0o755); await assert.rejects(() => claimPhysicalRun(directory, grant())); await chmod(directory, 0o700);
    const actual = join(directory, 'other'); await mkdir(actual, {mode: 0o700});
    await symlink(actual, join(directory, 'physical-run-claims')); await assert.rejects(() => claimPhysicalRun(directory, grant()));
    await rm(join(directory, 'physical-run-claims')); await mkdir(join(directory, 'physical-run-claims'), {mode: 0o755});
    await chmod(join(directory, 'physical-run-claims'), 0o755);
    await assert.rejects(() => claimPhysicalRun(directory, grant()));
  } finally { await rm(directory, {recursive: true, force: true}); }
});

test('existing malformed, symlink or apparently proved active markers are never auto-cleared', async () => {
  for (const kind of ['malformed', 'proved', 'symlink']) {
    const directory = await mkdtemp(join(tmpdir(), 'halo-persistent-block-'));
    try {
      await mkdir(join(directory, 'physical-run-claims'), {mode: 0o700});
      if (kind === 'symlink') {
        await writeFile(join(directory, 'sentinel'), 'unchanged', {mode: 0o600}); await symlink(join(directory, 'sentinel'), activePath(directory));
      } else await writeFile(activePath(directory), kind === 'proved' ? '{"state":"closure-proved"}\n' : 'partial', {mode: 0o600});
      const before = await readFile(activePath(directory));
      await assert.rejects(() => claimPhysicalRun(directory, grant()), /claim-denied/);
      assert.deepEqual(await readFile(activePath(directory)), before);
    } finally { await rm(directory, {recursive: true, force: true}); }
  }
});

test('completion cannot clear a replaced active marker belonging to another owner', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-marker-owner-'));
  try {
    const claim = await claimPhysicalRun(directory, grant());
    await rename(activePath(directory), join(directory, 'old-active.json'));
    await writeFile(activePath(directory), '{"owner":"another-run"}\n', {mode: 0o600});
    await assert.rejects(() => claim.completeProved(), /claim-denied/);
    assert.deepEqual(JSON.parse(await readFile(activePath(directory), 'utf8')), {owner: 'another-run'});
    await assert.rejects(() => claimPhysicalRun(directory, grant('fixture_next_owner')), /claim-denied/);
  } finally { await rm(directory, {recursive: true, force: true}); }
});

test('in-place tampering or failed completion retains the block and cannot be retried as success', async () => {
  for (const target of ['active', 'consumed']) {
    const directory = await mkdtemp(join(tmpdir(), 'halo-tampered-claim-'));
    try {
      const authorization = grant(), claim = await claimPhysicalRun(directory, authorization);
      const path = target === 'active' ? activePath(directory) : join(directory, 'physical-run-claims', `run-${authorization.runId}.json`);
      const marker = JSON.parse(await readFile(path, 'utf8')); marker.claimNonce = 'different-owner';
      await writeFile(path, JSON.stringify(marker), {mode: 0o600});
      await assert.rejects(() => claim.completeProved(), /claim-denied/);
      await assert.rejects(() => claim.completeProved(), /claim-denied/);
      assert.ok(await lstat(activePath(directory)));
      await assert.rejects(() => claimPhysicalRun(directory, grant('fixture_after_tamper')), /claim-denied/);
    } finally { await rm(directory, {recursive: true, force: true}); }
  }
});

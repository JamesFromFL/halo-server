import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn, execFile } from 'node:child_process';
import { copyFile, mkdtemp, mkdir, writeFile, readFile, lstat, rm, chmod, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { stopQualification, verifiedTarget, verifyEmergencyStopSupport } from '../src/qualification-stop.ts';
import type { QualificationStopRecord } from '../src/qualification-stop.ts';

const helper = fileURLToPath(new URL('../src/qualification-stop.ts', import.meta.url));
const exec = promisify(execFile);
const wait = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));
async function fixture(mode = 'responsive') {
  const directory = await mkdtemp(join(tmpdir(), 'halo-stop-fixture-'));
  const root = join(directory, 'halo-one-camera-phase2'), src = join(root, 'src');
  const privateDirectory = join(directory, 'halo-one-camera-prototype-2026-11-17', 'private');
  await mkdir(privateDirectory, { mode: 0o700, recursive: true });
  await mkdir(src, {mode: 0o700, recursive: true});
  const entry = join(src, 'run-one-camera.ts'), cli = join(src, 'qualification-stop.ts');
  await copyFile(helper, cli);
  await copyFile(new URL('../src/qualification-state.ts', import.meta.url), join(src, 'qualification-state.ts'));
  await writeFile(entry, `
    import { registerStopTarget, verifyRegisteredStop } from './qualification-stop.ts';
    import { qualificationDirectory as directory } from './qualification-state.ts';
    import { fileURLToPath } from 'node:url';
    const entry=fileURLToPath(import.meta.url);
    const target=await registerStopTarget(directory,'generated_run_1',{expectedEntry:entry});
    let exclusiveDenied=false;try{await registerStopTarget(directory,'generated_run_2',{expectedEntry:entry});}catch{exclusiveDenied=true;}
    const end=async()=>{try{await target.retire();process.exit(0);}catch{process.exit(1);}};
    process.on('SIGTERM',()=>{if(process.argv[3]==='responsive')void end();});
    process.stdin.setEncoding('utf8');process.stdin.on('data',async text=>{if(text.trim()==='retire'){
      try{await target.retire();console.log('retired');}catch{console.log('retire-denied');}
    }});
    const verified = await verifyRegisteredStop(directory);
    console.log(JSON.stringify({ready:true,pid:process.pid,exclusiveDenied,verified}));
    setInterval(()=>{},1000);if(process.argv[3]==='blocked')setImmediate(()=>{for(;;){}});
  `, { mode: 0o600 });
  const child = spawn(process.execPath, [entry, '--run', mode], { env: {}, cwd: directory, stdio: ['pipe', 'pipe', 'pipe'] });
  let output = '', errors = ''; child.stdout.on('data', bytes => { output += bytes; }); child.stderr.on('data', bytes => { errors += bytes; });
  const exited = new Promise<void>(resolve => child.once('close', () => resolve()));
  const deadline = performance.now() + 3000;
  while (!output.includes('\n') && performance.now() < deadline && child.exitCode === null) await wait(10);
  assert.ok(output.includes('\n'), `generated child did not register: ${errors}`);
  const ready = JSON.parse(output.split('\n')[0]); assert.equal(ready.exclusiveDenied, true); assert.equal(ready.verified, true);
  const path = join(privateDirectory, 'qualification-stop.json');
  return { child, exited, root, cli, privateDirectory, entry, path, get output() { return output; },
    async close() { if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL'); await exited; await rm(directory, { recursive: true, force: true }); } };
}

test('exact target comparison rejects recycled PID, changed uid, boot, binary, entry and mode', () => {
  const current = { pid: 12345, uid: process.getuid!(), startTime: '123456', bootId: 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
    executable: process.execPath, entry: '/tmp/generated-qualification.ts', runMode: true };
  const record: QualificationStopRecord = { ...current, version: 1, runId: 'fixture_run_1', nonce: 'a'.repeat(32) };
  assert.equal(verifiedTarget(record, current, current.entry), true);
  for (const change of [{ pid: 12346 }, { uid: current.uid + 1 }, { startTime: '123457' }, { bootId: 'b'.repeat(36) },
    { executable: '/unrelated/node' }, { entry: '/unrelated/entry.ts' }, { runMode: false }])
    assert.equal(verifiedTarget(record, { ...current, ...change }, current.entry), false);
  assert.equal(verifiedTarget(record, undefined, current.entry), false);
  assert.equal(verifiedTarget(record, current), false, 'default production entry cannot be replaced by a fixture entry');
});

test('missing target idles without creating a directory or deleting a stale marker', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-empty-stop-'));
  try {
    assert.equal((await stopQualification(join(directory, 'absent'))).status, 'not-registered');
    await assert.rejects(lstat(join(directory, 'absent')), { code: 'ENOENT' });
    assert.equal((await stopQualification(directory)).status, 'not-registered');
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('pidfd preflight performs no signals and standalone CLI rejects another private directory before reading it', { timeout: 10000 }, async () => {
  assert.equal(await verifyEmergencyStopSupport(), true);
  const f = await fixture();
  try {
    const before = await readFile(f.path);
    await assert.rejects(exec(process.execPath, [helper, '--stop', f.privateDirectory], { env: {}, timeout: 3000 }), error => {
      const failed = error as Error & { code: number; stdout: string; stderr: string };
      assert.equal(failed.code, 1); assert.equal(failed.stderr, '');
      const result = JSON.parse(failed.stdout); assert.equal(result.status, 'invalid-stop-command'); assert.equal(result.termSent, false); return true;
    });
    assert.deepEqual(await readFile(f.path), before); assert.equal(f.child.exitCode, null);
  } finally { await f.close(); }
});

test('private exclusive durable target TERM-stops its exact launcher and leaves run claims untouched', { timeout: 10000 }, async () => {
  const f = await fixture();
  try {
    assert.equal((await lstat(f.path)).mode & 0o777, 0o600);
    const saved = JSON.parse(await readFile(f.path, 'utf8')); assert.equal(saved.pid, f.child.pid); assert.equal(saved.entry, f.entry);
    assert.doesNotMatch(JSON.stringify(saved), /refreshToken|password|pincode|cmdline|environment/);
    const claim = join(f.privateDirectory, 'physical-run-claims'); await mkdir(claim, { mode: 0o700 });
    await writeFile(join(claim, 'active.json'), 'unproved closure\n', { mode: 0o600 });
    const result = await stopQualification(f.privateDirectory, { expectedEntry: f.entry });
    assert.equal(result.status, 'exited-after-term'); assert.equal(result.termSent, true); assert.equal(result.killSent, false); assert.equal(result.launcherExitObserved, true);
    await f.exited; await assert.rejects(lstat(f.path), { code: 'ENOENT' });
    assert.equal(await readFile(join(claim, 'active.json'), 'utf8'), 'unproved closure\n');
  } finally { await f.close(); }
});

test('independent pidfd stopper kills a blocked launcher after bounded TERM wait without clearing its marker', { timeout: 10000 }, async () => {
  const f = await fixture('blocked');
  try {
    await wait(30); const before = await readFile(f.path), began = performance.now();
    const result = await stopQualification(f.privateDirectory, { expectedEntry: f.entry });
    assert.equal(result.status, 'killed-launcher'); assert.equal(result.termSent, true); assert.equal(result.killSent, true); assert.equal(result.launcherExitObserved, true);
    assert.ok(performance.now() - began >= 950 && performance.now() - began < 3500);
    await f.exited; assert.equal(f.child.signalCode, 'SIGKILL'); assert.deepEqual(await readFile(f.path), before);
    const again = await stopQualification(f.privateDirectory, { expectedEntry: f.entry });
    assert.equal(again.termSent, false); assert.equal(again.killSent, false); assert.deepEqual(await readFile(f.path), before);
  } finally { await f.close(); }
});

test('identity mismatch and helper revalidation never signal an unrelated or recycled target', { timeout: 10000 }, async () => {
  const f = await fixture();
  try {
    const original = JSON.parse(await readFile(f.path, 'utf8')) as QualificationStopRecord;
    assert.equal((await stopQualification(f.privateDirectory, { expectedEntry: '/tmp/unrelated-entry.ts' })).termSent, false);
    const changed = { ...original, startTime: String(BigInt(original.startTime) + 1n) };
    await writeFile(f.path, JSON.stringify(changed), { mode: 0o600 });
    const mismatch = await stopQualification(f.privateDirectory, { expectedEntry: f.entry });
    assert.equal(mismatch.status, 'identity-mismatch'); assert.equal(mismatch.termSent, false);
    // Even if the parent-side reader is stale, the pidfd helper independently
    // rereads the real pinned target before either signal.
    const staleReader = await stopQualification(f.privateDirectory, { expectedEntry: f.entry, readProcess: async () => changed });
    assert.equal(staleReader.status, 'identity-mismatch'); assert.equal(staleReader.termSent, false); assert.equal(staleReader.killSent, false);
    assert.equal(f.child.exitCode, null); assert.equal(f.child.signalCode, null);
    await writeFile(f.path, JSON.stringify(original), { mode: 0o600 });
  } finally { await f.close(); }
});

test('retirement rejects nonce tampering and unsafe records remain blocked without signals', { timeout: 10000 }, async () => {
  const f = await fixture();
  try {
    const value = JSON.parse(await readFile(f.path, 'utf8')); value.nonce = 'f'.repeat(32);
    await writeFile(f.path, JSON.stringify(value), { mode: 0o600 }); f.child.stdin.write('retire\n');
    const deadline = performance.now() + 2000;
    while (!f.output.includes('retire-denied') && performance.now() < deadline) await wait(10);
    assert.ok(f.output.includes('retire-denied')); assert.equal(JSON.parse(await readFile(f.path, 'utf8')).nonce, value.nonce);
    await chmod(f.path, 0o644); assert.equal((await stopQualification(f.privateDirectory, { expectedEntry: f.entry })).termSent, false);
    await chmod(f.path, 0o600); await rm(f.path); const target = join(f.privateDirectory, 'sentinel');
    await writeFile(target, 'unchanged', { mode: 0o600 }); await symlink(target, f.path);
    assert.equal((await stopQualification(f.privateDirectory, { expectedEntry: f.entry })).termSent, false);
    assert.equal(await readFile(target, 'utf8'), 'unchanged'); assert.equal(f.child.exitCode, null);
  } finally { await f.close(); }
});

test('operator CLI pins the same launcher in the shared lab without mounts and checks before signalling', {timeout: 12000}, async () => {
  const f = await fixture();
  const command = (flag: string, directory = f.privateDirectory) =>
    exec(process.execPath, [f.cli, flag, directory], {cwd: f.root, env: {}, timeout: 5000});
  try {
    const before = await readFile(f.path);
    const result = JSON.parse((await command('--probe')).stdout);
    assert.deepEqual(result, {status: 'verified', termSent: false, killSent: false, launcherExitObserved: false});
    await assert.rejects(command('--probe-parent'), /Command failed/);
    await assert.rejects(command('--stop', join(f.root, 'private')), /Command failed/);
    assert.deepEqual(await readFile(f.path), before);
    assert.equal(f.child.exitCode, null);
    const stopped = JSON.parse((await command('--stop')).stdout);
    assert.deepEqual(stopped, {status: 'exited-after-term', termSent: true, killSent: false, launcherExitObserved: true});
    await f.exited;
    await assert.rejects(command('--probe'), /Command failed/);
    assert.equal(JSON.parse((await command('--stop')).stdout).status, 'not-registered');
  } finally { await f.close(); }
});

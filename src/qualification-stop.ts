import { constants } from 'node:fs';
import { lstat, open, readFile, readlink, realpath, unlink } from 'node:fs/promises';
import { randomBytes } from 'node:crypto';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { join, resolve } from 'node:path';
import { qualificationDirectory as defaultPrivateDirectory } from './qualification-state.ts';
import { fileURLToPath } from 'node:url';

const exec = promisify(execFile);
const defaultEntry = fileURLToPath(new URL('./run-one-camera.ts', import.meta.url));
const recordName = 'qualification-stop.json';
export interface QualificationProcessIdentity {
  pid: number; uid: number; startTime: string; bootId: string; executable: string; entry: string; runMode: boolean;
}
export interface QualificationStopRecord extends QualificationProcessIdentity {
  version: 1; runId: string; nonce: string;
}
export interface QualificationStopOptions {
  /** Dependency injection for generated entry-point tests; the public CLI uses the fixed prototype entry. */
  expectedEntry?: string;
  readProcess?: (pid: number) => Promise<QualificationProcessIdentity | undefined>;
}
export interface QualificationStopResult {
  status: 'verified' | 'not-registered' | 'identity-mismatch' | 'target-exited' | 'exited-after-term' | 'killed-launcher' | 'pidfd-unavailable' | 'stop-failed';
  termSent: boolean; killSent: boolean; launcherExitObserved: boolean;
}
const idle = (status: QualificationStopResult['status']): QualificationStopResult =>
  ({ status, termSent: false, killSent: false, launcherExitObserved: false });
function denied(): never { throw new Error('qualification-stop-target-unverified'); }
async function privateDirectory(path: string): Promise<string> {
  const base = resolve(path), stat = await lstat(base);
  if (!stat.isDirectory() || stat.isSymbolicLink() || stat.uid !== process.getuid?.() || stat.mode & 0o077 || await realpath(base) !== base) denied();
  return base;
}
async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { await directory.sync(); } finally { await directory.close(); }
}
function record(value: unknown): QualificationStopRecord {
  if (!value || typeof value !== 'object' || Array.isArray(value)) denied();
  const v = value as QualificationStopRecord;
  const keys = ['version', 'runId', 'nonce', 'pid', 'uid', 'startTime', 'bootId', 'executable', 'entry', 'runMode'];
  if (Object.keys(v).length !== keys.length || Object.keys(v).some(key => !keys.includes(key)) || v.version !== 1 ||
      !Number.isSafeInteger(v.pid) || v.pid <= 1 || !Number.isSafeInteger(v.uid) || v.uid < 0 ||
      typeof v.startTime !== 'string' || !/^[1-9]\d{0,29}$/.test(v.startTime) ||
      typeof v.bootId !== 'string' || !/^[a-f0-9-]{36}$/.test(v.bootId) ||
      typeof v.runId !== 'string' || !/^[a-zA-Z0-9_-]{8,80}$/.test(v.runId) ||
      typeof v.nonce !== 'string' || !/^[a-f0-9]{32}$/.test(v.nonce) || v.runMode !== true ||
      typeof v.executable !== 'string' || resolve(v.executable) !== v.executable ||
      typeof v.entry !== 'string' || resolve(v.entry) !== v.entry) denied();
  return v;
}
/** Reads identity only. Arguments and environment are never returned, saved, or logged. */
export async function readQualificationProcess(pid: number): Promise<QualificationProcessIdentity | undefined> {
  if (!Number.isSafeInteger(pid) || pid <= 1) return;
  try {
    const path = `/proc/${pid}`;
    const [stat, status, command, cwd, executable, bootId] = await Promise.all([
      readFile(`${path}/stat`, 'utf8'), readFile(`${path}/status`, 'utf8'), readFile(`${path}/cmdline`),
      readlink(`${path}/cwd`), readlink(`${path}/exe`), readFile('/proc/sys/kernel/random/boot_id', 'utf8'),
    ]);
    const fields = stat.slice(stat.lastIndexOf(')') + 2).trim().split(/\s+/);
    const uids = /^Uid:\s+(\d+)\s+(\d+)\s+(\d+)\s+(\d+)$/m.exec(status)?.slice(1).map(Number);
    const argv = command.toString('utf8').split('\0'); if (argv.at(-1) === '') argv.pop();
    if (!uids || !uids.every(uid => uid === uids[0]) || !/^[1-9]\d*$/.test(fields[19]) || ['Z', 'X'].includes(fields[0]) ||
        Number(stat.slice(0, stat.indexOf(' '))) !== pid || argv.length !== 4) return;
    return { pid, uid: uids[0], startTime: fields[19], bootId: bootId.trim(), executable,
      entry: resolve(cwd, argv[1]), runMode: argv[2] === '--run' };
  } catch { return; }
}
/** Exact process identity, not a process-name or PID-only match. */
export function verifiedTarget(value: unknown, current: QualificationProcessIdentity | undefined,
  expectedEntry = defaultEntry, uid = process.getuid?.()): boolean {
  try {
    const target = record(value);
    return !!current && target.uid === uid && target.entry === resolve(expectedEntry) && current.runMode === true &&
      ['pid', 'uid', 'startTime', 'bootId', 'executable', 'entry'].every(key =>
        target[key as keyof QualificationProcessIdentity] === current[key as keyof QualificationProcessIdentity]);
  } catch { return false; }
}
async function readRecord(base: string) {
  const file = await open(join(base, recordName), constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.uid !== process.getuid?.() || stat.mode & 0o077 || stat.size < 1 || stat.size > 8192) denied();
    return { value: record(JSON.parse(await file.readFile('utf8'))), stat };
  } finally { await file.close(); }
}

export async function registerStopTarget(privatePath: string, runId: string, options: QualificationStopOptions = {}): Promise<{ retire(): Promise<void> }> {
  const base = await privateDirectory(privatePath), expectedEntry = resolve(options.expectedEntry ?? defaultEntry);
  const current = await (options.readProcess ?? readQualificationProcess)(process.pid);
  if (current?.pid !== process.pid) denied();
  const value = record({ ...current, version: 1, runId, nonce: randomBytes(16).toString('hex') });
  if (!verifiedTarget(value, current, expectedEntry)) denied();
  const file = await open(join(base, recordName), constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW, 0o600);
  let owned: Awaited<ReturnType<typeof file.stat>>;
  try { await file.chmod(0o600); await file.writeFile(JSON.stringify(value) + '\n'); await file.sync(); owned = await file.stat(); }
  finally { await file.close(); }
  await syncDirectory(base);
  let retirement: Promise<void> | undefined;
  return { retire: () => retirement ??= (async () => {
    await privateDirectory(base);
    const saved = await readRecord(base);
    if (saved.stat.dev !== owned.dev || saved.stat.ino !== owned.ino || saved.value.nonce !== value.nonce ||
        saved.value.runId !== value.runId || JSON.stringify(saved.value) !== JSON.stringify(value)) denied();
    const last = await lstat(join(base, recordName));
    if (last.dev !== owned.dev || last.ino !== owned.ino || last.isSymbolicLink()) denied();
    await unlink(join(base, recordName)); await syncDirectory(base);
  })() };
}

// A pidfd pins the kernel process BEFORE /proc verification. A recycled numeric
// PID can never receive either signal. This helper has no credentials or network.
const pidfdStop = String.raw`
import json, os, pathlib, select, signal, sys
r=json.loads(sys.argv[1]); out={'status':'stop-failed','termSent':False,'killSent':False,'launcherExitObserved':False}
def identity():
    try:
        p=pathlib.Path('/proc')/str(r['pid']); stat=(p/'stat').read_text(); fields=stat[stat.rfind(')')+2:].split()
        uids=next(x.split()[1:] for x in (p/'status').read_text().splitlines() if x.startswith('Uid:'))
        args=(p/'cmdline').read_bytes().split(b'\0'); args=args[:-1] if args[-1]==b'' else args
        return fields[0] not in ['Z','X'] and fields[19]==r['startTime'] and all(int(x)==r['uid']==os.getuid() for x in uids) and \
            pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip()==r['bootId'] and \
            os.readlink(p/'exe')==r['executable'] and len(args)==4 and args[2]==b'--run' and \
            os.path.abspath(os.path.join(os.readlink(p/'cwd'),os.fsdecode(args[1])))==r['entry']
    except (OSError,ValueError,IndexError,StopIteration): return False
try:
    if not hasattr(os,'pidfd_open') or not hasattr(signal,'pidfd_send_signal'): out['status']='pidfd-unavailable'
    else:
        fd=os.pidfd_open(r['pid'],0)
        try:
            poll=select.poll(); poll.register(fd,select.POLLIN)
            if not identity(): out['status']='target-exited' if poll.poll(0) else 'identity-mismatch'
            elif sys.argv[2]=='probe':
                # Signal zero checks permissions without delivering a signal.
                signal.pidfd_send_signal(fd,0)
                if not poll.poll(0) and identity(): out['status']='verified'
            elif sys.argv[2]=='stop':
                signal.pidfd_send_signal(fd,signal.SIGTERM); out['termSent']=True
                if poll.poll(1000): out.update(status='exited-after-term',launcherExitObserved=True)
                elif not identity(): out['status']='identity-mismatch'
                else:
                    signal.pidfd_send_signal(fd,signal.SIGKILL); out['killSent']=True; out['status']='killed-launcher'
                    out['launcherExitObserved']=bool(poll.poll(1500))
        finally: os.close(fd)
except ProcessLookupError: out['status']='target-exited'
except (OSError,ValueError,KeyError): pass
print(json.dumps(out))
`;

/** Stops only the recorded launcher. It never clears run claims or claims Ring/cloud closure. */
export function stopQualification(privatePath: string, options: QualificationStopOptions = {}): Promise<QualificationStopResult> {
  return inspectOrStop(privatePath, options, 'stop');
}

async function inspectOrStop(privatePath: string, options: QualificationStopOptions, mode: 'stop' | 'probe',
  expectedPid?: number): Promise<QualificationStopResult> {
  let saved: Awaited<ReturnType<typeof readRecord>>;
  try { const base = await privateDirectory(privatePath); saved = await readRecord(base); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return idle('not-registered'); return idle('identity-mismatch'); }
  const target = saved.value, expectedEntry = resolve(options.expectedEntry ?? defaultEntry);
  if (target.pid === process.pid || (expectedPid !== undefined && target.pid !== expectedPid) || !verifiedTarget(target, await (options.readProcess ?? readQualificationProcess)(target.pid), expectedEntry)) return idle('identity-mismatch');
  try {
    // The signaling subprocess needs identity only, not the private run nonce.
    const identity = Object.fromEntries(['pid', 'uid', 'startTime', 'bootId', 'executable', 'entry'].map(key => [key, target[key as keyof QualificationStopRecord]]));
    const result = await exec('/usr/bin/python3', ['-I', '-c', pidfdStop, JSON.stringify(identity), mode], { env: {}, timeout: 4000, maxBuffer: 2048 });
    const value = JSON.parse(result.stdout) as QualificationStopResult;
    if (mode === 'probe' && value.status === 'verified' && !value.termSent && !value.killSent && !value.launcherExitObserved)
      return idle('verified');
    if (!['identity-mismatch', 'target-exited', 'exited-after-term', 'killed-launcher', 'pidfd-unavailable', 'stop-failed'].includes(value.status) ||
        [value.termSent, value.killSent, value.launcherExitObserved].some(v => typeof v !== 'boolean')) return idle('stop-failed');
    return value;
  } catch { return idle('stop-failed'); }
}

/** No signals: checks the isolated Python stdlib and kernel pidfd capability. */
export async function verifyEmergencyStopSupport(): Promise<boolean> {
  try {
    const result = await exec('/usr/bin/python3', ['-I', '-c',
      'import os,signal; assert hasattr(os,"pidfd_open") and hasattr(signal,"pidfd_send_signal"); fd=os.pidfd_open(os.getpid(),0); os.close(fd); print("supported")'],
    { env: {}, timeout: 2000, maxBuffer: 1024 });
    return result.stdout.trim() === 'supported';
  } catch { return false; }
}

// Launch the actual operator command as a different process. Require it to
// pin this exact parent, even if a different valid registration is substituted.
export async function verifyRegisteredStop(directory: string): Promise<boolean> {
  try {
    const result = await exec(process.execPath,
      [fileURLToPath(import.meta.url), '--probe-parent', directory], {env: {}, timeout: 3500, maxBuffer: 2048});
    return JSON.parse(result.stdout).status === 'verified';
  } catch { return false; }
}

/** Importing this module does not read a record, open an account, or signal anything. */
async function main(args: string[]): Promise<void> {
  if (args.length !== 2 || !['--stop', '--probe', '--probe-parent'].includes(args[0]) || resolve(args[1]) !== defaultPrivateDirectory) {
    console.log(JSON.stringify({ ...idle('identity-mismatch'), status: 'invalid-stop-command' })); process.exitCode = 1; return;
  }
  if (args[0] !== '--stop') {
    const result = await inspectOrStop(defaultPrivateDirectory, {}, 'probe', args[0] === '--probe-parent' ? process.ppid : undefined);
    console.log(JSON.stringify(result));
    if (result.status !== 'verified') process.exitCode = 1;
    return;
  }
  const result = await stopQualification(defaultPrivateDirectory);
  console.log(JSON.stringify(result));
  if (result.status !== 'not-registered' && !result.launcherExitObserved) process.exitCode = 1;
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) void main(process.argv.slice(2)).catch(() => {
  console.log(JSON.stringify(idle('stop-failed'))); process.exitCode = 1;
});

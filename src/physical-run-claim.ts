import { constants } from 'node:fs';
import { lstat, mkdir, open, realpath, unlink } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { createHash, randomUUID } from 'node:crypto';
import { join, resolve } from 'node:path';
import { validateDeviceAuthorization } from './test-authorization.ts';

export interface PhysicalRunClaim {
  /** Composition may invoke this only after reporting and proving all owned work closed. */
  completeProved(): Promise<void>;
}
function denied(): never { throw new Error('physical-run-claim-denied'); }
async function privateDirectory(path: string): Promise<void> {
  const stat = await lstat(path);
  if (!stat.isDirectory() || stat.isSymbolicLink() || stat.uid !== process.getuid?.() || stat.mode & 0o077
      || await realpath(path) !== resolve(path)) denied();
}
async function directorySync(path: string): Promise<void> {
  const directory = await open(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { await directory.sync(); } finally { await directory.close(); }
}
async function writeMarker(file: FileHandle, value: object): Promise<void> {
  const data = Buffer.from(JSON.stringify(value) + '\n');
  await file.truncate(0);
  let written = 0;
  while (written < data.length) {
    const result = await file.write(data, written, data.length - written, written);
    if (!result.bytesWritten) denied();
    written += result.bytesWritten;
  }
  await file.sync();
}

export async function prepareClaimDirectory(privatePath: string): Promise<string> {
  const base = resolve(privatePath); await privateDirectory(base);
  const directory = join(base, 'physical-run-claims');
  try { await mkdir(directory, {mode: 0o700}); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error; }
  await privateDirectory(directory);
  // Persist the child directory's name too, before any claim can admit work.
  await directorySync(base);
  return directory;
}

/**
 * A grant is consumed permanently, independently of whether the process exits.
 * The active marker blocks every later grant until this exact owner proves and
 * records closure. Existing markers are never recovered, cleared or trusted as
 * an instruction to resume. No account, network, token or PIN access occurs.
 */
export async function claimPhysicalRun(privatePath: string, authorization: unknown): Promise<PhysicalRunClaim> {
  const grant = validateDeviceAuthorization(authorization);
  const base = resolve(privatePath), directory = await prepareClaimDirectory(base);
  const exactGrant = Object.fromEntries(Object.entries(grant).sort(([a], [b]) => a.localeCompare(b)));
  const grantDigest = createHash('sha256').update(JSON.stringify(exactGrant)).digest('hex');
  const marker = {format: 'halo-physical-run-claim-v1', grant: exactGrant, grantDigest, claimNonce: randomUUID(), createdAt: new Date().toISOString()};
  const consumedPath = join(directory, `run-${grant.runId}.json`), activePath = join(directory, 'active.json');
  const flags = constants.O_CREAT | constants.O_EXCL | constants.O_RDWR | constants.O_NOFOLLOW;
  let consumed: FileHandle | undefined, active: FileHandle | undefined;
  try {
    // Consume first. Losing a concurrent claim cannot reset the winning run's
    // active marker; a rejected/partially written claim remains nonrenewing.
    consumed = await open(consumedPath, flags, 0o600); await consumed.chmod(0o600);
    await writeMarker(consumed, {...marker, state: 'consumed'}); await directorySync(directory);
    active = await open(activePath, flags, 0o600); await active.chmod(0o600);
    await writeMarker(active, {...marker, state: 'active'}); await directorySync(directory);
  } catch {
    await Promise.allSettled([consumed?.close(), active?.close()]);
    denied();
  }
  const consumedFile = consumed!, activeFile = active!;
  const ownedActive = await activeFile.stat(), ownedConsumed = await consumedFile.stat();
  const verifyMarker = async (file: FileHandle, state: 'active' | 'consumed') => {
    const stat = await file.stat();
    if (stat.size < 1 || stat.size > 64_000) denied();
    const data = Buffer.alloc(stat.size); let offset = 0;
    while (offset < data.length) {
      const result = await file.read(data, offset, data.length - offset, offset);
      if (!result.bytesRead) denied();
      offset += result.bytesRead;
    }
    let current: typeof marker & {state: string};
    try { current = JSON.parse(data.toString()); } catch { denied(); }
    if (!current || current.format !== marker.format || current.state !== state || current.claimNonce !== marker.claimNonce
        || current.grantDigest !== marker.grantDigest || JSON.stringify(current.grant) !== JSON.stringify(marker.grant)) denied();
  };
  let completion: Promise<void> | undefined;
  return {
    completeProved: () => completion ??= (async () => {
      try {
        await privateDirectory(base); await privateDirectory(directory);
        const activeStat = await lstat(activePath), consumedStat = await lstat(consumedPath);
        for (const [current, owned] of [[activeStat, ownedActive], [consumedStat, ownedConsumed]]) {
          if (!current.isFile() || current.isSymbolicLink() || current.uid !== process.getuid?.() || current.mode & 0o077
              || current.dev !== owned.dev || current.ino !== owned.ino) denied();
        }
        await verifyMarker(consumedFile, 'consumed'); await verifyMarker(activeFile, 'active');
        const closed = {...marker, state: 'closure-proved', completedAt: new Date().toISOString()};
        // Persist the proof before removing this owner's active block. Failure
        // or crash before unlink leaves subsequent runs blocked conservatively.
        await writeMarker(consumedFile, closed); await writeMarker(activeFile, closed);
        await directorySync(directory);
        // Recheck ownership after filesystem awaits. Never clear another run's marker.
        const current = await lstat(activePath);
        if (current.dev !== ownedActive.dev || current.ino !== ownedActive.ino || current.isSymbolicLink()) denied();
        await unlink(activePath); await directorySync(directory);
      } finally { await Promise.allSettled([consumedFile.close(), activeFile.close()]); }
    })(),
  };
}

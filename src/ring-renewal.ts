import {randomUUID} from 'node:crypto';
import {closeSync, constants, fsyncSync, lstatSync, openSync, readFileSync, renameSync, unlinkSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {prepareClaimDirectory} from './physical-run-claim.ts';
import {privateFile} from './test-authorization.ts';
import {SETUP_CAMERA_ID, SETUP_CAMERA_NAME} from './private-setup-worker.ts';
import type {SetupMetadata} from './private-setup-worker.ts';

function denied(): never { throw new Error('private-renewal-unavailable'); }

function snapshot(path: string, parent: string): string {
  const stat = lstatSync(privateFile(path, parent), {bigint: true});
  if (stat.nlink !== 1n) denied();
  return [stat.dev, stat.ino, stat.ctimeNs, stat.size].join('/');
}

function syncDirectory(path: string): void {
  const fd = openSync(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

/** Own the physical launcher's exclusion marker without minting or spending a
 * camera grant. Only the owner can retire it, after the auth worker is gone.
 * No pairing store, push registration or prior token contents are read. */
export async function beginRingRenewal(directory: string) {
  const tokenPath = join(directory, 'ring-refresh-token.txt'), setupPath = join(directory, 'ring-setup.json');
  const token = snapshot(tokenPath, directory), setup = snapshot(setupPath, directory);
  const saved = JSON.parse(readFileSync(setupPath, 'utf8'));
  if (saved?.version !== 1 || saved.cameraId !== SETUP_CAMERA_ID || saved.name !== SETUP_CAMERA_NAME ||
      saved.kind !== 'stickup_cam_mini_v3' || typeof saved.systemId !== 'string' ||
      !/^[a-f\d]{8}(-[a-f\d]{4}){3}-[a-f\d]{12}$/i.test(saved.systemId)) denied();
  const systemId: string = saved.systemId;
  const claims = await prepareClaimDirectory(directory);
  const active = join(claims, 'active.json');
  const marker = JSON.stringify({format: 'halo-ring-renewal-v1', nonce: randomUUID()}) + '\n';
  const unchanged = () => {
    if (lstatSync(join(directory, 'qualification-stop.json'), {throwIfNoEntry: false}) ||
        snapshot(tokenPath, directory) !== token || snapshot(setupPath, directory) !== setup) denied();
  };
  unchanged();
  writeFileSync(active, marker, {mode: 0o600, flag: 'wx', flush: true});
  syncDirectory(claims);
  const owner = snapshot(active, claims);
  const checkOwner = () => {
    if (snapshot(active, claims) !== owner || readFileSync(active, 'utf8') !== marker) denied();
  };
  return {
    systemId,
    commit(metadata: SetupMetadata, value: string, stillAllowed: () => boolean) {
      if (metadata.systemId !== systemId || metadata.cameraId !== saved.cameraId ||
          metadata.kind !== saved.kind || metadata.name !== saved.name ||
          !value || /\s/.test(value) || Buffer.byteLength(value) > 32768) denied();
      // The worker has stopped. Keep this small transaction synchronous so
      // cancellation cannot interleave between the final checks and rename.
      const temporary = join(directory, '.renew-' + randomUUID() + '.tmp');
      const fd = openSync(temporary, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
      let replaced = false;
      try {
        try { writeFileSync(fd, value + '\n'); fsyncSync(fd); } finally { closeSync(fd); }
        checkOwner();
        unchanged();
        if (!stillAllowed()) denied();
        renameSync(temporary, tokenPath);
        replaced = true;
        syncDirectory(directory);
      } finally { if (!replaced) unlinkSync(temporary); }
    },
    release() {
      checkOwner();
      unlinkSync(active);
      syncDirectory(claims);
    },
  };
}

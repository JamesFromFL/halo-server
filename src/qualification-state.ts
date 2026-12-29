import {basename, dirname, join, resolve} from 'node:path';
import {fileURLToPath} from 'node:url';

// The Phase 2 workspace shares one claim ledger and pairing store with the
// original lab. Resolve it once from the code location, never the grant, CWD,
// environment, or existence of a file. No fallback to an empty second ledger.
const root = resolve(fileURLToPath(new URL('../', import.meta.url)));
export const qualificationDirectory = basename(root) === 'halo-one-camera-phase2'
  ? join(dirname(root), 'halo-one-camera-prototype-2026-11-17', 'private')
  : join(root, 'private');

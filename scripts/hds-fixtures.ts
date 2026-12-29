import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { resolve } from 'node:path';
import type { RecordingChunk, RecordingSourceFactory } from '../src/homekit.ts';

const root = fileURLToPath(new URL('../', import.meta.url));

export function fixtureChunks(audioActive: boolean): RecordingChunk[] {
  const manifests = JSON.parse(readFileSync(resolve(root, 'fixtures/media/fragments.json'), 'utf8'));
  const manifest = manifests.find((item: any) => item.path ===
    (audioActive ? 'fixtures/media/fragmented.mp4' : 'fixtures/media/fragmented-video-only.mp4'));
  if (!manifest) throw new Error('Synthetic fixture manifest missing');
  return [manifest.init, ...manifest.fragments].map((item: any, index: number) => {
    const data = readFileSync(resolve(root, item.path));
    if (createHash('sha256').update(data).digest('hex') !== item.sha256 || data.length !== item.bytes) {
      throw new Error('Synthetic fixture integrity mismatch');
    }
    return { kind: index === 0 ? 'init' : 'fragment', data, isLast: item.isLast === true };
  });
}

export const fixtureRecordingSource: RecordingSourceFactory = async function* ({ audioActive, signal }) {
  for (const chunk of fixtureChunks(audioActive)) {
    if (signal.aborted) return;
    yield chunk;
  }
};

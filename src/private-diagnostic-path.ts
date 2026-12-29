import {lstatSync, mkdirSync, realpathSync} from 'node:fs';
import {join, parse, resolve, sep} from 'node:path';

/** Refuse linked ancestors before creating any directory or private media file. */
export function preparePrivateDiagnosticDirectory(directory: string): string {
  const absolute = resolve(directory), root = parse(absolute).root;
  const parts = absolute.slice(root.length).split(sep).filter(Boolean);
  const chain: string[] = []; let current = root;
  for (const part of parts) {current = join(current, part); chain.push(current);}
  const inspect = (path: string) => {
    const stat = lstatSync(path);
    if (stat.isSymbolicLink() || !stat.isDirectory() || realpathSync(path) !== path) throw new Error('private-diagnostic-directory-required');
    return stat;
  };
  // Check the full existing prefix first. A recursive mkdir must never follow
  // an existing link and create private-looking directories outside this path.
  for (const path of chain) {
    try {inspect(path);} catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') break;
      throw error;
    }
  }
  for (const path of chain) {
    try {inspect(path);} catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      mkdirSync(path, {mode: 0o700}); inspect(path);
    }
  }
  const stat = inspect(absolute);
  if (stat.uid !== process.getuid?.() || stat.mode & 0o077) throw new Error('private-diagnostic-directory-required');
  return absolute;
}

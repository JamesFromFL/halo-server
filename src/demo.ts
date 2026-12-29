import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

// The demonstration is the assertion-bearing synthetic lifecycle run. It has
// no account bootstrap, installation, publication, or physical-camera option.
const root = fileURLToPath(new URL('../', import.meta.url));
const child = spawn('bash', ['scripts/offline.sh', 'node', '--test', '--test-isolation=none', 'test/pipeline.test.ts'], {
  cwd: root, stdio: 'inherit', shell: false,
});
child.on('error', () => { process.exitCode = 1; });
child.on('exit', code => { process.exitCode = code ?? 1; });

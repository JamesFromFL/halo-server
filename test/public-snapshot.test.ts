import assert from 'node:assert/strict';
import {test} from 'node:test';
import {requirePhysicalCamera} from '../src/private-setup-worker.ts';
import {runOneCamera} from '../src/run-one-camera.ts';

test('public fixture cannot authorize a physical session or reach a grant file', async () => {
  assert.throws(requirePhysicalCamera, /physical-camera-not-configured/);
  await assert.rejects(runOneCamera('no-grant'), /physical-camera-not-configured/);
});

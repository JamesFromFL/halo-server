import test from 'node:test';
import assert from 'node:assert/strict';
import {encoderTimeLeft, recordingDeadline} from '../src/recording-deadline.ts';

test('acquisition, IPC and setup consume the same monotonic recording budget before drain and ACK', () => {
  const deadline = String(30_000_000_000n);
  assert.equal(encoderTimeLeft(deadline, 7_279_000_000n), 18_721);
  assert.equal(encoderTimeLeft(deadline, 7_479_000_001n), 18_520);
  assert.throws(() => encoderTimeLeft(deadline, 26_000_000_000n), /budget-exhausted/);
  assert.throws(() => encoderTimeLeft(''), /invalid-recording-deadline/);
  assert.throws(() => encoderTimeLeft('99999999999999999999999999'), /budget-exhausted/);
  assert.throws(() => recordingDeadline(performance.now() + 4000), /budget-exhausted/);
  assert.throws(() => recordingDeadline(NaN), /budget-exhausted/);
  const cutoff = encoderTimeLeft(recordingDeadline(performance.now() + 5000));
  assert.ok(cutoff > 0 && cutoff <= 1000);
});

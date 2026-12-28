import assert from 'node:assert/strict';
import test from 'node:test';
import { recordingEligibility, recordingReadiness } from '../src/lib/recording.ts';

test('recording eligibility depends on video support, not power, model, or source count', () => {
  for (const mains_confirmed of [true, false, undefined]) {
    assert.equal(
      recordingEligibility(true, true, true, {
        recording_supported: true,
        mains_confirmed,
        model: 'Unknown',
      }).eligible,
      true,
    );
  }
  for (const recording_supported of [false, undefined, 'true']) {
    assert.equal(recordingEligibility(true, true, true, { recording_supported }).eligible, false);
  }
  assert.equal(
    recordingEligibility(false, true, true, { recording_supported: true }).eligible,
    false,
  );
  assert.equal(
    recordingEligibility(true, false, true, { recording_supported: true }).eligible,
    false,
  );
  assert.equal(
    recordingEligibility(true, true, false, { recording_supported: true }).eligible,
    false,
  );
  assert.equal(recordingEligibility(true, true, true, undefined).eligible, false);
});

test('event recording status shows only current, recognized states', () => {
  assert.equal(recordingReadiness(true, 'disabled'), 'Disabled');
  assert.equal(recordingReadiness(true, 'unavailable'), 'Unavailable');
  assert.equal(recordingReadiness(true, 'waiting_for_format'), 'Waiting for Apple Home format');
  assert.equal(recordingReadiness(true, 'waiting_for_event'), 'Waiting for event');
  assert.equal(recordingReadiness(false, 'waiting_for_event'), 'Unknown');
  for (const value of ['ready', 'warming', undefined, '<untrusted status>']) {
    assert.equal(recordingReadiness(true, value), 'Unknown');
  }
});

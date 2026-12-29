import assert from 'node:assert/strict';
import test from 'node:test';
import {
  recordingActivity,
  recordingCamera,
  recordingEligibility,
  recordingReadiness,
} from '../src/lib/recording.ts';
import type { CameraPage, Device } from '../src/lib/types.ts';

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

test('recording details are scoped to the current camera and account', () => {
  const scope = { profile_id: 'fixture', account_generation: 5 };
  const device = { scope, camera_id: 'camera' } as Device;
  const page: CameraPage = {
    ...scope,
    boot_id: null,
    revision: 1,
    registry_revision: 1,
    total: 1,
    cameras: [{ camera_id: 'camera', trace: { active: false } }],
  };
  assert.deepEqual(recordingCamera(page, device), page.cameras[0]);
  assert.equal(recordingCamera({ ...page, profile_id: 'other' }, device), undefined);
  assert.equal(recordingCamera({ ...page, account_generation: 2 }, device), undefined);
  assert.equal(recordingCamera(page, { ...device, camera_id: 'other' }), undefined);
  assert.equal(recordingCamera(null, device), undefined);
});

test('active and failed cleanup states override waiting without treating queued media as sent', () => {
  for (const outcome of ['init', 'fragment']) {
    const trace = {
      active: true,
      owner: 'homekit_recording',
      stages: { queued: { at: 42, outcome, count: 1 } },
    };
    const active = recordingActivity(true, trace);
    assert.equal(active?.latest.title, 'Queued for transfer');
    assert.equal(active?.latest.result, outcome === 'init' ? 'Initial data' : 'Media fragment');
    assert.equal(recordingReadiness(true, 'waiting_for_event', active), 'Recording session active');
    const failed = recordingActivity(true, { ...trace, end_reason: 'cleanup_failed' });
    assert.equal(recordingReadiness(true, 'waiting_for_event', failed), 'Release unconfirmed');
    assert.equal(recordingReadiness(false, 'waiting_for_event', failed), 'Unknown');
  }
});

test('recording activity shows only observed stages in time order and never infers playback', () => {
  const trace = {
    active: false,
    owner: null,
    elapsed_ms: 17500,
    deadline_ms: 999,
    video_delay_ms: 1130,
    audio_delay_ms: 0,
    end_reason: 'quiet',
    stages: {
      hds: { at: 15, outcome: 'acknowledged', count: 1 },
      fragment: { at: 14, outcome: 'sent', count: 3 },
      trigger: { at: 12, outcome: 'offered', count: 1 },
    },
  };
  const activity = recordingActivity(true, trace);
  assert.ok(activity);
  assert.deepEqual(
    activity.entries.map((row) => row.title),
    ['Ring event', 'Media fragments', 'Home hub transfer'],
  );
  assert.equal(activity.latest.result, 'Acknowledged');
  assert.equal(activity.entries[1].count, 3);
  assert.equal(activity.video, '1.13 s');
  assert.equal(activity.audio, '0 ms');
  assert.equal(activity.elapsed, '17.5 s');
  assert.equal(activity.remaining, null);
  assert.equal(activity.ending, 'Activity stopped');
  assert.doesNotMatch(JSON.stringify(activity), /saved|playable/i);
  assert.equal(recordingActivity(false, trace), null);
  const active = recordingActivity(true, { ...trace, active: true, owner: 'homekit_recording' });
  assert.equal(active?.owner, 'HomeKit recording');
  assert.equal(active?.remaining, '999 ms');
  assert.equal(active?.ending, null);
  const failed = recordingActivity(true, { ...trace, active: true, end_reason: 'cleanup_failed' });
  assert.equal(failed?.cleanupFailed, true);
  assert.equal(failed?.latest.result, 'Acknowledged');
});

test('malformed traces, arbitrary outcomes and impossible measurements cannot claim delivery', () => {
  for (const value of [
    null,
    undefined,
    '',
    { active: false, stages: [] },
    { active: false, stages: {} },
  ])
    assert.equal(recordingActivity(true, value), null);
  const activity = recordingActivity(true, {
    active: false,
    video_delay_ms: -5,
    audio_delay_ms: Infinity,
    elapsed_ms: 'secret',
    end_reason: 'constructor',
    stages: {
      secret: { at: 30, outcome: 'secret', count: 1 },
      format: { at: 1, outcome: 'secret', count: 1 },
      stop: { at: 2, outcome: '__proto__', count: 1 },
      request: { at: 3, outcome: 'acknowledged', count: 1 },
      fragment: { at: 7, outcome: 'sent', count: 0 },
      hds: { at: 4, outcome: 'closed_6', count: 1 },
      final: { at: NaN, outcome: 'sent', count: 1 },
    },
  });
  assert.ok(activity);
  assert.deepEqual(
    activity.entries.map((row) => row.result),
    ['Unknown', 'Unknown', 'Unknown', 'Closed (code 6)'],
  );
  assert.equal(activity.ending, 'Unknown');
  assert.equal(activity.video, null);
  assert.equal(activity.audio, null);
  assert.equal(activity.elapsed, null);
  assert.doesNotMatch(JSON.stringify(activity), /secret|__proto__|constructor/);
});

test('safe timing labels distinguish the failure from release and hub outcomes', () => {
  const trace = {
    active: false,
    trace_id: '123456789abc',
    failure_code: 'audio_alignment',
    stages: { stop: { at: 1, count: 1, outcome: 'released' } },
    prebuffer_ms: 2000,
    timings_ms: { push_received: 1200, first_idr: -2000, first_audio: null, untrusted: 3 },
  };
  const activity = recordingActivity(true, trace);
  assert.equal(activity?.failure, 'Audio timing mismatch');
  assert.equal(activity?.traceId, trace.trace_id);
  assert.deepEqual(
    activity?.timings.map((x) => x.time),
    ['−2 s', '+1.2 s'],
  );
  assert.equal(activity?.prebuffer, '2 s');
  const redacted = recordingActivity(true, {
    ...trace,
    trace_id: 'untrusted',
    failure_code: 'untrusted',
  });
  assert.ok(!JSON.stringify(redacted).includes('untrusted'));
});

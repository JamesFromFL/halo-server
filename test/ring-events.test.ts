import test from 'node:test';
import assert from 'node:assert/strict';
import { attachRingEvents, normalizeRingEvent } from '../src/ring-events.ts';
import { notification, sdkFixture, WALL } from './fixtures.ts';

test('Ring v2 event contract accepts motion and doorbell, rejects other devices/stale/malformed', () => {
  for (const kind of ['motion', 'doorbell'] as const) {
    const result = normalizeRingEvent(notification({ kind }), '101', 0, WALL);
    assert.equal(result.accepted, true);
    if (result.accepted) assert.equal(result.event.kind, kind);
  }
  for (const bad of [null, [], {}, notification({ camera: 102 }), notification({ time: WALL - 30_001 }), notification({ time: WALL + 5_001 })])
    assert.equal(normalizeRingEvent(bad, '101', 0, WALL).accepted, false);
  const alarm = notification(); alarm.android_config.category = 'com.ring.push.HANDLE_NEW_USER_SOUND_SIREN';
  assert.equal(normalizeRingEvent(alarm, '101', 0, WALL).accepted, false);
});

test('stock Ring SDK notification callbacks reach only selected camera adapter without media access', t => {
  t.mock.timers.enable({ apis: ['setTimeout', 'setInterval'] });
  const f = sdkFixture(); const received: string[] = []; const rejected: string[] = [];
  const subscription = attachRingEvents(f.camera, { cameraId: '101', now: () => 0, wallNow: () => WALL,
    accepted: e => received.push(e.kind), rejected: r => rejected.push(r) });
  try {
    f.camera.processPushNotification(notification());
    f.camera.processPushNotification(notification({ id: 'doorbell', kind: 'doorbell' }));
    f.camera.processPushNotification(notification({ id: 'wrong', camera: 102 }));
    assert.deepEqual(received, ['motion', 'doorbell']); assert.deepEqual(rejected, ['wrong-camera']);
    assert.equal(f.mediaCalls, 0); assert.equal(f.calls.length, 2);
    assert.deepEqual(f.calls.map(c => c.method), ['POST', 'POST']);
    assert.throws(() => attachRingEvents(f.camera, { cameraId: '102', now: () => 0, wallNow: () => WALL,
      accepted() {}, rejected() {} }), /camera-not-permitted/);
  } finally {
    subscription.unsubscribe(); f.camera.disconnect(); t.mock.timers.tick(65_001); t.mock.timers.reset();
  }
});

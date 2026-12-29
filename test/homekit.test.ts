import test from 'node:test';
import assert from 'node:assert/strict';
import { Characteristic, Service } from '@homebridge/hap-nodejs';
import { PrototypeHomeKitCamera } from '../src/homekit.ts';

test('configuration and actual motion characteristic notifications never open a source', async () => {
  let requests = 0;
  const camera = new PrototypeHomeKitCamera({ source: async function* () { requests++; } });
  try {
    const notifications: boolean[] = [];
    const motion = camera.controller.motionService!;
    motion.on('characteristic-change', change => {
      if (change.characteristic.UUID === Characteristic.MotionDetected.UUID) notifications.push(change.newValue as boolean);
    });
    assert.equal(camera.recordingEnabled, false);
    await camera.configureRecording({ active: true, audioActive: true });
    assert.equal(camera.recordingEnabled, true);
    camera.setMotion(true, 'synthetic-motion');
    camera.setMotion(false, 'synthetic-motion');
    assert.deepEqual(notifications, [true, false]);
    assert.equal(requests, 0);
    assert.equal(camera.activeSourceCount, 0);
    await camera.configureRecording({ active: false, audioActive: false });
    assert.equal(camera.recordingEnabled, false);
  } finally { await camera.close(); }
});

test('doorbell uses the stock event notification characteristic and has no idle source', async () => {
  let requests = 0;
  const camera = new PrototypeHomeKitCamera({ doorbell: true, source: async function* () { requests++; } });
  try {
    const events: number[] = [];
    camera.accessory.getService(Service.Doorbell)!
      .getCharacteristic(Characteristic.ProgrammableSwitchEvent)
      .on('change', change => events.push(change.newValue as number));
    camera.setDoorbell('synthetic-ding-1');
    camera.setDoorbell('synthetic-ding-2');
    assert.deepEqual(events, [0, 0]);
    assert.equal(requests, 0);
  } finally { await camera.close(); }
});

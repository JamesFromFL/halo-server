import test from 'node:test';
import assert from 'node:assert/strict';
import {Characteristic, Service} from '@homebridge/hap-nodejs';
import {liveAvailability} from '../src/live-availability.ts';

test('availability reveals the independent disabled stream without changing its HomeKit state', () => {
  const service = new Service.CameraRTPStreamManagement();
  service.setCharacteristic(Characteristic.Active, false);
  service.setCharacteristic(Characteristic.StreamingStatus, Buffer.from([1,1,0]).toString('base64'));
  const originalActive = service.getCharacteristic(Characteristic.Active).value;
  let changes = 0; service.on('characteristic-change', () => {changes++;});
  const camera = {streamManagements: [{service}]};
  assert.deepEqual(liveAvailability(camera), [{stream: 0, active: false, status: 'available'}]);
  assert.equal(service.getCharacteristic(Characteristic.Active).value, originalActive);
  assert.equal(changes, 0);
});

test('availability decodes stock statuses and rejects malformed status without acquiring anything', () => {
  const service = new Service.CameraRTPStreamManagement();
  service.setCharacteristic(Characteristic.Active, true);
  for (const [number,status] of [[0,'available'],[1,'in-use'],[2,'unavailable'],[3,'unknown']] as const) {
    service.setCharacteristic(Characteristic.StreamingStatus, Buffer.from([1,1,number]).toString('base64'));
    assert.deepEqual(liveAvailability({streamManagements: [{service}]}), [{stream: 0, active: true, status}]);
  }
  service.setCharacteristic(Characteristic.StreamingStatus, Buffer.from([1,2,0]).toString('base64'));
  assert.equal(liveAvailability({streamManagements: [{service}]})[0].status, 'unknown');
  assert.deepEqual(liveAvailability(), []);
});

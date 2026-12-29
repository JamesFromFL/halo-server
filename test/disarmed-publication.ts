// Separate process because HAP's storage path is a singleton. The offline
// namespace check must run before configuring HAP or opening any socket.
import assert from 'node:assert/strict';
import {mkdtemp, rm} from 'node:fs/promises';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {Characteristic, HAPStorage} from '@homebridge/hap-nodejs';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {HomeKitCamera, prototypeRecordingConfiguration} from '../src/homekit.ts';
import {qualificationRecordingCapabilities} from '../src/recording-capabilities.ts';
import {QualificationEvents} from '../src/qualification-events.ts';
import {EventCoordinator} from '../src/events.ts';
import {SafetyGate, systemClock} from '../src/safety.ts';
import {SessionDirector} from '../src/sessions.ts';
import {RunMetrics} from '../src/metrics.ts';

assertPrivateLoopback();
const dir = await mkdtemp(join(tmpdir(), 'halo-disarmed-publication-'));
HAPStorage.setCustomStoragePath(dir);
const gate = new SafetyGate({permit: {runId: 'synthetic', cameraId: '101', expiresAtMs: performance.now() + 20_000,
  hardMaxSessionMs: 5000, maxOpens: 1, totalCaptureMs: 5000}});
await gate.pause();
let attempts = 0;
const director = new SessionDirector({gate, provider: {kind: 'synthetic', proveIdle: () => true,
  async acquire() { attempts++; throw new Error('unexpected acquisition'); }}});
const camera = new HomeKitCamera({source: async function* () { attempts++; throw new Error('unexpected demand'); },
  capabilities: {streaming: {supportedCryptoSuites: [0], video: {codec: {profiles: [0], levels: [2]}, resolutions: [[1920,1080,30]]}},
    recording: qualificationRecordingCapabilities()}});
const metrics = new RunMetrics();
const events = new EventCoordinator({cameraId: '101', clock: systemClock, director, destination: camera, metrics,
  recordingAllowed: () => !gate.status().paused && camera.recordingEnabled, mediaAllowed: () => !gate.status().paused,
  requireRecentEvent: true});
const intake = new QualificationEvents('101', reason => assert.fail(reason));
try {
  intake.accept({id: 'startup', kind: 'motion', cameraId: '101', receivedAtMs: performance.now(), occurredAtMs: Date.now(), sourceAgeMs: 0});
  assert.equal(camera.trace.length, 0);
  // Stock HAP listener on isolated loopback, with a disposable fixture identity.
  await camera.accessory.publish({bind: '127.0.0.1', category: 17, port: 0, username: '02:00:00:00:00:01', pincode: '324-13-685'});
  await camera.waitForPublication(6500);
  const start = camera.recordingEvidence;
  assert.ok(start.listenerStarted && start.advertisementCompleted);
  assert.equal(start.status.configurationOrigin, 'none');
  assert.equal(start.recordingOptions.prebufferLength, 4000);
  assert.equal(start.continuousPrebuffer, false);
  intake.published(event => events.accept(event));
  assert.equal(metrics.counts.get('event.dispatched'), 1);
  const service = camera.controller.recordingManagement!.recordingManagementService;
  const selected = service.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration);
  await service.getCharacteristic(Characteristic.Active).handleSetRequest(true);
  await service.getCharacteristic(Characteristic.RecordingAudioActive).handleSetRequest(true);
  assert.equal(camera.recordingEvidence.status.configurationWriteAttempts, 0);
  assert.equal(camera.recordingSelection, undefined);
  await assert.rejects(selected.handleSetRequest('invalid'));
  assert.equal(camera.recordingEvidence.status.lastConfigurationError, 'malformed');
  await selected.handleSetRequest(prototypeRecordingConfiguration());
  const end = camera.recordingEvidence;
  assert.equal(end.status.configurationOrigin, 'controller');
  assert.equal(end.status.configurationWriteAttempts, 2);
  assert.equal(end.status.acceptedConfigurationWrites, 1);
  assert.equal(end.status.rejectedConfigurationWrites, 1);
  assert.ok(end.selected);
  intake.accept({id: 'later', kind: 'motion', cameraId: '101', receivedAtMs: performance.now(), occurredAtMs: Date.now(), sourceAgeMs: 0});
  assert.equal(metrics.counts.get('event.dispatched'), 2);
  assert.equal(attempts, 0);
  assert.equal(gate.status().opens, 0);
  assert.equal(director.status().consumers, 0);
} finally {
  await events.close(); await camera.close();
  await rm(dir, {recursive: true, force: true});
}

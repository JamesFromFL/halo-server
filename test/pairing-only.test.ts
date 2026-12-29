import test from 'node:test';
import assert from 'node:assert/strict';
import {Characteristic} from '@homebridge/hap-nodejs';
import {launchAccountProcess} from '../src/capture-process.ts';
import {validateDeviceAuthorization, authorizedPhases} from '../src/test-authorization.ts';
import {startQualificationConsole} from '../src/qualification-console.ts';
import {pairingCamera} from '../src/pairing-only.ts';
import {selection} from './controller-selection.ts';

const setup = () => ({version: 1, approved: true, cameraId: '123', runId: 'setup_only_1',
  expiresAt: new Date(Date.now() + 300_000).toISOString(), runMs: 300_000, localAddress: '192.168.242.5',
  controllerAddresses: ['192.168.242.4'], pairingOnly: true, pairingProfile: 'replacement',
  maximumOpens: 0, maximumSessionMs: 0, totalCaptureMs: 0, allowedPhases: [],
  allowRecording: false, allowSourceDiagnostic: false});

test('pairing only is a zero-budget grant and cannot launch an account worker', () => {
  const grant = validateDeviceAuthorization(setup());
  assert.deepEqual(authorizedPhases(grant), []);
  assert.throws(() => launchAccountProcess(grant, new AbortController().signal), /not-authorized/);
  for (const update of [{runMs: 300001}, {pairingOnly: false}, {pairingOnly: undefined},
      {pairingProfile: undefined}, {pairingProfile: '../'}, {maximumOpens: 1}, {maximumSessionMs: 1000},
      {totalCaptureMs: 1000}, {allowedPhases: ['motion']}, {allowedPhases: undefined}, {allowRecording: true},
      {allowSourceDiagnostic: true}]) {
    assert.throws(() => validateDeviceAuthorization({...setup(), ...update}));
  }
});

test('pairing UI has one stop button and no arm or disarm commands', async () => {
  const actions: string[] = [];
  const ui = await startQualificationConsole({cameraName: 'Fixture', pairingPin: 'TEST',
    allowedPhases: [], status: () => ({}), command: async value => { actions.push(value); }});
  try {
    const page = await (await fetch(ui.url)).text();
    assert.match(page, /Pairing only/);
    assert.equal(page.match(/<button/g)?.length, 1);
    assert.match(page, /STOP ENTIRE TEST/);
    const send = (command: string) => fetch(ui.url, {method: 'POST', redirect: 'manual',
      headers: {Origin: new URL(ui.url).origin, 'Content-Type': 'application/x-www-form-urlencoded'},
      body: 'command=' + command});
    for (const command of ['live', 'motion', 'combined', 'disarm']) assert.equal((await send(command)).status, 403);
    assert.deepEqual(actions, []);
    assert.equal((await send('stop')).status, 303);
    assert.deepEqual(actions, ['stop']);
  } finally { await ui.close(); }
});

test('successful controller format selection still cannot produce any camera data', async () => {
  const camera = pairingCamera('123', () => true);
  try {
    const service = camera.controller.recordingManagement!.recordingManagementService;
    await service.getCharacteristic(Characteristic.Active).handleSetRequest(true);
    await service.getCharacteristic(Characteristic.RecordingAudioActive).handleSetRequest(true);
    assert.equal(camera.recordingStatus.configurationWriteAttempts, 0);
    await service.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration)
      .handleSetRequest(selection());
    assert.equal(camera.recordingStatus.configurationOrigin, 'controller');
    assert.equal(camera.recordingStatus.acceptedConfigurationWrites, 1);
    assert.ok(camera.recordingSelection);
    const delegate = camera.controller.streamManagements[0]['delegate'];
    const refused = (error?: Error | null | number) => assert.match(String(error), /pairing-only/);
    delegate.handleSnapshotRequest({} as never, refused);
    delegate.prepareStream({} as never, refused);
    delegate.handleStreamRequest({} as never, refused);
    await assert.rejects(async () => {
      for await (const _ of camera.source({} as never)) assert.fail('unexpected recording data');
    }, /pairing-only/);
    assert.equal(camera.activeSourceCount, 0);
  } finally { await camera.close(); }
});

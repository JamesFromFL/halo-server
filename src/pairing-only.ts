import type {CameraStreamingOptions} from '@homebridge/hap-nodejs';
import {writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import {HomeKitCamera, publishHomeKitCamera} from './homekit.ts';
import {qualificationRecordingCapabilities} from './recording-capabilities.ts';
import {claimPhysicalRun} from './physical-run-claim.ts';
import {startQualificationConsole} from './qualification-console.ts';
import {registerStopTarget, verifyRegisteredStop} from './qualification-stop.ts';
import {validateDeviceAuthorization} from './test-authorization.ts';
import type {DeviceAuthorization} from './test-authorization.ts';

export function qualificationStreamingCapabilities(): CameraStreamingOptions {
  return {supportedCryptoSuites: [0], video: {codec: {profiles: [0, 1, 2], levels: [0, 1, 2]},
    resolutions: [[1920, 1080, 30], [1280, 720, 30], [640, 360, 30]]},
    audio: {codecs: [{type: 'OPUS', samplerate: [16, 24]}], twoWayAudio: false}};
}

/** Same services and formats as the eventual camera, with no source or transport factory. */
export function pairingCamera(cameraId: string, available: () => boolean) {
  const refuse = (_: unknown, callback: (err: Error) => void) => callback(new Error('pairing-only'));
  return new HomeKitCamera({
    mode: 'physical', identity: {id: cameraId, name: 'Halo Qualification Camera', model: 'stickup_cam_mini_v3'},
    capabilities: {streaming: qualificationStreamingCapabilities(), recording: qualificationRecordingCapabilities()},
    streamingDelegate: {handleSnapshotRequest: refuse, prepareStream: refuse, handleStreamRequest: refuse},
    // Keep the service available to the controller for policy writes. All
    // media callbacks reject unconditionally, regardless of those writes.
    mediaAllowed: available,
    source: async function* () { throw new Error('pairing-only'); },
  });
}

export async function runPairingOnly(input: DeviceAuthorization, directory: string,
    identity: () => Promise<{username: string; pincode: string}>): Promise<void> {
  const grant = validateDeviceAuthorization(input);
  if (!grant.pairingOnly) throw new Error('pairing-only-grant-required');
  const deadline = performance.now() + Math.min(grant.runMs, Date.parse(grant.expiresAt) - Date.now());
  const claim = await claimPhysicalRun(directory, grant);
  let target: Awaited<ReturnType<typeof registerStopTarget>> | undefined;
  let publication: Awaited<ReturnType<typeof publishHomeKitCamera>> | undefined;
  let ui: Awaited<ReturnType<typeof startQualificationConsole>> | undefined;
  const stop = new AbortController();
  const available = () => !stop.signal.aborted && performance.now() < deadline;
  const camera = pairingCamera(grant.cameraId, available);
  let pairedDuringRun = false;
  camera.accessory.on('paired', () => { pairedDuringRun = true; });
  camera.accessory.on('unpaired', () => { pairedDuringRun = false; });
  const shutdown = () => stop.abort();
  const ended = new Promise<void>(resolve => stop.signal.addEventListener('abort', () => resolve(), {once: true}));
  const timer = setTimeout(shutdown, Math.max(0, deadline - performance.now()));
  process.once('SIGINT', shutdown);
  process.once('SIGTERM', shutdown);
  try {
    target = await registerStopTarget(directory, grant.runId);
    if (!await verifyRegisteredStop(directory) || !available()) throw new Error('stop-unavailable');
    const saved = await identity();
    if (!available()) throw new Error('pairing-ended');
    publication = await publishHomeKitCamera(camera, {
      grant: {mode: 'approved-lan', cameraId: grant.cameraId, expiresAtMs: deadline,
        // HAP requires a positive transport timeout. There is no media grant.
        maximumSessionMs: Math.min(90_000, grant.runMs), localAddresses: [grant.localAddress],
        controllerAddresses: grant.controllerAddresses},
      stateDirectory: join(directory, 'homekit-replacement'), bindAddress: grant.localAddress, port: 51876,
      username: saved.username, pincode: saved.pincode,
    });
    if (!available()) return;
    ui = await startQualificationConsole({cameraName: 'Halo Qualification Camera', pairingPin: saved.pincode, allowedPhases: [],
      status: () => ({mode: 'pairing-only', pairedDuringRun, homeKitRecording: camera.recordingStatus,
        motionFormat: camera.recordingSelection?.configuration.eventTriggerTypes.includes(1) === true,
        remainingRunMs: Math.max(0, deadline - performance.now())}),
      command: async command => {
        if (command !== 'stop') throw new Error('pairing-only');
        shutdown();
      }});
    if (available()) console.log('Pairing only. Private local controls: ' + ui.url);
    await ended;
  } finally {
    clearTimeout(timer);
    const recording = camera.recordingEvidence;
    shutdown();
    const closed = await Promise.allSettled([ui?.close(), publication ? publication.close() : camera.close()]);
    process.removeListener('SIGINT', shutdown);
    process.removeListener('SIGTERM', shutdown);
    const cleanupProved = closed.every(result => result.status === 'fulfilled') && camera.activeSourceCount === 0;
    await writeFile(join(directory, grant.runId + '-pairing.json'),
      JSON.stringify({scope: 'pairing-only', pairedDuringRun, recording, cleanupProved}),
      {flag: 'wx', mode: 0o600, flush: true});
    if (!cleanupProved) throw new Error('pairing-cleanup-unproved');
    await target?.retire();
    await claim.completeProved();
  }
}

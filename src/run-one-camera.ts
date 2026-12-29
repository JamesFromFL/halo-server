import {QualificationEvents} from './qualification-events.ts';
import { readFile, writeFile, rename, mkdir, lstat, open } from 'node:fs/promises';
import { constants } from 'node:fs';
import { randomBytes, randomInt } from 'node:crypto';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { DeviceAuthorization } from './test-authorization.ts';
import type { Credentials } from '@eneris/push-receiver/dist/types.js';
import { authorizedPhases, privateFile, readDeviceAuthorization } from './test-authorization.ts';
import { RemoteRingAccount } from './remote-account.ts';
import type { CaptureExit } from './capture-process.ts';
import { SafetyGate, systemClock } from './safety.ts';
import { SessionDirector } from './sessions.ts';
import { GuardedRingHandle, GuardedRingSourceFactory } from './guarded-ring.ts';
import { HomeKitLiveDelegate } from './homekit-live.ts';
import { HomeKitCamera, publishHomeKitCamera } from './homekit.ts';
import { guardedLiveFactory } from './real-live-factory.ts';
import { EventCoordinator } from './events.ts';
import { RunMetrics } from './metrics.ts';
import { claimPhysicalRun } from './physical-run-claim.ts';
import { sampleOwnedProcessTree } from './process-resources.ts';
import { QualificationControl } from './qualification-control.ts';
import { startQualificationConsole } from './qualification-console.ts';
import { registerStopTarget, verifyRegisteredStop } from './qualification-stop.ts';
import { qualificationStreamingCapabilities, runPairingOnly } from './pairing-only.ts';
import { qualificationRecordingCapabilities } from './recording-capabilities.ts';
import { qualificationDirectory as privateDirectory } from './qualification-state.ts';
import { SETUP_CAMERA_ID, SETUP_CAMERA_NAME, requirePhysicalCamera } from './private-setup-worker.ts';
import { liveAvailability } from './live-availability.ts';


export function accountExitEvidence(exit: CaptureExit | undefined) {
  if (!exit) return undefined;
  const reasons = new Set(['worker-exit', 'cancel', 'deadline', 'parent-disconnected', 'invalid-command', 'spawn-failed']);
  const signals = new Set(['SIGHUP', 'SIGINT', 'SIGTERM', 'SIGKILL', 'SIGABRT', 'SIGSEGV', 'SIGPIPE']);
  return {
    reason: reasons.has(exit.reason) ? exit.reason : 'unknown',
    code: exit.code !== null && Number.isInteger(exit.code) && exit.code >= 0 && exit.code <= 255 ? exit.code : null,
    signal: exit.signal === null || signals.has(exit.signal) ? exit.signal : 'unknown',
    exitObserved: exit.exitObserved === true,
    groupIdle: exit.groupIdle === true,
  };
}

async function atomicSecret(path: string, value: string): Promise<void> {
  const temporary = `${path}.${randomBytes(6).toString('hex')}.tmp`;
  await writeFile(temporary, value, { mode: 0o600, flag: 'wx', flush: true }); await rename(temporary, path);
  const parent = await open(dirname(path), constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { await parent.sync(); } finally { await parent.close(); }
}
interface Identity { cameraId: string; systemId: string; username: string; pincode: string }

/** Closing setup waits for a late publication too; an unresolved setup is not closure proof. */
export async function retireHomeKitPublication(pending: Promise<{ close(): Promise<void> }> | undefined,
  camera: { close(): Promise<void> } | undefined, timeoutMs = 3000): Promise<void> {
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0 || timeoutMs > 3000) throw new Error('invalid-publication-cleanup-limit');
  // Revoke the camera immediately while filesystem/publish awaits are still pending.
  // A late result remains observed and is retired even after the cleanup bound expires.
  const retirement = Promise.all([
    Promise.resolve().then(() => camera?.close()),
    pending?.then(publication => publication.close(), () => {}),
  ]);
  let timer: NodeJS.Timeout | undefined;
  try {
    await Promise.race([retirement, new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error('publication-closure-unproved')), timeoutMs);
    })]);
  } finally { clearTimeout(timer); }
}

async function identity(grant: DeviceAuthorization, systemId: string): Promise<Identity> {
  const {cameraId, pairingProfile} = grant;
  const path = join(privateDirectory, pairingProfile ? 'replacement-identity.json' : 'test-identity.json');
  try {
    const value = JSON.parse(await readFile(privateFile(path, privateDirectory), 'utf8')) as Identity;
    if (value.cameraId !== cameraId || value.systemId !== systemId) throw new Error('identity-camera-scope-mismatch');
    return value;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT' || (pairingProfile && !grant.pairingOnly)) throw error;
    const digits = Array.from({ length: 8 }, () => randomInt(0, 10)).join('');
    const value = { cameraId, systemId, username: randomBytes(6).toString('hex').match(/../g)!.join(':').toUpperCase(),
      pincode: `${digits.slice(0, 3)}-${digits.slice(3, 5)}-${digits.slice(5)}` };
    await writeFile(path, JSON.stringify(value), { mode: 0o600, flag: 'wx' }); return value;
  }
}

/** Explicit executable entry only. Importing this file cannot start an account, HAP, or video. */
export async function runOneCamera(authorizationPath: string): Promise<void> {
  requirePhysicalCamera();
  const authorization = readDeviceAuthorization(authorizationPath, privateDirectory);
  const allowedPhases = authorizedPhases(authorization);
  const monitorRingEvents = allowedPhases.some(phase => phase !== 'live');
  const setup = JSON.parse(await readFile(privateFile(join(privateDirectory, 'ring-setup.json'), privateDirectory), 'utf8'));
  if (setup.version !== 1 || setup.cameraId !== SETUP_CAMERA_ID || setup.cameraId !== authorization.cameraId ||
      setup.name !== SETUP_CAMERA_NAME || setup.kind !== 'stickup_cam_mini_v3' || typeof setup.systemId !== 'string' ||
      !/^[a-f0-9-]{36}$/i.test(setup.systemId)) throw new Error('verified-camera-identity-required');
  if (authorization.pairingOnly) {
    return runPairingOnly(authorization, privateDirectory, () => identity(authorization, setup.systemId));
  }
  let saved: Identity, pushCredentials: Credentials | undefined;
  const pushPath = join(privateDirectory, 'ring-push.json');
  // A restart must not reset this grant's finite budgets or bypass an earlier
  // unproved shutdown. This durable claim precedes every account side effect.
  const runClaim = await claimPhysicalRun(privateDirectory, authorization);
  // Renewal uses the same exclusive marker. Never cache a pre-claim token.
  let secretPath: string, refreshToken: string;
  try {
    secretPath = privateFile(join(privateDirectory, 'ring-refresh-token.txt'), privateDirectory);
    refreshToken = (await readFile(secretPath, 'utf8')).trim();
    if (!refreshToken || refreshToken.length > 32768 || /\s/.test(refreshToken)) throw new Error('invalid-private-test-token');
    saved = await identity(authorization, setup.systemId);
    if (monitorRingEvents) {
      try { pushCredentials = JSON.parse(await readFile(privateFile(pushPath, privateDirectory), 'utf8')); }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error; }
    }
  } catch (error) {
    // No account, worker or publication exists yet.
    await runClaim.completeProved();
    throw error;
  }
  const metrics = new RunMetrics(); const audit: object[] = []; const samples: object[] = [];
  const abort = new AbortController(); const started = performance.now(); const startedAt = new Date().toISOString();
  const expiresAtMs = started + Math.min(authorization.runMs, Date.parse(authorization.expiresAt) - Date.now());
  let events: EventCoordinator | undefined; let live: HomeKitLiveDelegate | undefined;
  let camera: HomeKitCamera | undefined; let director: SessionDirector | undefined;
  let recordingAtPublication: HomeKitCamera['recordingEvidence'] | undefined;
  let publication: Promise<{ close(): Promise<void> }> | undefined;
  let provider: GuardedRingSourceFactory | undefined;
  let sampleTimer: NodeJS.Timeout | undefined; let runTimer: NodeJS.Timeout | undefined;
  let sampleTask: Promise<void> | undefined;
  let operatorConsole: Awaited<ReturnType<typeof startQualificationConsole>> | undefined;
  let consolePublication: Promise<Awaited<ReturnType<typeof startQualificationConsole>>> | undefined;
  let stopTarget: Awaited<ReturnType<typeof registerStopTarget>> | undefined;
  let stopRegistration: Promise<Awaited<ReturnType<typeof registerStopTarget>>> | undefined;
  let phaseCleanup: Promise<void> = Promise.resolve();
  let finish!: () => void; const finished = new Promise<void>(resolve => { finish = resolve; });
  let stopping: Promise<void> | undefined;
  const intake = new QualificationEvents(authorization.cameraId, reason => metrics.emit('event.rejected', {reason}));
  const account = new RemoteRingAccount({ authorization, signal: abort.signal, refreshToken, systemId: saved.systemId, pushCredentials,
    expectedCamera: { name: setup.name, kind: setup.kind },
    onEvent: event => { metrics.observe('ring_reported_event_age', Math.max(0, event.sourceAgeMs)); if (!abort.signal.aborted) intake.accept(event); },
    onRefreshToken: token => atomicSecret(secretPath, `${token}\n`),
    onPushCredentials: credentials => atomicSecret(pushPath, JSON.stringify(credentials)),
    diagnostic: (code, count) => metrics.emit('ring.account', { reason: code, count }) });
  const stop = (reason: string): Promise<void> => stopping ??= (async () => {
    metrics.emit('run.stopping', { reason }); clearTimeout(runTimer); clearTimeout(sampleTimer);
    // Snapshot before revocation changes the effective state. A reporting
    // failure must never delay the independent emergency shutdown.
    let recordingAtStop: HomeKitCamera['recordingEvidence'] | undefined;
    try { recordingAtStop = camera?.recordingEvidence; } catch { /* retain publication and write traces */ }
    abort.abort(); control.stop();
    const results = await Promise.allSettled([events?.close(), live?.close(), retireHomeKitPublication(publication, camera), account.close(), sampleTask, phaseCleanup,
      retireHomeKitPublication(consolePublication, undefined), stopRegistration]);
    const accountExit = accountExitEvidence(await account.done.catch(() => undefined));
    const failed = results.some(result => result.status === 'rejected') || !account.proveClosed() || provider && !provider.proveIdle();
    metrics.emit('run.stopped', { reason: failed ? 'cleanup-unproved' : 'closure-proved' });
    const evidencePath = join(privateDirectory, `${authorization.runId}-report.json`);
    try {
      await atomicSecret(evidencePath, JSON.stringify({ scope: 'One explicitly authorized physical-camera qualification run; Apple results require manual observation',
      runId: authorization.runId, cameraId: authorization.cameraId, elapsedMs: performance.now() - started,
      startedAt, stoppedAt: new Date().toISOString(), performanceOriginMs: started,
      traceClock: 'atMs uses this launcher performance.now(); subtract performanceOriginMs for time since run start. Source stage durationMs is relative to its worker source initialization.',
      limits: { sourceOpens: authorization.maximumOpens, sessionMs: authorization.maximumSessionMs, totalCaptureMs: authorization.totalCaptureMs },
      cleanupProved: !failed, monitorRingEvents, accountExit,
      metrics: metrics.report(), trace: metrics.rows, audit, samples, gate: gate.status(), qualification: control.snapshot(),
      homeKitRecording: camera?.recordingStatus,
      recordingAtPublication, recordingAtStop,
      homeKitLiveControls: liveAvailability(camera?.controller),
      appleHomePlaybackVerified: false, appleHomeTimelineVerified: false }, null, 2));
      if (!failed) { await stopTarget?.retire(); await runClaim.completeProved(); }
      console.log(`Test stopped: ${failed ? 'cleanup requires investigation; new runs are blocked' : 'all owned processes closed'}. Report: ${evidencePath}`);
      if (failed) process.exitCode = 1;
    } catch {
      // Retain the durable active marker if reporting or its proved retirement
      // fails. No automatic retry may silently clear this uncertainty.
      console.error('Test stopped; final report or durable closure could not be saved. New physical runs remain blocked.');
      process.exitCode = 1;
    } finally { finish(); }
  })();
  const gate = new SafetyGate({ mode: 'approved-physical', beforeOpen: purpose => control.admitSource(purpose), permit: { runId: authorization.runId, cameraId: authorization.cameraId,
    expiresAtMs, hardMaxSessionMs: authorization.maximumSessionMs, maxOpens: authorization.maximumOpens, totalCaptureMs: authorization.totalCaptureMs } });
  const control = new QualificationControl({ allowedPhases, onRevoked: reason => {
    metrics.emit('qualification.revoked', { reason });
    // Pause latches synchronously; no policy continuation can open during retirement.
    const paused = gate.pause();
    const prior = phaseCleanup;
    phaseCleanup = Promise.allSettled([prior, paused, events?.policyChanged(true), live?.policyChanged(), director?.pause()]).then(results => {
      if (results.some(result => result.status === 'rejected')) throw new Error('qualification-phase-cleanup-unproved');
    });
    void phaseCleanup.catch(() => { if (!abort.signal.aborted) void stop('phase-cleanup-unproved'); });
  } });
  await gate.pause();
  const requireStop = async () => {
    const verified = await verifyRegisteredStop(privateDirectory);
    metrics.emit(verified ? 'stop.verified' : 'stop.unavailable');
    if (!verified) {
      void stop('independent-emergency-stop-unavailable');
      throw new Error('independent-emergency-stop-unavailable');
    }
    if (abort.signal.aborted || performance.now() >= expiresAtMs) throw new Error('run-ended-during-stop-check');
  };
  const onSignal = () => { void stop('owner-stop'); };
  process.once('SIGINT', onSignal); process.once('SIGTERM', onSignal);
  try {
    runTimer = setTimeout(() => { void stop('run-deadline'); }, Math.max(0, expiresAtMs - performance.now()));
    stopRegistration = registerStopTarget(privateDirectory, authorization.runId);
    stopTarget = await stopRegistration;
    if (abort.signal.aborted) throw new Error('run-ended-during-stop-registration');
    await requireStop();
    await account.start();
    void account.done.then(() => stop('account-ended'), () => stop('account-closure-unproved'));
    if (abort.signal.aborted) throw new Error('run-ended-during-setup');
    if (String(account.selectedData.id) !== setup.cameraId || account.selectedData.description !== setup.name ||
        account.selectedData.kind !== setup.kind) throw new Error('fresh-selected-identity-changed');
    provider = new GuardedRingSourceFactory({ gate, account, metrics, sourceDiagnostic: authorization.allowSourceDiagnostic });
    director = new SessionDirector({ gate, provider, maxAttempts: 1, circuitCooldownMs: 10_000,
      audit: row => { if (audit.length < 2048) audit.push(row); metrics.emit(`session.${row.code}`, { count: row.consumers }); } });
    const networkGrant = { mode: 'approved-lan' as const, cameraId: authorization.cameraId, expiresAtMs,
      maximumSessionMs: authorization.maximumSessionMs, localAddresses: [authorization.localAddress], controllerAddresses: authorization.controllerAddresses };
    const streaming = qualificationStreamingCapabilities();
    const recording = qualificationRecordingCapabilities();
    live = new HomeKitLiveDelegate({ director, cameraId: authorization.cameraId, grant: networkGrant, capabilities: streaming,
      factory: guardedLiveFactory(metrics), mediaAllowed: () => !abort.signal.aborted && control.allowed('viewer') && (!camera || camera.mediaEnabled),
      prepareAllowed: () => {
        const source = director!.status(), safety = gate.status(), phase = control.snapshot();
        if (safety.paused || safety.usedCaptureMs >= authorization.totalCaptureMs) return false;
        // Existing independent owners may share a healthy source. A closing or
        // spent source cannot allocate fresh endpoints for controller retries.
        return source.state === 'available' && safety.sourceOwned || source.state === 'idle'
          && safety.opens < authorization.maximumOpens && phase.state === 'armed' && phase.remainingSourceOpens === 1;
      },
      onSessionClosed: id => camera?.controller.forceStopStreamingSession(id),
      observe: (stage, reason) => metrics.emit(stage, {reason}) });
    camera = new HomeKitCamera({ mode: 'physical', identity: { id: authorization.cameraId, name: 'Halo Qualification Camera', model: String(account.selectedData.kind) },
      doorbell: account.isDoorbot, capabilities: { streaming, recording }, streamingDelegate: live,
      mediaAllowed: () => !abort.signal.aborted,
      onPolicyChanged: async reason => {
        if(reason==='camera-active'&&camera?.mediaEnabled&&!abort.signal.aborted&&performance.now()<expiresAtMs&&
            (control.allowed('viewer')||control.allowed('recording')))await gate.resume();
        if (reason === 'recording-configuration' || reason === 'recording-audio') await events?.cancelPreparation();
        await events?.policyChanged(); await live?.policyChanged();
      },
      source: request => events!.record(request, (source, bounded) => {
        if (!(source instanceof GuardedRingHandle)) throw new Error('guarded-recording-source-required');
        return source.record(bounded);
      }) });
    events = new EventCoordinator({ cameraId: authorization.cameraId, director, clock: systemClock, metrics, destination: camera,
      recordingAllowed: () => control.allowed('recording') && authorization.allowRecording && camera!.recordingEnabled,
      mediaAllowed: () => camera!.mediaEnabled, requireRecentEvent: true,
      eventRecordingAllowed: event => intake.permits(event, control) && camera!.recordingSelection?.configuration.eventTriggerTypes.includes(event.kind === 'motion' ? 1 : 2) === true,
      preparationMs: 8000, recordingMs: 30_000,
      prepareRecording: async source => {
        const selection = camera!.recordingSelection;
        if (!selection || !(source instanceof GuardedRingHandle)) return;
        await source.prepareRecording(selection);
        return () => source.cancelPreparedRecording(selection);
      } });
    camera.on('trace', row => { if (audit.length < 2048) audit.push({ atMs: performance.now(), homekit: row }); });
    publication = publishHomeKitCamera(camera, { grant: networkGrant, stateDirectory: join(privateDirectory, authorization.pairingProfile ? 'homekit-replacement' : 'homekit-qualification'),
      bindAddress: authorization.localAddress, port: 51876, username: saved.username, pincode: saved.pincode });
    await publication;
    if (abort.signal.aborted) throw new Error('run-ended-during-publication');
    recordingAtPublication = camera.recordingEvidence;
    metrics.emit('homekit.published', {active: gate.status().sourceOwned, count: gate.status().opens});
    intake.published(event => events!.accept(event));
    let commandBusy = false;
    consolePublication = startQualificationConsole({ cameraName: setup.name, pairingPin: saved.pincode, allowedPhases,
      status: () => ({ allowedPhases, qualification: control.snapshot(), gate: gate.status(), director: director?.status(), live: live?.status(),
        liveLifecycle: { starts: metrics.counts.get('live.start.accepted') ?? 0,
          stopRequests: metrics.counts.get('live.stop.received') ?? 0, stops: metrics.counts.get('live.stop.accepted') ?? 0,
          sourceClosures: metrics.counts.get('session.source-closed') ?? 0 },
        homeKitLiveControls: liveAvailability(camera?.controller),
        homeKitCameraActive: camera?.mediaEnabled, homeKitRecording: camera?.recordingStatus,
        motionRecordingReady: camera?.recordingSelection?.configuration.eventTriggerTypes.includes(1) === true,
        remainingRunMs: Math.max(0, expiresAtMs - performance.now()) }),
      command: async command => {
        if (command === 'stop') { void stop('operator-emergency-stop'); return; }
        if (abort.signal.aborted || commandBusy) throw new Error('qualification-command-denied');
        commandBusy = true;
        try {
          if (command === 'disarm') { control.disarm(); await phaseCleanup; return; }
          if (control.snapshot().state !== 'idle') throw new Error('qualification-already-armed');
          await phaseCleanup;
          await requireStop();
          if (abort.signal.aborted || !provider!.proveIdle() || director!.status().state !== 'idle' || gate.status().sourceOwned ||
              !camera?.mediaEnabled || performance.now() >= expiresAtMs || gate.status().opens >= authorization.maximumOpens)
            throw new Error('qualification-not-ready');
          if (command !== 'live' && !camera.recordingSelection?.configuration.eventTriggerTypes.includes(1))
            throw new Error('qualification-motion-recording-not-negotiated');
          control.arm(command, Math.min(90_000, Math.floor(expiresAtMs - performance.now())));
          intake.armed(control);
          await gate.resume();
          metrics.emit('qualification.armed', { kind: command });
        } finally { commandBusy = false; }
      } });
    operatorConsole = await consolePublication;
    if (abort.signal.aborted) throw new Error('run-ended-during-console-setup');
    console.log(`Separate qualification accessory is available; media is DISARMED. Private local controls: ${operatorConsole.url}`);
    console.log('Pairing code is shown only on that local page. Observe the idle baseline before explicitly arming a test stage. Ctrl+C stops this test.');
    const sample = async () => {
      if (abort.signal.aborted) return;
      try {
        const resources = await sampleOwnedProcessTree();
        const media = await provider!.sample();
        if (!abort.signal.aborted && samples.length < 600)
          samples.push({ atMs: performance.now(), parentCpu: process.cpuUsage(), parentRssBytes: process.memoryUsage().rss, resources, media,
            homeKitLiveControls: liveAvailability(camera?.controller),
            homeKitRecording: camera?.recordingStatus });
      } catch { metrics.emit('resource.sample_failed'); }
      if (!abort.signal.aborted) sampleTimer = setTimeout(() => { sampleTask = sample(); }, 1000);
    };
    sampleTask = sample(); await finished;
  } catch { await stop('setup-or-runtime-failed'); throw new Error('isolated-test-failed-see-private-report'); }
  finally { process.removeListener('SIGINT', onSignal); process.removeListener('SIGTERM', onSignal); }
}

async function main(): Promise<void> {
  const [mode, path] = process.argv.slice(2);
  if (mode === '--prepare') {
    await mkdir(privateDirectory, { mode: 0o700, recursive: true });
    const stat = await lstat(privateDirectory); if (stat.isSymbolicLink() || stat.mode & 0o077) throw new Error('private-directory-required');
    await writeFile(join(privateDirectory, 'authorization.template.json'), JSON.stringify({ version: 1, approved: false, cameraId: 'REQUIRES_EXPLICIT_CAMERA_AUTHORIZATION',
      runId: `qualification_${randomBytes(6).toString('hex')}`, expiresAt: 'SET_AFTER_OWNER_APPROVAL', localAddress: 'DESKTOP_LAN_IP', controllerAddresses: ['APPLE_HOME_HUB_LAN_IP'],
      runMs: 600000, maximumSessionMs: 90000, maximumOpens: 3, totalCaptureMs: 180000,
      allowRecording: false, allowSourceDiagnostic: false, allowedPhases: ['live'] }, null, 2), { mode: 0o600, flag: 'wx' });
    console.log('Created a disabled private authorization template. No account access or camera connection occurred.'); return;
  }
  if (!path || !['--check', '--run'].includes(mode)) throw new Error('Use --prepare, --check PRIVATE_AUTHORIZATION, or --run PRIVATE_AUTHORIZATION');
  if (mode === '--check') {
    const grant = readDeviceAuthorization(resolve(path), privateDirectory);
    if (!grant.pairingOnly) privateFile(join(privateDirectory, 'ring-refresh-token.txt'), privateDirectory);
    console.log(`Private authorization valid for one camera (${grant.cameraId}). No token was read, account opened, or accessory published.`); return;
  }
  await runOneCamera(resolve(path));
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) void main().catch(error => {
  if (error instanceof Error && error.message === 'physical-run-claim-denied')
    console.error('This test is blocked: its authorization was already used, or a prior run has not proved closure. No new account was opened. Review the private run-claim records before any owner-approved recovery.');
  else console.error('Qualification command failed. Review the private configuration/report; no automatic retry was made.');
  process.exitCode = 1;
});

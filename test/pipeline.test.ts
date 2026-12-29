import test from 'node:test';
import assert from 'node:assert/strict';
import { writeFile, mkdir, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import { Characteristic } from '@homebridge/hap-nodejs';
import { SafetyGate, systemClock } from '../src/safety.ts';
import { SessionDirector } from '../src/sessions.ts';
import { EventCoordinator } from '../src/events.ts';
import { attachRingEvents } from '../src/ring-events.ts';
import { RunMetrics } from '../src/metrics.ts';
import { PrototypeHomeKitCamera } from '../src/homekit.ts';
import { HdsTestPeer } from '../src/hds-test-peer.ts';
import { fixtureRecordingSource } from '../scripts/hds-fixtures.ts';
import { sdkFixture, notification, WALL } from './fixtures.ts';

test('20 complete synthetic Ring callback → HAP motion → encrypted HDS cycles leave zero source owners', { timeout: 40_000 }, async () => {
  const metrics = new RunMetrics(); const cycles = [];
  const temp = await mkdtemp(join(tmpdir(), 'halo-integrated-'));
  try {
    for (let iteration = 0; iteration < 20; iteration++) {
      const sdk = sdkFixture(); let opens = 0, closes = 0, owned = false;
      let started = 0, firstFragment = false, events!: EventCoordinator;
      const gate = new SafetyGate({ permit: { runId: `synthetic-${iteration}`, cameraId: '101', expiresAtMs: performance.now() + 20_000,
        hardMaxSessionMs: 5_000, maxOpens: 2, totalCaptureMs: 10_000 } });
      const sourceAudit: object[] = [];
      const director = new SessionDirector({ gate, audit: event => {
        metrics.emit(`session.${event.code}`, { count: event.consumers });
        if (sourceAudit.length < 128) sourceAudit.push(event);
      },
        provider: { kind: 'synthetic', async acquire() { opens++; owned = true; started = performance.now();
          return { async close() { closes++; owned = false; metrics.observe('synthetic_source_ownership', performance.now() - started); }, proveClosed: () => !owned }; }, proveIdle: () => !owned } });
      const camera = new PrototypeHomeKitCamera({ doorbell: true, source: request => events.record(request, (_source, bounded) => fixtureRecordingSource(bounded)) });
      events = new EventCoordinator({ cameraId: '101', director, clock: systemClock, metrics, destination: camera,
        recordingAllowed: () => camera.recordingEnabled, mediaAllowed: () => true });
      let notificationCount = 0;
      camera.controller.motionService!.getCharacteristic(Characteristic.MotionDetected).on('change', change => {
        if (change.newValue === true) notificationCount++;
      });
      const subscription = attachRingEvents(sdk.camera, { cameraId: '101', now: () => performance.now(), wallNow: () => WALL,
        accepted: event => events.accept(event), rejected: reason => metrics.emit('ring.rejected', { reason }) });
      let peer: HdsTestPeer | undefined;
      try {
        await camera.configureRecording({ active: true, audioActive: iteration % 2 === 0 });
        assert.equal(opens, 0);
        sdk.push(notification({ id: `event-${iteration}` }));
        sdk.push(notification({ id: `event-${iteration}` })); // replay must not create a second owner
        assert.equal(notificationCount, 1);
        peer = await HdsTestPeer.connect(camera);
        const hdsStart = performance.now();
        camera.on('trace', event => {
          if (event.type === 'fragment' && !firstFragment) {
            firstFragment = true; metrics.observe('hds_request_to_first_fixture_fragment_yield', performance.now() - hdsStart);
          }
        });
        assert.equal((await peer.openRecording(iteration + 1)).header.status, 0);
        const received = await peer.receiveRecording(iteration + 1);
        metrics.observe('hds_request_to_full_fixture_receipt', performance.now() - hdsStart);
        assert.equal(received.chunks.length, 5); assert.equal(received.endOfStreamCount, 1);
        assert.equal(opens, 1); assert.equal(closes, 1); assert.equal(owned, false);
        assert.equal(director.status().consumers, 0); assert.equal(sdk.mediaCalls, 0);
        peer.acknowledge(iteration + 1);
        const deadline = performance.now() + 1500;
        while (!camera.trace.some(e => e.type === 'ack') && performance.now() < deadline) await delay(2);
        assert.ok(camera.trace.some(e => e.type === 'ack'));
        if (iteration === 0 || iteration === 1) {
          const path = join(temp, `${iteration}.mp4`); await writeFile(path, received.bytes);
          await promisify(execFile)('ffmpeg', ['-v', 'error', '-xerror', '-threads', '2', '-i', path, '-f', 'null', '-']);
        }
        cycles.push({ iteration, opens, closes, characteristicNotifications: notificationCount, hdsChunks: received.chunks.length,
          eos: received.endOfStreamCount, acknowledged: true, audioActive: iteration % 2 === 0, sourceAudit });
      } finally {
        subscription.unsubscribe(); sdk.close(); await peer?.close(); await events.close(); await camera.close();
      }
    }
    await mkdir(new URL('../evidence/', import.meta.url), { recursive: true });
    await writeFile(new URL('../evidence/pipeline.json', import.meta.url), JSON.stringify({
      scope: 'Synthetic SDK callback fixture, real HAP characteristic and encrypted HDS; NOT Ring push delivery, camera acquisition, Apple notifications or iCloud recordings',
      network: 'private loopback only', iterations: cycles.length, physicalCameraAcquisitions: 0,
      cycles, metrics: metrics.report(), trace: metrics.rows,
    }, null, 2));
  } finally { await rm(temp, { recursive: true, force: true }); }
});

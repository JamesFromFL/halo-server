import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {randomBytes} from 'node:crypto';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {mkdtemp, mkdir, readFile, rm, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';
import {SrtpSession, SrtcpSession, ProtectionProfileAes128CmHmacSha1_80, RtpPacket} from 'werift-rtp';
import type {CameraData} from 'ring-client-api';
import type {PrepareStreamRequest, PrepareStreamResponse, ReconfigureStreamRequest, StartStreamRequest, StopStreamRequest, StreamingRequest} from '@homebridge/hap-nodejs';
import {SafetyGate} from '../src/safety.ts';
import {SessionDirector} from '../src/sessions.ts';
import type {SourceFactory} from '../src/sessions.ts';
import {QualificationControl} from '../src/qualification-control.ts';
import {GuardedRingSourceFactory, GuardedRingHandle} from '../src/guarded-ring.ts';
import {HomeKitLiveDelegate} from '../src/homekit-live.ts';
import {guardedLiveFactory} from '../src/real-live-factory.ts';
import {RunMetrics} from '../src/metrics.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {syntheticRtpSource, annexB, opusOgg} from './media-fixture.ts';

const exec = promisify(execFile);
const reopenDurationMs = 10_000;
const sessionMs = 22_000;
const aggregateMs = 2 * sessionMs;
async function udp(): Promise<Socket> {
  const socket = createSocket('udp4');
  await new Promise<void>((resolve, reject) => {socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve);});
  return socket;
}
async function close(socket: Socket): Promise<void> {
  await new Promise<void>(resolve => {try {socket.close(() => resolve());} catch {resolve();}});
}
async function until(check: () => boolean, ms = 7000): Promise<void> {
  const end = performance.now() + ms;
  while (!check()) {assert.ok(performance.now() < end, 'bounded generated media wait'); await delay(10);}
}
async function portPresent(port: number): Promise<boolean> {
  return (await readFile('/proc/net/udp', 'utf8')).split('\n').slice(1).some(line =>
    Number.parseInt(line.trim().split(/\s+/)[1]?.split(':')[1], 16) === port);
}

function verifySequence(packets: RtpPacket[]): void {
  assert.ok(packets.length > 0);
  const source = packets[0].header.ssrc;
  for (let i = 1; i < packets.length; i++) {
    const before = packets[i - 1].header, after = packets[i].header;
    assert.equal(after.ssrc, source, 'a change of output quality keeps the same receiver RTP source');
    assert.equal((after.sequenceNumber - before.sequenceNumber) & 0xffff, 1, 'no missing, repeated or out-of-order loopback packets');
  }
}

function timestampGaps(packets: RtpPacket[], clockHz: number): number[] {
  return packets.slice(1).map((packet, index) =>
    ((packet.header.timestamp - packets[index].header.timestamp) >>> 0) * 1000 / clockHz);
}

test('normal Live View STOP releases its source and a fresh arm sustains decoded playback across a quality change', {timeout: 55000}, async () => {
  assertPrivateLoopback();
  const metrics = new RunMetrics(), control = new QualificationControl();
  const gate = new SafetyGate({beforeOpen: purpose => control.admitSource(purpose), permit: {
    runId: 'generated-normal-reopen', cameraId: '123', expiresAtMs: performance.now() + 45000,
    hardMaxSessionMs: sessionMs, maxOpens: 2, totalCaptureMs: aggregateMs,
  }});
  const base = new GuardedRingSourceFactory({gate, metrics, kind: 'synthetic', account: {
    selectedData: {id: 123, kind: 'stickup_cam', settings: {}} as unknown as CameraData, isDoorbot: false,
    async requestSignallingTicket() {throw new Error('physical-signalling-prohibited');},
  }});
  const handles: GuardedRingHandle[] = [], producerClosures: (() => Promise<void>)[] = [];
  let feedFailed = false;
  const provider: SourceFactory = {kind: 'synthetic', proveIdle: () => base.proveIdle(), async acquire(request) {
    const source = await base.acquire(request); handles.push(source);
    let stopping = false, draining = false, producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined;
    const tasks = new Set<Promise<void>>(), queue: {kind: string; data: Buffer}[] = [];
    const feed = (kind: string, bytes: Buffer) => {
      if (stopping || request.signal.aborted) return;
      const data = Buffer.from(bytes); if (kind === 'audio') data[1] = (data[1] & 128) | 97;
      if (queue.length >= 256) {feedFailed = true; return;}
      queue.push({kind, data}); if (draining) return; draining = true;
      const task = (async () => {while (queue.length && !request.signal.aborted && !source.process.rpc.closed)
        await source.process.rpc.call('feed', queue.shift());})();
      tasks.add(task);
      void task.catch(() => {if (!stopping && !request.signal.aborted) feedFailed = true;})
        .finally(() => {draining = false; tasks.delete(task);});
    };
    let closing: Promise<void> | undefined;
    const closeProducer = () => closing ??= (async () => {
      stopping = true; queue.length = 0; await producer?.close(); await Promise.allSettled(tasks);
    })();
    producerClosures.push(closeProducer);
    const originalClose = source.close.bind(source);
    source.close = async () => {await closeProducer(); await originalClose();};
    try {
      producer = await syntheticRtpSource({pushVideo: data => feed('video', data), pushAudio: data => feed('audio', data),
        pushVideoRtcp: data => feed('videoRtcp', data), pushAudioRtcp: data => feed('audioRtcp', data)});
      return source;
    } catch (error) {await closeProducer(); await originalClose(); throw error;}
  }};
  const director = new SessionDirector({gate, provider, maxAttempts: 1}), retiredSessions: string[] = [];
  const live = new HomeKitLiveDelegate({director, cameraId: '123', factory: guardedLiveFactory(metrics),
    grant: {mode: 'offline', cameraId: '123', expiresAtMs: performance.now() + 44000, maximumSessionMs: sessionMs,
      localAddresses: ['127.0.0.1'], controllerAddresses: ['127.0.0.1']},
    capabilities: {supportedCryptoSuites: [0], video: {codec: {profiles: [0], levels: [0]}, resolutions: [[320, 180, 15], [160, 90, 15]]},
      audio: {codecs: [{type: 'OPUS', samplerate: [16, 24]}]}},
    mediaAllowed: () => control.allowed('viewer'),
    prepareAllowed: () => {
      const source = director.status(), phase = control.snapshot(), safety = gate.status();
      return !safety.paused && safety.usedCaptureMs < aggregateMs && (source.state === 'available' && safety.sourceOwned
        || source.state === 'idle' && safety.opens < 2 && phase.state === 'armed' && phase.remainingSourceOpens === 1);
    },
    onSessionClosed: id => retiredSessions.push(id),
    observe: (stage, reason) => metrics.emit(stage, {reason})});
  const dir = await mkdtemp(join(tmpdir(), 'halo-normal-reopen-')), sockets: Socket[] = [];
  const results: Record<string, unknown>[] = [];
  const stream = (request: StreamingRequest) => new Promise<void>((resolve, reject) =>
    live.handleStreamRequest(request, error => error ? reject(error) : resolve()));
  try {
    for (let cycle = 1; cycle <= 2; cycle++) {
      assert.equal(director.status().state, 'idle'); assert.equal(base.proveIdle(), true);
      assert.equal(gate.status().sourceOwned, false); assert.equal(live.status().sessions, 0);
      control.arm('live', sessionMs);
      const receivers = [await udp(), await udp()]; sockets.push(...receivers);
      // Reuse the controller session identifier deliberately, but use fresh keys
      // and a new bounded source owner. Old owner state must not leak into reopen.
      const sessionID = 'generated-ordinary-reopen';
      const prepared: PrepareStreamRequest = {sessionID, sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
        video: {port: receivers[0].address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)},
        audio: {port: receivers[1].address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14)}};
      const selected: StartStreamRequest = {sessionID, type: 'start' as StartStreamRequest['type'],
        video: {codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99, ssrc: 1,
          max_bit_rate: 500, rtcp_interval: 0.5, mtu: 1200},
        audio: {codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: 24, packet_time: 20,
          pt: 110, ssrc: 2, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false}};
      const packets: Buffer[][] = [[], []], reports = [0, 0];
      let packetError: unknown, authenticationChecked = false, receivedVideoFrames = 0;
      receivers.forEach((socket, index) => {
        const channel = index === 0 ? prepared.video : prepared.audio;
        const options = {profile: ProtectionProfileAes128CmHmacSha1_80, keys: {localMasterKey: channel.srtp_key,
          localMasterSalt: channel.srtp_salt, remoteMasterKey: channel.srtp_key, remoteMasterSalt: channel.srtp_salt}};
        const receiver = new SrtpSession(options), controlReceiver = new SrtcpSession(options);
        socket.on('message', bytes => {
          try {
            if (bytes[1] >= 192 && bytes[1] <= 223) {controlReceiver.decrypt(bytes); reports[index]++; return;}
            if (!authenticationChecked) {
              const altered = Buffer.from(bytes); altered[altered.length - 1] ^= 1;
              assert.throws(() => new SrtpSession(options).decrypt(altered)); authenticationChecked = true;
            }
            const plain = receiver.decrypt(bytes), p = RtpPacket.deSerialize(plain);
            assert.equal(p.header.payloadType, index === 0 ? 99 : 110);
            assert.ok(packets[index].length < 10000, 'generated receiver capture remains bounded');
            packets[index].push(plain);
            if (index === 0 && p.header.marker) receivedVideoFrames++;
          } catch (error) {packetError = error;}
        });
      });
      const response = await new Promise<PrepareStreamResponse>((resolve, reject) =>
        live.prepareStream(prepared, (error, value) => error ? reject(error) : resolve(value!)));
      assert.equal(gate.status().opens, cycle - 1, 'preparation never opens a source');
      const requestedAt = performance.now(); await stream(selected);
      const acceptedAt = performance.now();
      await until(() => !!packetError || receivedVideoFrames >= 20 && packets[1].length >= 100);
      if (packetError) throw packetError;
      if (cycle === 2) {
        const reconfigure: ReconfigureStreamRequest = {sessionID, type: 'reconfigure' as ReconfigureStreamRequest['type'],
          video: {width: 160, height: 90, fps: 15, max_bit_rate: 200, rtcp_interval: 0.5}};
        await stream(reconfigure);
        assert.equal(gate.status().opens, 2, 'quality change must not open another source');
        await until(() => !!packetError || performance.now() - acceptedAt >= reopenDurationMs
          && receivedVideoFrames >= 145 && packets[1].length >= 501, reopenDurationMs + 2000);
        if (packetError) throw packetError;
      }
      assert.equal(director.status().consumers, 1, 'this test has only a live viewer, no recording owner');
      assert.equal(gate.status().opens, cycle); assert.equal(gate.status().sourceOwned, true);
      assert.equal(authenticationChecked, true); assert.ok(reports.every(count => count > 0));
      const source = handles[cycle - 1], stopAt = performance.now();
      await stream({sessionID, type: 'stop' as StopStreamRequest['type']});
      const stopMs = performance.now() - stopAt;
      assert.equal(source.proveClosed(), true); const exit = await source.process.done;
      assert.equal(exit.exitObserved, true); assert.equal(exit.groupIdle, true);
      assert.equal(base.proveIdle(), true); assert.equal(director.status().state, 'idle');
      assert.equal(director.status().consumers, 0); assert.equal(gate.status().sourceOwned, false);
      assert.equal(live.status().sessions, 0); assert.equal(live.status().quarantined, false);
      assert.equal(director.status().circuitUntilMs, 0, 'intentional closure imposes no failure cooldown');
      assert.ok('port' in response.video); assert.ok(response.audio && 'port' in response.audio);
      assert.equal(await portPresent(response.video.port), false); assert.equal(await portPresent(response.audio.port), false);
      await delay(30); const stoppedCounts = packets.map(lane => lane.length); await delay(200);
      assert.deepEqual(packets.map(lane => lane.length), stoppedCounts, 'no outbound media after ordinary STOP');
      assert.equal(gate.status().opens, cycle, 'idle delay cannot reopen source');
      await assert.rejects(live.prepare({...prepared, sessionID: 'unarmed-reopen'}), /prepare-not-admitted/);
      assert.equal(gate.status().opens, cycle, 'consumed arm cannot silently reopen');
      if (packetError) throw packetError;
      const video = packets[0].map(bytes => RtpPacket.deSerialize(bytes));
      const audioPackets = packets[1].map(bytes => RtpPacket.deSerialize(bytes));
      verifySequence(video);
      verifySequence(audioPackets);
      const frameGapsMs = timestampGaps(video.filter(packet => packet.header.marker), 90_000);
      const audioGapsMs = timestampGaps(audioPackets, 24_000);
      assert.ok(frameGapsMs.every(gap => gap > 0 && gap <= 200), 'video advances with no gap longer than three frame intervals');
      assert.ok(audioGapsMs.every(gap => gap === 20), 'classic 24 kHz HomeKit timestamps retain every 20 ms audio packet');
      const videoSpanMs = frameGapsMs.reduce((sum, gap) => sum + gap, 0);
      const audioSpanMs = audioGapsMs.reduce((sum, gap) => sum + gap, 0);
      if (cycle === 2) {
        assert.ok(videoSpanMs >= 9700, 'reopened video has almost ten seconds of flowing media');
        assert.ok(audioSpanMs >= reopenDurationMs, 'reopened audio has at least ten seconds of continuous timestamps');
      }
      const lastCompleteFrame = video.findLastIndex(packet => packet.header.marker);
      await writeFile(join(dir, `video-${cycle}.h264`), annexB(packets[0].slice(0, lastCompleteFrame + 1)));
      await writeFile(join(dir, `audio-${cycle}.ogg`), opusOgg(audioPackets.map(packet => packet.payload)));
      await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', join(dir, `video-${cycle}.h264`),
        '-fps_mode', 'passthrough', '-vf', 'scale=320:180', '-pix_fmt', 'gray', '-f', 'rawvideo', join(dir, `video-${cycle}.gray`)], {timeout: 5000});
      await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-c:a', 'libopus', '-i', join(dir, `audio-${cycle}.ogg`),
        '-ac', '1', '-ar', '24000', '-f', 's16le', join(dir, `audio-${cycle}.pcm`)], {timeout: 5000});
      const pixels = await readFile(join(dir, `video-${cycle}.gray`)), frameBytes = 320 * 180;
      assert.equal(pixels.length, receivedVideoFrames * frameBytes, 'each complete received frame decodes');
      for (let frame = 15; frame < receivedVideoFrames; frame += 15) {
        const current = pixels.subarray(frame * frameBytes, (frame + 1) * frameBytes);
        const previous = pixels.subarray((frame - 15) * frameBytes, (frame - 14) * frameBytes);
        assert.ok(!current.equals(previous), 'the generated moving image keeps changing throughout playback');
      }
      const probe = await exec('/usr/bin/ffprobe', ['-v', 'error', '-show_frames',
        '-show_entries', 'frame=width,height,key_frame', '-of', 'json', join(dir, `video-${cycle}.h264`)], {timeout: 5000});
      const frames = JSON.parse(probe.stdout).frames as {width: number; height: number; key_frame: number}[];
      assert.equal(frames.length, receivedVideoFrames);
      const keyframes = frames.filter(frame => frame.key_frame === 1).length;
      const decodedFullSize = frames.filter(frame => frame.width === 320 && frame.height === 180).length;
      const decodedReducedSize = frames.filter(frame => frame.width === 160 && frame.height === 90).length;
      assert.equal(decodedFullSize + decodedReducedSize, frames.length, 'every frame follows the requested geometry');
      if (cycle === 2) {
        assert.ok(decodedFullSize >= 20 && decodedReducedSize >= 90, 'both resolutions decode around the real quality change');
        assert.ok(keyframes >= 5, 'reopened playback decodes across multiple GOPs');
      }
      const audio = await readFile(join(dir, `audio-${cycle}.pcm`));
      assert.equal(audio.length / 2, audioPackets.length * 480, 'every 20 ms packet yields the expected sample count');
      let clipped = 0, sum = 0;
      for (let sample = 0; sample < audio.length / 2; sample++) {
        const value = audio.readInt16LE(sample * 2);
        if (Math.abs(value) >= 32767) clipped++;
        sum += value ** 2;
        if ((sample + 1) % 24_000 === 0) {
          assert.ok(Math.sqrt(sum / 24_000) > 500, 'the generated signal remains audible in every full second');
          sum = 0;
        }
      }
      assert.equal(clipped, 0);
      results.push({cycle, sourceOpens: gate.status().opens, receivedVideoPackets: packets[0].length, receivedAudioPackets: packets[1].length,
        authenticated: authenticationChecked, senderReports: reports, decodedVideoFrames: frames.length, keyframes,
        decodedFullSize, decodedReducedSize, decodedAudioSamples: audio.length / 2,
        audioClippedSamples: clipped, audioWireClockHz: 24000, videoSpanMs, audioSpanMs, maximumVideoGapMs: Math.max(...frameGapsMs),
        stopMs, startToStopMs: stopAt - requestedAt, acceptedStartToStopMs: stopAt - acceptedAt,
        workerExitObserved: exit.exitObserved, workerGroupIdle: exit.groupIdle, sourceOwned: gate.status().sourceOwned,
        liveSessions: live.status().sessions, autoReopened: false});
      control.disarm(); await Promise.all(receivers.map(close));
    }
    control.arm('live', sessionMs);
    const third = director.request({id: 'forbidden-third-source', cameraId: '123', purpose: 'viewer',
      expiresAtMs: performance.now() + 1000, policyAllowed: true});
    await assert.rejects(third.ready, /open-budget-exhausted/);
    assert.equal(handles.length, 2); assert.equal(gate.status().opens, 2); assert.equal(base.proveIdle(), true);
    assert.equal(feedFailed, false); assert.equal(retiredSessions.length, 2);
    assert.equal(metrics.rows.filter(row => row.stage === 'live.stop.accepted').length, 2);
    assert.equal(metrics.rows.filter(row => row.stage === 'live.reconfigure.applied').length, 1);
    assert.equal(metrics.rows.some(row => row.stage === 'source.live_failure' || row.stage === 'source.live_cancelled'), false);
    await mkdir(new URL('../evidence/live-readiness-2026-11-20/', import.meta.url), {recursive: true});
    await writeFile(new URL('../evidence/live-readiness-2026-11-20/worker-sustained-reopen.json', import.meta.url), JSON.stringify({
      synthetic: true, scope: 'Generated media through actual guarded workers/FFmpeg, delegate STOP callbacks and authenticated loopback output; no Ring, Apple hardware, recording or production access',
      normalStopCallbackAccepted: 2, independentlyArmedSources: 2, thirdSourceDenied: true, noAutomaticReopen: true,
      noRecordingOwner: true, noMediaPathChanges: true, minimumReopenDurationMs: reopenDurationMs, runs: results,
      limitations: ['Generated decode and cleanup are not Apple Home close/reopen playback proof.', 'Natural environmental listening quality was not tested by a generated sine wave.'],
    }, null, 2) + '\n');
  } finally {
    await live.close(); await director.shutdown(); control.stop();
    await Promise.allSettled(producerClosures.map(closeProducer => closeProducer()));
    await Promise.all(sockets.map(close)); await rm(dir, {recursive: true, force: true});
  }
});

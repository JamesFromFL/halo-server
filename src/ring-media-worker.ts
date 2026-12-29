import { Socket } from 'node:net';
import { isDeepStrictEqual } from 'node:util';
import { RingCamera } from 'ring-client-api';
import type { CameraData } from 'ring-client-api';
import type { RingRestClient } from 'ring-client-api/rest-client';
import { appApi } from 'ring-client-api/rest-client';
import { useLogger } from 'ring-client-api/util';
import { EMPTY, Subject } from 'rxjs';
import { spawn } from 'node:child_process';
import { WorkerRpc } from './worker-rpc.ts';
import { encoderTimeLeft } from './recording-deadline.ts';
import { ReceivedMedia } from './media/received-media.ts';
import type { LiveMediaRequest, LiveBranch, RecordingBranch } from './media/received-media.ts';
import type { RingMediaSession } from './ring-source.ts';
import type { RecordingChunk, RecordingSourceRequest } from './homekit.ts';
import type { ReconfigureStreamRequest } from '@homebridge/hap-nodejs';
import { SourceProbe } from './source-probe.ts';
import { DeliveryProbe } from './delivery-probe.ts';
import { RingMediaPeer, parseRingAnswer, waitForObservedAudio } from './ring-peer.ts';
import { mediaFailureReason, isMediaCancellationReason } from './media-failure.ts';

const cameraId = process.env.HALO_CAMERA_ID;
const kind = process.env.HALO_CAPTURE_KIND;
if (!cameraId || !/^[1-9]\d{0,15}$/.test(cameraId) || !['physical', 'synthetic'].includes(kind ?? '')) throw new Error('guarded-worker-required');
useLogger({ logInfo() {}, logError() {} });
let session: RingMediaSession | undefined; let camera: RingCamera | undefined;
let peer: RingMediaPeer | undefined;
let media: ReceivedMedia | undefined; let live: LiveBranch | undefined; let initialized = false;
interface LiveIdentity {viewerId: string; sessionID: string; intentional: boolean; reported?: Promise<void>; notified: boolean; cancelledReported: boolean}
let liveIdentity: LiveIdentity | undefined;
let liveOpening: {abort: AbortController; cancelled: boolean; task: Promise<void>} | undefined;
let ownerCancelled = false;
let recording: RecordingBranch | undefined; let selection: unknown;
let recordIterator: AsyncIterator<RecordingChunk> | undefined;
let recordingClaimed = false; let nextPending = false;
let finishTimer: NodeJS.Timeout | undefined;
let recordingOpening = false; let recordingSetup: Promise<void> | undefined;
let recordFailure = false; let recordDone = false;
let queue: RecordingChunk[] = []; let queuedBytes = 0;
let waiter: { resolve(value: IteratorResult<RecordingChunk>): void; reject(error: Error): void } | undefined;
const abort = new AbortController();
const subscriptions: { unsubscribe(): void }[] = [];
let probe: SourceProbe | undefined;
let deliveryProbe: DeliveryProbe | undefined;
let recordingAudioActive = false;
let audioObserved:Promise<void>|undefined;
let sourceStartedAt = performance.now();
const rpc = new WorkerRpc(new Socket({ fd: 3, readable: true, writable: true }), () => { void shutdown(); });
let lastMediaFailure: {code: string; reason: string; durationMs: number} | undefined;
let lastMediaCancellation: {code: 'live_cancelled'; durationMs: number} | undefined;
const stage = (code: string, reason?: string): Promise<void> => rpc.closed ? Promise.resolve()
  : rpc.call('stage', { code, durationMs: performance.now() - sourceStartedAt, ...(reason ? {reason} : {}) }, 1000).then(() => {}, () => {});
async function reportMediaFailure(code: string, error: unknown): Promise<void> {
  const reason = mediaFailureReason(error);
  lastMediaFailure = {code, reason, durationMs: performance.now() - sourceStartedAt};
  // Acknowledge this content-free stage before the failed owner can release the
  // source. Otherwise a fast retirement could lose the only startup diagnosis.
  await stage(code, reason);
}
async function reportLiveFailure(identity: LiveIdentity, code: 'live_failure' | 'reconfigure_failure', failure: unknown, notify = false): Promise<void> {
  if (identity.intentional || ownerCancelled || abort.signal.aborted) return;
  const reason = mediaFailureReason(failure);
  await (identity.reported ??= reportMediaFailure(code, failure));
  if (notify && !identity.notified && liveIdentity === identity && !identity.intentional && !ownerCancelled && !abort.signal.aborted) {
    identity.notified = true;
    // Fixed reason + exact per-view capability only. Parent release targets this
    // viewer, never the shared Ring source or an unrelated recording owner.
    await rpc.call('liveEnded', {viewerId: identity.viewerId, sessionID: identity.sessionID, reason}, 1000).catch(() => {});
  }
}
async function reportLiveCancellation(identity: LiveIdentity): Promise<void> {
  if (identity.cancelledReported) return; identity.cancelledReported = true;
  lastMediaCancellation = {code: 'live_cancelled', durationMs: performance.now() - sourceStartedAt};
  await stage('live_cancelled');
}
const bootstrap = setTimeout(() => { void shutdown(); }, 5000);
let closing: Promise<void> | undefined;
function shutdown(explicitOwnerCancellation = false): Promise<void> {
  if (explicitOwnerCancellation && !closing) {
    ownerCancelled = true;
    if (liveIdentity) liveIdentity.intentional = true;
    if (liveOpening) {liveOpening.cancelled = true; liveOpening.abort.abort();}
  }
  return closing ??= (async () => {
    clearTimeout(bootstrap); clearTimeout(finishTimer); abort.abort(); stage('stopping');
    for (const subscription of subscriptions) subscription.unsubscribe();
    try { session?.stop(); } catch { /* independent guard still retires this process */ }
    camera?.disconnect();
    try { await media?.close(); await peer?.closeAndWait(); await probe?.close(); await deliveryProbe?.close(); } finally { process.exit(0); }
  })();
}
process.on('SIGTERM', () => { void shutdown(true); });
process.on('SIGINT', () => { void shutdown(true); });
process.on('uncaughtException', () => { void shutdown(); });
process.on('unhandledRejection', () => { void shutdown(); });

rpc.handle('open', async body => {
  if (initialized) throw new Error('already-initialized'); initialized = true; clearTimeout(bootstrap);
  const input = body as { data: CameraData; isDoorbot: boolean; recording?: Omit<RecordingSourceRequest, 'signal'>; diagnostic?: { runId: string; ticketId: number }; syntheticAnswer?:string };
  if (!input?.data || String(input.data.id) !== cameraId || typeof input.isDoorbot !== 'boolean') throw new Error('camera-scope');
  if(input.syntheticAnswer!==undefined&&(kind!=='synthetic'||typeof input.syntheticAnswer!=='string'))throw new Error('synthetic-source-scope');
  const fixtureDescription=input.syntheticAnswer===undefined?undefined:parseRingAnswer(input.syntheticAnswer);
  const started = sourceStartedAt = performance.now();
  probe = new SourceProbe({ diagnostic: input.diagnostic });
  // The parent grants diagnostics only to the first actual source ticket. This
  // observer never creates a viewer, recording branch, or camera connection.
  deliveryProbe = input.diagnostic ? new DeliveryProbe({diagnostic: input.diagnostic}) : undefined;
  if (kind === 'physical') {
    const rest = { onSession: EMPTY, request: (request: { url: string; method?: string }) => {
      // Event subscriptions are already owned by the independent account worker.
      if (request.method === 'POST' && /\/doorbots\/[1-9]\d*\/(subscribe|motions_subscribe)$/.test(request.url)) return Promise.resolve({});
      if (request.method !== 'POST' || request.url !== appApi('clap/ticket/request/signalsocket')) throw new Error('media-rest-scope');
      return rpc.call('signalling', { cameraId });
    } } as unknown as RingRestClient;
    camera = new RingCamera(input.data, input.isDoorbot, rest, true);
    peer = new RingMediaPeer({ authorized: true });
    subscriptions.push(peer.onVideoRtcp.subscribe(packet=>{const data=packet.serialize();probe?.observeClock('video',data);media?.pushVideoRtcp(data);}),
      peer.onAudioRtcp.subscribe(packet=>{const data=packet.serialize();probe?.observeClock('audio',data);media?.pushAudioRtcp(data);}));
    stage('sdk_open');
    const sdk = await camera.startLiveCall({ createPeerConnection: () => peer! });
    // Ring's public custom-peer path intentionally leaves SDK RTP observables empty.
    // Forward our public peer's received RTP+RTCP while retaining SDK signalling/lifecycle.
    session = { onCallEnded: sdk.onCallEnded, onVideoRtp: peer.onVideoRtp, onAudioRtp: peer.onAudioRtp,
      isUsingOpus: sdk.isUsingOpus, stop: () => sdk.stop(), requestKeyFrame: () => peer?.requestKeyFrame(), sendAudioPacket: () => { throw new Error('talkback-disabled'); } };
  } else {
    const ended = new Subject<void>(), video = new Subject<any>(), audio = new Subject<any>();
    session = { onCallEnded: ended as any, onVideoRtp: video, onAudioRtp: audio, isUsingOpus: Promise.resolve(true),
      stop: () => ended.next(), requestKeyFrame() {}, sendAudioPacket() {} };
    // Synthetic test injection is accepted only by a guard launched in the private network namespace.
    rpc.handle('feed', body => {
      const packet = body as { kind: string; data: Buffer };
      if (!Buffer.isBuffer(packet?.data) || packet.data.length < 12 || packet.data.length > 65507) throw new Error('invalid-fixture-rtp');
      if (packet.kind === 'videoRtcp' || packet.kind === 'audioRtcp') {
        if (!media) throw new Error('media-not-ready');
        const track = packet.kind === 'videoRtcp' ? 'video' : 'audio';
        probe?.observeClock(track, packet.data);
        if (track === 'video') media.pushVideoRtcp(packet.data); else media.pushAudioRtcp(packet.data);
        return;
      }
      const stream = packet.kind === 'video' ? video : packet.kind === 'audio' ? audio : undefined;
      if (!stream) throw new Error('invalid-fixture-kind');
      stream.next({ serialize: () => packet.data });
    });
    rpc.handle('fixtureFault', body => {
      const fault = (body as { kind: string })?.kind;
      if (fault === 'identity') return {pid: process.pid};
      if (fault === 'orphan') {
        const child = spawn(process.execPath, ['-e', 'process.on("SIGTERM",()=>{});setInterval(()=>{},1000)'],
          { detached: false, stdio: 'ignore', env: {} });
        return { pid: process.pid, descendant: child.pid };
      }
      if (fault !== 'busy') throw new Error('unknown-fixture-fault');
      process.removeAllListeners('SIGTERM'); process.on('SIGTERM', () => {});
      setTimeout(() => { for (;;) { /* blocked decoder simulation */ } }, 20);
      return { pid: process.pid };
    });
    rpc.handle('fixtureFinishRecording', async () => { if (!recording) throw new Error('no-recording'); await recording.finish(); });
  }
  const pending: { kind: 'video' | 'audio'; data: Buffer; at: number }[] = [];
  let bytes = 0; let firstVideo: Buffer | undefined; let firstAudio: Buffer | undefined;
  let firstVideoMs: number | undefined; let firstAudioMs: number | undefined;
  let audioReady!:()=>void;audioObserved=new Promise<void>(resolve=>{audioReady=resolve;});
  let ready!: () => void;
  const received = new Promise<void>(resolve => { ready = resolve; });
  const ingest = (kind: 'video' | 'audio', packet: { serialize(): Buffer }) => {
    if (kind === 'audio' && media?.options.audio.codec === 'disabled') return;
    const data = packet.serialize();
    if (data.length < 12 || data.length > 65507) { void shutdown(); return; }
    probe?.push(kind, data);
    if (kind === 'video' && !firstVideo) { firstVideo = data; firstVideoMs = performance.now() - started; stage('first_video'); }
    if (kind === 'audio' && !firstAudio) {
      firstAudio = data; firstAudioMs = performance.now() - started;
      if(media){
        const videoPayloadType=media.options.video.payloadType,audioPayloadType=data[1]&127;
        const actual=peer?peer.receivedDescription(videoPayloadType,audioPayloadType).audio:
          input.syntheticAnswer?parseRingAnswer(input.syntheticAnswer,{videoPayloadType,audioPayloadType}).audio:media.options.audio;
        if(actual.payloadType!==audioPayloadType)throw new Error('received-source-does-not-match-negotiation');
        media.selectAudioFormat(actual);
      }
      audioReady();stage('first_audio');
    }
    if (media) { if (kind === 'video') media.pushVideo(data); else media.pushAudio(data); }
    else {
      const at = performance.now(); pending.push({ kind, data: Buffer.from(data), at }); bytes += data.length;
      while (pending.length > 256 || bytes > 2 * 1024 * 1024 || at - pending[0].at > 250) bytes -= pending.shift()!.data.length;
    }
    if (firstVideo) ready();
  };
  subscriptions.push(session.onCallEnded.subscribe(() => { void shutdown(); }),
    session.onVideoRtp.subscribe(packet => ingest('video', packet)), session.onAudioRtp.subscribe(packet => ingest('audio', packet)));
  await session.isUsingOpus;
  stage('answer');
  // For offline capture ownership tests initialization must not require real media.
  if (kind === 'synthetic') {
    const description=fixtureDescription??{video:{payloadType:96},audio:{codec:'opus' as const,payloadType:97,channels:2 as const}};
    const actual=firstAudio&&input.syntheticAnswer?parseRingAnswer(input.syntheticAnswer,{videoPayloadType:description.video.payloadType,audioPayloadType:firstAudio[1]&127}):description;
    media = new ReceivedMedia({ ...actual, deliveryProbe,
      requestKeyFrame: () => session?.requestKeyFrame() });
    if(firstAudio)media.selectAudioFormat(actual.audio);
  } else {
    await received;
    const description = peer!.receivedDescription(firstVideo![1] & 127, firstAudio && (firstAudio[1] & 127));
    if ((firstVideo![1] & 127) !== description.video.payloadType || firstAudio && (firstAudio[1] & 127) !== description.audio.payloadType)
      throw new Error('received-source-does-not-match-negotiation');
    media = new ReceivedMedia({ ...description, deliveryProbe,
      requestKeyFrame: () => session?.requestKeyFrame() });
    if(firstAudio)media.selectAudioFormat(description.audio);
    for (const packet of pending) if (performance.now() - packet.at <= 250) {
      if (packet.kind === 'video') media.pushVideo(packet.data); else media.pushAudio(packet.data);
    }
    // Early sender reports were already observed at receipt. Replay their mapping
    // to the newly constructed media fanout without falsifying another arrival.
    const clocks = peer!.sourceClocks;
    if (clocks.video) media.pushVideoRtcp(clocks.video);
    if (clocks.audio) media.pushAudioRtcp(clocks.audio);
  }
  if (input.recording) await beginRecording(input.recording);
  return { usingOpus: media.options.audio.codec === 'opus', audioReceived: !!firstAudio, sourceReadyMs: performance.now() - started, firstVideoMs, firstAudioMs,
    videoMode: 'negotiated-transcode-until-source-qualified' };
});

async function beginRecording(request: Omit<RecordingSourceRequest, 'signal'>): Promise<void> {
  const task = (recordingSetup ?? Promise.resolve()).then(() => beginRecordingNow(request));
  recordingSetup = task;
  try { await task; }
  catch (error) { await reportMediaFailure('recording_failure', error); throw error; }
  finally { if (recordingSetup === task) recordingSetup = undefined; }
}
async function beginRecordingNow(request: Omit<RecordingSourceRequest, 'signal'>): Promise<void> {
  if (!media) throw new Error('media-not-ready');
  if (request.audioActive) {
    if (media.options.audio.codec === 'disabled') throw new Error('source-audio-unavailable');
    if (!audioObserved) throw new Error('media-not-ready');
    await waitForObservedAudio(audioObserved, abort.signal);
  }
  const nextSelection = { configuration: request.configuration, audioActive: request.audioActive };
  if (recording && isDeepStrictEqual(selection, nextSelection)) {
    if (recordDone || recordFailure || recording.proveClosed()) throw new Error('prepared-recording-exhausted');
    return;
  }
  if (recordingClaimed) throw new Error('recording-already-owned');
  await recording?.close();
  queue = []; queuedBytes = 0; recordFailure = false; recordDone = false; selection = structuredClone(nextSelection);
  recording = await media.recording({ ...request, signal: abort.signal }, 25_000);
  recordingAudioActive = request.audioActive;
  recordIterator = recording[Symbol.asyncIterator]();
  const iterator = recordIterator;
  const current = recording;
  void (async () => {
    try {
      for (;;) {
        const value = await iterator.next();
        if (current !== recording) return;
        if (value.done) { recordDone = true; waiter?.resolve({ done: true, value: undefined }); waiter = undefined; return; }
        if (waiter) { const w = waiter; waiter = undefined; w.resolve(value); continue; }
        if (queue.length >= 12 || queuedBytes + value.value.data.length > 32 * 1024 * 1024) throw new Error('posttrigger-staging-budget');
        queue.push(value.value); queuedBytes += value.value.data.length;
      }
    } catch {
      if (current !== recording) return;
      recordFailure = true; waiter?.reject(new Error('recording-failed')); waiter = undefined;
      await current.close();
    }
  })();
}
rpc.handle('recordingOpen', async body => {
  if (recordingClaimed || recordingOpening) throw new Error('recording-already-owned');
  recordingOpening = true;
  try {
    const request = body as Omit<RecordingSourceRequest, 'signal'> & {deadlineNs: string};
    // Low-level synthetic fixtures may own their own explicit finish. Every
    // guarded request, including adoption of a prepared encoder, has a deadline.
    const bounded = kind !== 'synthetic' || request.deadlineNs !== undefined;
    if (bounded) encoderTimeLeft(request.deadlineNs);
    await beginRecording(request);
    const branch = recording!;
    if (bounded) {
      // Never reset the branch's own 25 s limit. Charge all setup time against
      // the same hard stop and flush before the last consumer is revoked.
      let remaining: number;
      try { remaining = encoderTimeLeft(request.deadlineNs); }
      catch (error) { await branch.close(); throw error; }
      finishTimer = setTimeout(() => {
        if (recordingClaimed && recording === branch) void branch.finish().catch(() => {});
      }, remaining);
    }
    recordingClaimed = true;
  }
  finally { recordingOpening = false; }
});
rpc.handle('recordingPrepare', async body => { await beginRecording(body as Omit<RecordingSourceRequest, 'signal'>); });
rpc.handle('recordingCancelPrepared', async body => {
  await recordingSetup?.catch(() => {});
  if (recordingClaimed || !recording || !isDeepStrictEqual(selection, body)) return;
  const current = recording; recording = undefined; queue = []; queuedBytes = 0; recordDone = true;
  await current.close();
});
rpc.handle('recordingNext', async () => {
  if (!recordingClaimed || nextPending) throw new Error('recording-not-owned');
  nextPending = true;
  try {
    if (recordFailure) throw new Error('recording-failed');
    const value = queue.shift();
    let result: IteratorResult<RecordingChunk>;
    if (value) { queuedBytes -= value.data.length; result = { done: false, value }; }
    else if (recordDone) result = { done: true, value: undefined };
    else result = await new Promise<IteratorResult<RecordingChunk>>((resolve, reject) => { waiter = { resolve, reject }; });
    // Tap actual returned HDS demand, never event preparation or a background
    // encoder's staged output. Only complete validated init/fragments are copied.
    if (!result.done) deliveryProbe?.recording.push(result.value, recordingAudioActive);
    return result;
  } finally { nextPending = false; }
});
rpc.handle('recordingClose', async () => {
  await recordingSetup?.catch(() => {});
  clearTimeout(finishTimer); recordingClaimed = false; const current = recording; recording = undefined;
  queue = []; queuedBytes = 0; recordDone = true; waiter?.resolve({ done: true, value: undefined }); waiter = undefined;
  await current?.close();
});
rpc.handle('liveStart', async body => {
  const input = body as {viewerId: string; request: LiveMediaRequest};
  if (!input || typeof input.viewerId !== 'string' || !/^[a-f0-9-]{36}$/.test(input.viewerId) ||
      typeof input.request?.selected?.sessionID !== 'string' || !input.request.selected.sessionID || input.request.selected.sessionID.length > 128)
    throw new Error('live-not-available');
  if (!media || live || liveOpening || liveIdentity) {
    const failure = new Error('live-not-available'); await reportMediaFailure('live_failure', failure); throw failure;
  }
  const identity: LiveIdentity = {viewerId: input.viewerId, sessionID: input.request.selected.sessionID, intentional: false, notified: false, cancelledReported: false};
  liveIdentity = identity;
  const opening = {abort: new AbortController(), cancelled: false, task: Promise.resolve()};
  liveOpening = opening;
  const signal = AbortSignal.any([abort.signal, opening.abort.signal]);
  opening.task = (async () => {
    try {
      // live() waits for actual incoming RTP and both reports in one bounded
      // interval. Never downgrade the controller's explicit Opus selection.
      if (signal.aborted) throw new Error('live-operation-canceled');
      if (!media || live) throw new Error('live-not-available');
      const branch = await media.live(input.request, signal);
      if (signal.aborted) {await branch.close(); throw new Error('live-operation-canceled');}
      live = branch;
      void branch.failure.then(reason => {
        if (live !== branch || liveIdentity !== identity || identity.intentional) return;
        return reportLiveFailure(identity, 'live_failure', new Error(reason), true);
      }).catch(() => {});
    } catch (failure) {
      // Only an explicit owner action marks cancellation. An aborted signal from
      // Ring ending, an encoder fault, or a relay failure remains a real failure.
      if ((opening.cancelled || ownerCancelled) && isMediaCancellationReason(failure)) {
        await reportLiveCancellation(identity);
      } else await reportLiveFailure(identity, 'live_failure', failure);
      throw failure;
    } finally {if (liveOpening === opening) liveOpening = undefined;}
  })();
  return opening.task;
});
rpc.handle('liveReconfigure', async body => {
  const identity = liveIdentity;
  try { if (!live || !identity) throw new Error('live-not-owned'); await live.reconfigure(body as ReconfigureStreamRequest); }
  catch (error) {
    if (identity && (identity.intentional || ownerCancelled) && isMediaCancellationReason(error)) await reportLiveCancellation(identity);
    else if (identity) await reportLiveFailure(identity, 'reconfigure_failure', error);
    else await reportMediaFailure('reconfigure_failure', error);
    throw error;
  }
});
rpc.handle('liveClose', async body => {
  const requested = body as {viewerId: string; sessionID: string};
  const identity = liveIdentity;
  if (!identity || requested?.viewerId !== identity.viewerId || requested.sessionID !== identity.sessionID)
    return {viewerId: requested?.viewerId, closed: false};
  identity.intentional = true;
  const opening = liveOpening;
  if (opening) {opening.cancelled = true; opening.abort.abort();}
  const current = live; live = undefined;
  await Promise.all([current?.close(), opening?.task.catch(() => {})]);
  if (current && !current.proveClosed()) throw new Error('live-closure-unproved');
  if (liveIdentity === identity) liveIdentity = undefined;
  return {viewerId: identity.viewerId, closed: true};
});
rpc.handle('status', () => ({ initialized, media: !!media, liveStarting: !!liveOpening, live: live?.stats(), recording: recording?.stats(), queuedBytes, recordingClaimed,
  lastMediaFailure, lastMediaCancellation,
  source: probe?.report(), sourceFormat: media && { video: media.options.video, audio: media.options.audio },
  delivery: deliveryProbe?.report(),
  worker: { cpu: process.cpuUsage(), rssBytes: process.memoryUsage().rss } }));
rpc.handle('shutdown', () => { setImmediate(() => { void shutdown(true); }); });

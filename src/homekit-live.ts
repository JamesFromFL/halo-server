import { isIP } from 'node:net';
import { randomInt } from 'node:crypto';
import type {
  CameraStreamingDelegate, CameraStreamingOptions, PrepareStreamRequest, PrepareStreamResponse,
  PrepareStreamCallback, StartStreamRequest, ReconfigureStreamRequest, StreamingRequest,
  StreamRequestCallback, SnapshotRequest, SnapshotRequestCallback,
} from '@homebridge/hap-nodejs';
import { liveMediaSelection } from './media/capabilities.ts';
import { SafetyError, systemClock } from './safety.ts';
import type { Clock } from './safety.ts';
import type { SessionDirector, ConsumerHandle, SourceHandle } from './sessions.ts';

/** Explicit one-camera grant. Addresses are exact literals, never DNS or CIDRs. */
export interface HomeKitNetworkGrant {
  mode: 'offline' | 'approved-lan';
  cameraId: string;
  expiresAtMs: number;
  maximumSessionMs: number;
  localAddresses: string[];
  controllerAddresses: string[];
}
export interface HomeKitLivePorts { video: number; audio: number; close(): Promise<void> }
export interface HomeKitLiveSender {
  /** Resolves on a genuine output failure, never on intentional close. */
  readonly failure?: Promise<string>;
  /** Must preserve the established RTP/SRTP state; otherwise reject explicitly. */
  reconfigure(request: ReconfigureStreamRequest, signal: AbortSignal): Promise<void>;
  close(): Promise<void>;
  proveClosed(): boolean | Promise<boolean>;
}
export interface HomeKitLiveSendRequest {
  source: SourceHandle;
  prepared: PrepareStreamRequest;
  selected: StartStreamRequest;
  local: { video: number; audio: number };
  ssrc: { video: number; audio: number };
  deadlineMs: number;
}
export interface HomeKitLiveFactory {
  reserve(request: { address: string; addressVersion: 'ipv4'; signal: AbortSignal }): Promise<HomeKitLivePorts>;
  start(request: HomeKitLiveSendRequest, signal: AbortSignal): Promise<HomeKitLiveSender>;
}
type LiveOperation = 'snapshot' | 'prepare' | 'start' | 'reconfigure' | 'stop';
export type HomeKitLiveLifecycleStage = `live.${LiveOperation}.${'received' | 'accepted' | 'rejected'}`;
const lifecycleRejectionCodes = ['homekit-grant-invalid', 'homekit-grant-address-invalid', 'homekit-live-denied',
  'homekit-live-destination-denied', 'homekit-live-transport-invalid', 'homekit-live-busy', 'homekit-live-cancelled',
  'homekit-live-ports-invalid', 'homekit-live-selection-unsupported', 'homekit-live-not-prepared', 'homekit-live-not-running',
  'homekit-live-cleanup-unproved', 'homekit-live-operation-timeout', 'closed', 'cleanup-unproved', 'source-closing',
  'circuit-open', 'policy-denied', 'invalid-consumer', 'duplicate-consumer', 'identity-capacity',
  'homekit-live-prepare-not-admitted', 'homekit-live-controller-stop-unproved'] as const;
export type HomeKitLiveLifecycleReason = typeof lifecycleRejectionCodes[number] | 'controller-request' | 'completed' |
  'snapshot-unavailable' | 'operation-failed';
function lifecycleRejection(error: unknown): HomeKitLiveLifecycleReason {
  return error instanceof SafetyError && lifecycleRejectionCodes.includes(error.code as typeof lifecycleRejectionCodes[number])
    ? error.code as typeof lifecycleRejectionCodes[number] : 'operation-failed';
}
interface Run {
  request: PrepareStreamRequest;
  abort: AbortController;
  ports?: HomeKitLivePorts;
  ssrc: { video: number; audio: number };
  timer?: unknown;
  owner?: ConsumerHandle;
  sender?: HomeKitLiveSender;
  selected?: StartStreamRequest;
  preparing?: Promise<void>;
  starting?: Promise<void>;
  changing?: Promise<void>;
  stopping?: Promise<void>;
}
const validPort = (value: number) => Number.isInteger(value) && value >= 1024 && value <= 65535;
const privateIPv4 = (ip: string) => {
  if (isIP(ip) !== 4) return false;
  const [a, b] = ip.split('.').map(Number);
  return a === 10 || a === 192 && b === 168 || a === 172 && b >= 16 && b <= 31;
};
export function validateHomeKitGrant(grant: HomeKitNetworkGrant, cameraId: string, now: number): void {
  if (!grant || grant.cameraId !== cameraId || !cameraId ||
      !['offline', 'approved-lan'].includes(grant.mode) ||
      !Number.isFinite(grant.expiresAtMs) || grant.expiresAtMs <= now ||
      !Number.isFinite(grant.maximumSessionMs) || grant.maximumSessionMs <= 0 || grant.maximumSessionMs > 120_000) {
    throw new SafetyError('homekit-grant-invalid');
  }
  for (const addresses of [grant.localAddresses, grant.controllerAddresses]) {
    if (!Array.isArray(addresses) || addresses.length < 1 || addresses.length > 16 ||
        addresses.some(ip => grant.mode === 'offline' ? ip !== '127.0.0.1' : !privateIPv4(ip))) {
      throw new SafetyError('homekit-grant-address-invalid');
    }
  }
}
function copyPrepare(request: PrepareStreamRequest): PrepareStreamRequest {
  return { ...request, video: { ...request.video, srtp_key: Buffer.from(request.video.srtp_key), srtp_salt: Buffer.from(request.video.srtp_salt) },
    audio: { ...request.audio, srtp_key: Buffer.from(request.audio.srtp_key), srtp_salt: Buffer.from(request.audio.srtp_salt) } };
}

/** Actual factory-driven HAP delegate. No default factory and no synthetic input. */
export class HomeKitLiveDelegate implements CameraStreamingDelegate {
  private readonly options: {
    director: SessionDirector; cameraId: string; grant: HomeKitNetworkGrant; capabilities: CameraStreamingOptions;
    factory: HomeKitLiveFactory; clock?: Clock; mediaAllowed?: () => boolean; cleanupTimeoutMs?: number;
    observe?: (stage: HomeKitLiveLifecycleStage, reason: HomeKitLiveLifecycleReason) => void;
    /** Read-only, deny-only admission before allocating prepared transport resources. */
    prepareAllowed?: () => boolean;
    /** Synchronous exact-session retirement, e.g. CameraController.forceStopStreamingSession. Never writes privacy. */
    onSessionClosed?: (sessionID: string) => void;
  };
  private readonly clock: Clock;
  private readonly cleanupMs: number;
  private runs = new Map<string, Run>();
  private closed = false;
  private quarantined = false;
  private closing?: Promise<void>;
  private serial = 0;

  constructor(options: HomeKitLiveDelegate['options']) {
    this.options = { ...options, grant: structuredClone(options.grant), capabilities: structuredClone(options.capabilities) };
    this.clock = options.clock ?? systemClock;
    this.cleanupMs = options.cleanupTimeoutMs ?? 3000;
    if (!Number.isFinite(this.cleanupMs) || this.cleanupMs <= 0 || this.cleanupMs > 3000) throw new SafetyError('invalid-live-cleanup-limit');
    validateHomeKitGrant(this.options.grant, options.cameraId, this.clock.now());
  }
  private allowed(): void {
    validateHomeKitGrant(this.options.grant, this.options.cameraId, this.clock.now());
    if (this.closed || this.quarantined || this.options.mediaAllowed?.() === false) throw new SafetyError('homekit-live-denied');
  }
  private observe(stage: HomeKitLiveLifecycleStage, reason: HomeKitLiveLifecycleReason): void {
    try {this.options.observe?.(stage, reason);} catch { /* diagnostics cannot change admission or cleanup */ }
  }
  private allowedPrepare(): void {
    this.allowed();
    if (this.options.prepareAllowed && this.options.prepareAllowed() !== true) throw new SafetyError('homekit-live-prepare-not-admitted');
  }
  handleSnapshotRequest(_request: SnapshotRequest, callback: SnapshotRequestCallback): void {
    // Snapshot polling must never start a Ring live call.
    this.observe('live.snapshot.received', 'controller-request');
    this.observe('live.snapshot.rejected', 'snapshot-unavailable');
    callback(new Error('snapshot-unavailable'));
  }
  prepareStream(request: PrepareStreamRequest, callback: PrepareStreamCallback): void {
    this.observe('live.prepare.received', 'controller-request');
    void this.prepare(request).then(result => {
      this.observe('live.prepare.accepted', 'completed'); callback(undefined, result);
    }, error => {
      this.observe('live.prepare.rejected', lifecycleRejection(error)); callback(new Error('homekit-live-prepare-rejected'));
    });
  }
  handleStreamRequest(request: StreamingRequest, callback: StreamRequestCallback): void {
    const kind = request.type === 'start' ? 'start' : request.type === 'reconfigure' ? 'reconfigure' : 'stop';
    this.observe(`live.${kind}.received`, 'controller-request');
    const operation = request.type === 'start' ? this.start(request) : request.type === 'reconfigure'
      ? this.reconfigure(request) : this.stop(request.sessionID);
    void operation.then(() => {
      this.observe(`live.${kind}.accepted`, 'completed'); callback();
    }, error => {
      this.observe(`live.${kind}.rejected`, lifecycleRejection(error)); callback(new Error('homekit-live-request-rejected'));
    });
  }
  async prepare(request: PrepareStreamRequest): Promise<PrepareStreamResponse> {
    this.allowedPrepare();
    const grant = this.options.grant;
    if (!request.sessionID || request.sessionID.length > 128 || request.addressVersion !== 'ipv4' ||
        !grant.controllerAddresses.includes(request.targetAddress) || !grant.localAddresses.includes(request.sourceAddress)) {
      throw new SafetyError('homekit-live-destination-denied');
    }
    for (const channel of [request.video, request.audio]) {
      if (!validPort(channel.port) || channel.srtpCryptoSuite !== 0 ||
          !Buffer.isBuffer(channel.srtp_key) || channel.srtp_key.length !== 16 ||
          !Buffer.isBuffer(channel.srtp_salt) || channel.srtp_salt.length !== 14) throw new SafetyError('homekit-live-transport-invalid');
    }
    if (this.runs.size) throw new SafetyError('homekit-live-busy');
    const run: Run = { request: copyPrepare(request), abort: new AbortController(),
      ssrc: { video: randomInt(1, 0x7fffffff), audio: randomInt(1, 0x7fffffff) } };
    this.runs.set(request.sessionID, run);
    const prepareMs = Math.min(10_000, grant.expiresAtMs - this.clock.now());
    run.timer = this.clock.setTimeout(() => { void this.stop(request.sessionID).catch(() => {}); }, prepareMs);
    run.preparing = (async () => {
      const ports = await this.options.factory.reserve({ address: request.sourceAddress, addressVersion: 'ipv4', signal: run.abort.signal });
      run.ports = ports;
      if (run.abort.signal.aborted) { await ports.close(); throw new SafetyError('homekit-live-cancelled'); }
      if (!validPort(ports.video) || !validPort(ports.audio) || ports.video === ports.audio) throw new SafetyError('homekit-live-ports-invalid');
    })();
    try {
      await this.bounded(run.preparing, prepareMs);
      this.allowedPrepare();
      if (run.abort.signal.aborted) throw new SafetyError('homekit-live-cancelled');
      return { video: { port: run.ports!.video, ssrc: run.ssrc.video, srtp_key: Buffer.from(request.video.srtp_key), srtp_salt: Buffer.from(request.video.srtp_salt) },
        audio: { port: run.ports!.audio, ssrc: run.ssrc.audio, srtp_key: Buffer.from(request.audio.srtp_key), srtp_salt: Buffer.from(request.audio.srtp_salt) } };
    } catch (error) { await this.stop(request.sessionID); throw error; }
  }
  private validateSelection(request: StartStreamRequest): void {
    const caps = this.options.capabilities;
    const video = request.video, audio = request.audio;
    const codecs = caps.audio?.codecs ?? [];
    try { liveMediaSelection(request); }
    catch { throw new SafetyError('homekit-live-selection-unsupported'); }
    if (!caps.video.codec.profiles.includes(video.profile) || !caps.video.codec.levels.includes(video.level) ||
        !caps.video.resolutions.some(r => r[0] === video.width && r[1] === video.height && r[2] === video.fps) ||
        !codecs.some(codec => codec.type === audio.codec && (codec.audioChannels ?? 1) === audio.channel &&
          (Array.isArray(codec.samplerate) ? codec.samplerate : [codec.samplerate]).includes(audio.sample_rate))) {
      throw new SafetyError('homekit-live-selection-unsupported');
    }
  }
  async start(request: StartStreamRequest): Promise<void> {
    this.allowed(); this.validateSelection(request);
    const run = this.runs.get(request.sessionID);
    if (!run?.ports || run.starting || run.abort.signal.aborted) throw new SafetyError('homekit-live-not-prepared');
    this.clock.clearTimeout(run.timer);
    const deadlineMs = Math.min(this.options.grant.expiresAtMs, this.clock.now() + this.options.grant.maximumSessionMs);
    run.timer = this.clock.setTimeout(() => { void this.stop(request.sessionID).catch(() => {}); }, deadlineMs - this.clock.now());
    try {
      run.owner = this.options.director.request({ id: `homekit-live:${request.sessionID}:${++this.serial}`, cameraId: this.options.cameraId,
        purpose: 'viewer', policyAllowed: true, expiresAtMs: deadlineMs });
      run.owner.signal.addEventListener('abort', () => { void this.stop(request.sessionID).catch(() => {}); }, { once: true });
      run.selected = structuredClone(request);
      run.starting = (async () => {
        const source = await run.owner!.ready;
        if (run.abort.signal.aborted) throw new SafetyError('homekit-live-cancelled');
        this.allowed();
        await run.ports!.close();
        if (run.abort.signal.aborted) throw new SafetyError('homekit-live-cancelled');
        run.sender = await this.options.factory.start({ source, prepared: run.request, selected: run.selected!,
          local: { video: run.ports!.video, audio: run.ports!.audio }, ssrc: run.ssrc, deadlineMs }, run.abort.signal);
        const sender = run.sender;
        const failed = () => {
          // Session IDs may be reused after closure. A delayed old notification
          // must never retire a newer sender or an independent source owner.
          if (this.runs.get(request.sessionID) === run && run.sender === sender && !run.abort.signal.aborted)
            void this.stop(request.sessionID).catch(() => {});
        };
        void sender.failure?.then(failed, failed);
        if (run.abort.signal.aborted) throw new SafetyError('homekit-live-cancelled');
      })();
      await this.bounded(run.starting, Math.min(10_000, deadlineMs - this.clock.now()));
      if (run.abort.signal.aborted) throw new SafetyError('homekit-live-cancelled');
    } catch (error) { await this.stop(request.sessionID); throw error; }
  }
  async reconfigure(request: ReconfigureStreamRequest): Promise<void> {
    const run = this.runs.get(request.sessionID);
    if (!run?.sender || !run.selected || run.abort.signal.aborted || run.changing) throw new SafetyError('homekit-live-not-running');
    try {
      this.allowed();
      const selection = { ...run.selected, video: { ...run.selected.video, ...request.video } };
      this.validateSelection(selection);
      run.changing = run.sender.reconfigure(structuredClone(request), run.abort.signal);
      // Encoder handoff can wait for a complete IDR + sender clocks while the
      // old generation keeps playing. This timeout never extends the owner lease.
      await this.bounded(run.changing, Math.min(8000, this.options.grant.expiresAtMs - this.clock.now()));
      if (run.abort.signal.aborted) throw new SafetyError('homekit-live-cancelled');
      run.selected = selection;
    } catch (error) { await this.stop(request.sessionID); throw error; }
    finally { run.changing = undefined; }
  }
  async stop(id: string): Promise<void> {
    const run = this.runs.get(id);
    if (!run) return;
    if (run.stopping) return run.stopping;
    run.abort.abort(); this.clock.clearTimeout(run.timer);
    let controllerStopFailed = false;
    const retirement = Promise.resolve().then(async () => {
      const released = run.owner?.release();
      void released?.catch(() => {});
      try {
        await run.preparing?.catch(() => {});
        await run.starting?.catch(() => {});
        await run.changing?.catch(() => {});
        await run.ports?.close();
        if (run.sender) {
          await run.sender.close();
          if (!await run.sender.proveClosed()) throw new SafetyError('homekit-live-cleanup-unproved');
        }
        await released;
        for (const channel of [run.request.video, run.request.audio]) { channel.srtp_key.fill(0); channel.srtp_salt.fill(0); }
        this.runs.delete(id);
        if (controllerStopFailed) throw new SafetyError('homekit-live-controller-stop-unproved');
      } catch (error) { this.quarantined = true; throw error; }
    });
    run.stopping = this.bounded(retirement, this.cleanupMs).catch(error => { this.quarantined = true; throw error; });
    // Register stopping first: the stock controller may synchronously notify its
    // delegate during retirement. Stale owners cannot close a newer same-ID Run.
    if (this.runs.get(id) === run) {
      try {this.options.onSessionClosed?.(id);}
      catch {controllerStopFailed = true; this.quarantined = true;}
    }
    return run.stopping;
  }
  async policyChanged(): Promise<void> {
    try { this.allowed(); } catch {
      const outcomes = await Promise.allSettled([...this.runs.keys()].map(id => this.stop(id)));
      if (outcomes.some(r => r.status === 'rejected')) throw new SafetyError('homekit-live-cleanup-unproved');
    }
  }
  close(): Promise<void> {
    return this.closing ??= (async () => { this.closed = true; await this.policyChanged(); })();
  }
  private bounded<T>(operation: Promise<T>, ms: number): Promise<T> {
    return new Promise((resolve, reject) => {
      const timer = this.clock.setTimeout(() => reject(new SafetyError('homekit-live-operation-timeout')), Math.max(0, ms));
      operation.then(value => { this.clock.clearTimeout(timer); resolve(value); }, error => { this.clock.clearTimeout(timer); reject(error); });
    });
  }
  status() { return { sessions: this.runs.size, quarantined: this.quarantined, closed: this.closed }; }
}

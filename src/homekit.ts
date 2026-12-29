import { EventEmitter } from 'node:events';
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { mkdir, lstat, realpath, readdir, readFile, writeFile } from 'node:fs/promises';
import { isAbsolute, resolve, parse, join } from 'node:path';
import {
  Accessory, CameraController, DoorbellController, Characteristic, HDSProtocolError,
  HDSProtocolSpecificErrorReason, HAPStorage, HapStatusError, HAPStatus, Service, uuid,
} from '@homebridge/hap-nodejs';
import type { CameraRecordingConfiguration, CameraStreamingDelegate, CameraRecordingOptions, CameraStreamingOptions } from '@homebridge/hap-nodejs';
import type { CharacteristicSetHandler } from '@homebridge/hap-nodejs/dist/lib/Characteristic.js';
import type { DataStreamConnection } from '@homebridge/hap-nodejs/dist/lib/datastream/DataStreamServer.js';
import * as tlv from '@homebridge/hap-nodejs/dist/lib/util/tlv.js';
import { validateHomeKitGrant } from './homekit-live.ts';
import type { HomeKitNetworkGrant } from './homekit-live.ts';
import { recordingMediaSelection } from './media/capabilities.ts';

export type HomeKitPolicyChange = 'recording-configuration' | 'recording-active' | 'recording-audio' | 'camera-active';

export interface HomeKitCameraOptions {
  source: RecordingSourceFactory;
  doorbell?: boolean;
  streamingDelegate?: CameraStreamingDelegate;
  mode?: 'synthetic' | 'physical';
  identity?: { id: string; name: string; model?: string };
  capabilities?: { streaming: CameraStreamingOptions; recording: CameraRecordingOptions };
  mediaAllowed?: () => boolean;
  onPolicyChanged?: (reason?: HomeKitPolicyChange) => void | Promise<void>;
}

export interface RecordingChunk {
  kind: 'init' | 'fragment';
  data: Buffer;
  isLast: boolean;
}

export interface RecordingSourceRequest {
  streamId: number;
  /** Monotonic parent time, established before asking the source for media. */
  deadlineMs?: number;
  configuration: CameraRecordingConfiguration;
  audioActive: boolean;
  signal: AbortSignal;
}

export type RecordingSourceFactory = (
  request: RecordingSourceRequest,
) => AsyncIterable<RecordingChunk>;

export interface RecordingTrace {
  type: 'motion' | 'doorbell' | 'requested' | 'init' | 'fragment' | 'ack' | 'close' | 'cleanup' |
    'recording-active' | 'recording-audio' | 'recording-configuration' | 'ack-timeout' | 'unexpected-ack';
  streamId?: number;
  bytes?: number;
  isLast?: boolean;
  active?: boolean;
  eventId?: string;
  reason?: number;
  configurationAccepted?: boolean;
  configurationError?: RecordingConfigurationError;
}

export type RecordingConfigurationError = 'malformed' | 'unsupported' | 'handler-failed';
export interface HomeKitRecordingStatus {
  /** Raw controller characteristics, independent of accepted configuration/privacy. */
  recordingActive: boolean;
  recordingAudioActive: boolean;
  selectedConfigurationPresent: boolean;
  selectedConfigurationAccepted: boolean;
  configurationOrigin: 'none' | 'controller' | 'restored';
  recordingEnabled: boolean;
  policyFailed: boolean;
  configurationWriteAttempts: number;
  acceptedConfigurationWrites: number;
  rejectedConfigurationWrites: number;
  lastConfigurationError?: RecordingConfigurationError;
}

const uint32 = (value: number) => {
  const result = Buffer.alloc(4);
  result.writeUInt32LE(value);
  return result;
};

/** A synthetic controller selection matching the generated 720p fixture. */
export function prototypeRecordingConfiguration(): string {
  const recording = tlv.encode(
    1, uint32(4000),
    2, Buffer.concat([uint32(1), uint32(0)]),
    3, tlv.encode(1, 0, 2, tlv.encode(1, uint32(1000))),
  );
  const video = tlv.encode(
    1, 0,
    2, tlv.encode(1, 0, 2, 0, 3, uint32(2000), 4, uint32(1000)),
    3, tlv.encode(1, tlv.writeUInt16(1280), 2, tlv.writeUInt16(720), 3, 30),
  );
  const audio = tlv.encode(1, 0, 2, tlv.encode(1, 1, 2, 0, 3, 5, 4, uint32(64)));
  return tlv.encode(1, recording, 2, video, 3, audio).toString('base64');
}

/**
 * Unpublished accessory: constructing/configuring it never opens a camera or a
 * listener. Only an accepted HDS recording request invokes the source factory.
 * Publication is a separate explicit, grant-checked operation below.
 */
export class PrototypeHomeKitCamera extends EventEmitter {
  readonly accessory: Accessory;
  readonly controller: CameraController;
  readonly trace: RecordingTrace[] = [];
  readonly source: RecordingSourceFactory;
  private configuration?: CameraRecordingConfiguration;
  private listened = false;
  private advertised = false;
  private publicationChanged?: () => void;
  private active = false;
  private closed = false;
  private requests = new Map<number, AbortController>();
  private pendingAck = new Map<number, {deadlineMs: number; timer: NodeJS.Timeout}>();
  private sourceClosures = new Map<number, Promise<void>>();
  private closing?: Promise<void>;
  private connections = new Map<DataStreamConnection, { closed: Promise<void>; resolve: () => void }>();
  readonly cameraId: string;
  readonly mode: 'synthetic' | 'physical';
  private recordingOptions: CameraRecordingOptions;
  private mediaAllowed: () => boolean;
  private onPolicyChanged?: (reason?: HomeKitPolicyChange) => void | Promise<void>;
  private policyFailed = false;
  private configurationWriteAttempts = 0;
  private acceptedConfigurationWrites = 0;
  private rejectedConfigurationWrites = 0;
  private lastConfigurationError?: RecordingConfigurationError;
  private configurationWriteInProgress = false;
  private configurationOrigin: HomeKitRecordingStatus['configurationOrigin'] = 'none';

  constructor(options: HomeKitCameraOptions) {
    super();
    this.mode = options.mode ?? 'synthetic';
    if (this.mode === 'physical' && (!options.identity?.id || !options.capabilities || !options.streamingDelegate || !options.mediaAllowed)) {
      throw new Error('Physical HomeKit adapter requires explicit identity, capabilities, live delegate and policy');
    }
    this.cameraId = options.identity?.id ?? randomUUID();
    this.mediaAllowed = options.mediaAllowed ?? (() => true);
    this.onPolicyChanged = options.onPolicyChanged;
    this.source = options.source;
    const unsupported = (_request: unknown, callback: (error: Error) => void) =>
      callback(new Error('Synthetic recording prototype does not implement live or snapshots'));
    const Controller = options.doorbell ? DoorbellController : CameraController;
    this.recordingOptions = structuredClone(options.capabilities?.recording ?? {
      prebufferLength: 4000,
      mediaContainerConfiguration: { type: 0, fragmentLength: 1000 },
      video: { type: 0, parameters: { profiles: [0], levels: [0] }, resolutions: [[1280, 720, 30]] },
      audio: { codecs: { type: 0, audioChannels: 1, samplerate: 5, bitrateMode: 0 } },
    });
    this.controller = new Controller({
      cameraStreamCount: 1,
      delegate: options.streamingDelegate ?? {
        handleSnapshotRequest: unsupported,
        prepareStream: unsupported,
        handleStreamRequest: unsupported,
      },
      streamingOptions: options.capabilities?.streaming ?? {
        supportedCryptoSuites: [0],
        video: {
          codec: { profiles: [0], levels: [0] },
          resolutions: [[1280, 720, 30]],
        },
        audio: { codecs: [{ type: 'OPUS', samplerate: [16, 24] }] },
      },
      recording: {
        options: this.recordingOptions,
        delegate: {
          updateRecordingActive: active => {
            this.active = active;
            if (!active) this.revokeRecording();
            this.notifyPolicyChanged('recording-active');
          },
          updateRecordingConfiguration: config => {
            const changed = !isDeepStrictEqual(this.configuration, config);
            if (config && !this.supportsRecording(config)) {
              // Also fail closed for an unsupported selection restored by SDK
              // persistence, which does not pass through the write boundary.
              this.lastConfigurationError = 'unsupported';
              this.configuration = undefined;
              this.configurationOrigin = 'none';
              this.revokeRecording(HDSProtocolSpecificErrorReason.INVALID_CONFIGURATION);
              this.notifyPolicyChanged('recording-configuration');
              throw new HapStatusError(HAPStatus.INVALID_VALUE_IN_REQUEST);
            }
            this.configuration = config && structuredClone(config);
            this.configurationOrigin = config ? this.configurationWriteInProgress ? 'controller' : 'restored' : 'none';
            this.lastConfigurationError = undefined;
            // HAP requires an ongoing recording to retain its original selection.
            // A new valid configuration applies only to the next request.
            if (!config) this.revokeRecording(HDSProtocolSpecificErrorReason.INVALID_CONFIGURATION);
            if (changed) this.notifyPolicyChanged('recording-configuration');
          },
          handleRecordingStreamRequest: (streamId, signal) => this.record(streamId, signal),
          acknowledgeStream: streamId => {
            const pending = this.clearAck(streamId);
            this.emitTrace({ type: !pending ? 'unexpected-ack' : performance.now() < pending.deadlineMs ? 'ack' : 'ack-timeout', streamId });
          },
          closeRecordingStream: (streamId, reason) => {
            this.clearAck(streamId);
            this.requests.get(streamId)?.abort();
            this.emitTrace({ type: 'close', streamId, reason });
          },
        },
      },
      sensors: { motion: true },
    });
    this.accessory = new Accessory(options.identity?.name ?? 'Synthetic Halo Camera', uuid.generate(`halo-one-camera:${this.cameraId}`));
    this.accessory.getService(Service.AccessoryInformation)!
      .setCharacteristic(Characteristic.Manufacturer, 'Halo')
      .setCharacteristic(Characteristic.Model, options.identity?.model ?? 'One Camera Prototype')
      .setCharacteristic(Characteristic.SerialNumber, this.cameraId);
    this.accessory.configureController(this.controller);
    this.accessory.once('listening', () => { this.listened = true; this.publicationChanged?.(); });
    this.accessory.once('advertised', () => { this.advertised = true; this.publicationChanged?.(); });
    this.protectRecordingConfigurationWrites();
    const management = this.controller.recordingManagement!.dataStreamManagement;
    management.onServerEvent('connection-opened' as any, connection => {
      let resolve!: () => void;
      const closed = new Promise<void>(done => { resolve = done; });
      this.connections.set(connection, { closed, resolve });
    });
    management.onServerEvent('connection-closed' as any, connection => {
      this.connections.get(connection)?.resolve();
      this.connections.delete(connection);
    });
    this.controller.recordingManagement!.recordingManagementService
      .getCharacteristic(Characteristic.Active).on('change', change => {
        this.emitTrace({ type: 'recording-active', active: change.newValue === true || change.newValue === 1 });
      });
    this.controller.recordingManagement!.recordingManagementService
      .getCharacteristic(Characteristic.RecordingAudioActive).on('change', change => {
        // A running MP4 cannot safely lose its audio track mid-file. Cancel it
        // immediately; a fresh request can select a video-only source.
        if ((change.oldValue === true || change.oldValue === 1) && (change.newValue === false || change.newValue === 0)) this.revokeRecording();
        this.emitTrace({ type: 'recording-audio', active: change.newValue === true || change.newValue === 1 });
        this.notifyPolicyChanged('recording-audio');
      });
    this.controller.recordingManagement!.operatingModeService.getCharacteristic(Characteristic.HomeKitCameraActive)
      .on('change', () => this.notifyPolicyChanged('camera-active'));
  }

  private protectRecordingConfigurationWrites(): void {
    const management = this.controller.recordingManagement!;
    const characteristic = management.recordingManagementService.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration);
    // Pinned HAP 2.3.0 commits selectedConfiguration before calling its delegate.
    // Validate with that same parser BEFORE invoking its unchanged handler, or a
    // rejected first write poisons the SDK cache and an identical retry succeeds.
    // These two narrow internal seams are guarded and exercised through actual
    // characteristic handlers; no upstream files or protocol parsing are forked.
    const parser = (management as unknown as {
      parseSelectedConfiguration(value: string): CameraRecordingConfiguration;
    }).parseSelectedConfiguration;
    const stockWrite = (characteristic as unknown as { setHandler?: CharacteristicSetHandler }).setHandler;
    if (typeof parser !== 'function' || typeof stockWrite !== 'function') throw new Error('recording-write-boundary-unavailable');
    characteristic.onSet(async (value, context, connection) => {
      this.configurationWriteAttempts++;
      let configuration: CameraRecordingConfiguration;
      let invalid: RecordingConfigurationError | undefined;
      try {
        if (typeof value !== 'string' || value.length === 0 || value.length > 4096) throw new Error();
        configuration = parser.call(management, value);
      } catch { invalid = 'malformed'; }
      if (!invalid) {
        try { if (!this.supportsRecording(configuration!)) invalid = 'unsupported'; }
        catch { invalid = 'malformed'; }
      }
      if (invalid) {
        this.rejectedConfigurationWrites++;
        this.lastConfigurationError = invalid;
        this.emitTrace({ type: 'recording-configuration', configurationAccepted: false, configurationError: invalid });
        // A failed transaction preserves the previous valid selection and clip.
        throw new HapStatusError(HAPStatus.INVALID_VALUE_IN_REQUEST);
      }
      try {
        this.configurationWriteInProgress = true;
        await stockWrite(value, context, connection);
      }
      catch (error) {
        this.rejectedConfigurationWrites++;
        this.lastConfigurationError = 'handler-failed';
        this.emitTrace({ type: 'recording-configuration', configurationAccepted: false, configurationError: 'handler-failed' });
        throw error;
      } finally { this.configurationWriteInProgress = false; }
      this.acceptedConfigurationWrites++;
      this.configurationOrigin = 'controller';
      this.lastConfigurationError = undefined;
      this.emitTrace({ type: 'recording-configuration', configurationAccepted: true });
    });
  }

  private supportsRecording(config: CameraRecordingConfiguration): boolean {
    // Validate both tracks even when Record Audio is disabled at selection.
    try { recordingMediaSelection(config, true); }
    catch { return false; }
    const caps = this.recordingOptions;
    const containers = Array.isArray(caps.mediaContainerConfiguration) ? caps.mediaContainerConfiguration : [caps.mediaContainerConfiguration];
    const codecs = Array.isArray(caps.audio.codecs) ? caps.audio.codecs : [caps.audio.codecs];
    const video = config.videoCodec, audio = config.audioCodec;
    return Number.isInteger(config.prebufferLength) && config.prebufferLength >= 0 && config.prebufferLength <= caps.prebufferLength &&
      config.eventTriggerTypes.every(type => type === 1 || type === 2 && this.controller instanceof DoorbellController) &&
      containers.some(c => c.type === config.mediaContainerConfiguration.type && Number.isInteger(config.mediaContainerConfiguration.fragmentLength) &&
        config.mediaContainerConfiguration.fragmentLength >= 250 && config.mediaContainerConfiguration.fragmentLength <= c.fragmentLength) &&
      video.type === caps.video.type && caps.video.parameters.profiles.includes(video.parameters.profile) &&
      caps.video.parameters.levels.includes(video.parameters.level) && caps.video.resolutions.some(r => isDeepStrictEqual(r, video.resolution)) &&
      codecs.some(c => c.type === audio.type && (c.audioChannels ?? 1) === audio.audioChannels &&
        (c.bitrateMode ?? 0) === audio.bitrateMode && (Array.isArray(c.samplerate) ? c.samplerate : [c.samplerate]).includes(audio.samplerate));
  }

  private revokeRecording(reason = HDSProtocolSpecificErrorReason.NOT_ALLOWED): void {
    for (const request of this.requests.values()) {
      request.abort(new HDSProtocolError(reason));
    }
  }

  private notifyPolicyChanged(reason: HomeKitPolicyChange): void {
    void this.policyChanged(reason).catch(() => { this.policyFailed = true; this.revokeRecording(); });
  }

  async policyChanged(reason?: HomeKitPolicyChange): Promise<void> {
    if (!this.recordingEnabled) this.revokeRecording();
    try { await this.onPolicyChanged?.(reason); }
    catch (error) { this.policyFailed = true; this.revokeRecording(); throw error; }
  }

  private emitTrace(event: RecordingTrace): void {
    // Bounded in-memory diagnostics contain metadata, never media or secrets.
    if (this.trace.length === 256) this.trace.shift();
    this.trace.push(event);
    try { this.emit('trace', event); } catch { /* diagnostics cannot interrupt ownership or cleanup */ }
  }

  setMotion(active: boolean, eventId?: string): void {
    if (this.closed) throw new Error('Camera is closed');
    this.controller.motionService!.updateCharacteristic(Characteristic.MotionDetected, active);
    this.emitTrace({ type: 'motion', active, eventId });
  }

  setDoorbell(eventId?: string): void {
    if (this.closed) throw new Error('Camera is closed');
    if (!(this.controller instanceof DoorbellController)) throw new Error('Camera does not support a doorbell');
    this.controller.ringDoorbell();
    this.emitTrace({ type: 'doorbell', eventId });
  }

  /** HAP publish() starts an asynchronous listener. Treat listening and the
   * local mDNS announcement as separate evidence. Neither proves discovery. */
  async waitForPublication(timeoutMs: number): Promise<void> {
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0 || timeoutMs > 10_000 || this.publicationChanged)
      throw new Error('publication-wait-invalid');
    let timer: NodeJS.Timeout | undefined;
    try {
      await new Promise<void>((resolve, reject) => {
        this.publicationChanged = () => {
          if (!this.publicationEnabled) reject(new Error('HomeKit publication policy ended during setup'));
          else if (this.listened && this.advertised) resolve();
        };
        timer = setTimeout(() => reject(new Error('publication-readiness-timeout')), timeoutMs);
        this.publicationChanged();
      });
    } finally { clearTimeout(timer); this.publicationChanged = undefined; }
  }

  get recordingEvidence() {
    return {
      listenerStarted: this.listened, advertisementCompleted: this.advertised,
      recordingOptions: structuredClone(this.recordingOptions),
      status: this.recordingStatus, selected: this.selectedRecordingConfiguration,
      // The protocol advertisement is not evidence of any pre-event frames.
      continuousPrebuffer: false, appleHomeTimelineVerified: false,
    };
  }

  /** A privacy-Off accessory remains reachable so its owner can restore it. */
  get publicationEnabled(): boolean {
    try { return !this.closed && !this.policyFailed && this.mediaAllowed(); }
    catch { return false; }
  }
  get mediaEnabled(): boolean {
    try {
      const active = this.controller.recordingManagement?.operatingModeService.getCharacteristic(Characteristic.HomeKitCameraActive).value;
      return this.publicationEnabled && (active === true || active === 1);
    }
    catch { return false; }
  }
  get recordingEnabled(): boolean { return this.active && !!this.configuration && this.mediaEnabled; }
  get recordingStatus(): HomeKitRecordingStatus {
    const management = this.controller.recordingManagement!;
    const service = management.recordingManagementService;
    const active = service.getCharacteristic(Characteristic.Active).value;
    const audio = service.getCharacteristic(Characteristic.RecordingAudioActive).value;
    return {
      recordingActive: active === true || active === 1,
      recordingAudioActive: audio === true || audio === 1,
      selectedConfigurationPresent: management.serialize()?.selectedConfiguration !== undefined,
      selectedConfigurationAccepted: this.configuration !== undefined,
      configurationOrigin: this.configurationOrigin,
      recordingEnabled: this.recordingEnabled,
      policyFailed: this.policyFailed,
      configurationWriteAttempts: this.configurationWriteAttempts,
      acceptedConfigurationWrites: this.acceptedConfigurationWrites,
      rejectedConfigurationWrites: this.rejectedConfigurationWrites,
      ...(this.lastConfigurationError ? { lastConfigurationError: this.lastConfigurationError } : {}),
    };
  }
  get selectedRecordingConfiguration(): CameraRecordingConfiguration | undefined { return this.configuration && structuredClone(this.configuration); }
  get recordingSelection(): { configuration: CameraRecordingConfiguration; audioActive: boolean } | undefined {
    if (!this.recordingEnabled || !this.configuration) return undefined;
    return { configuration: structuredClone(this.configuration), audioActive: !!this.controller.recordingManagement!
      .recordingManagementService.getCharacteristic(Characteristic.RecordingAudioActive).value };
  }

  /** Test/controller setup through the stock characteristic write handlers. */
  async configureRecording(options: { active: boolean; audioActive: boolean }): Promise<void> {
    if (this.closed) throw new Error('Camera is closed');
    if (this.mode !== 'synthetic') throw new Error('Physical recording configuration must be selected by HomeKit');
    const service = this.controller.recordingManagement!.recordingManagementService;
    await service.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration)
      .handleSetRequest(prototypeRecordingConfiguration());
    await service.getCharacteristic(Characteristic.RecordingAudioActive).handleSetRequest(options.audioActive);
    await service.getCharacteristic(Characteristic.Active).handleSetRequest(options.active);
  }

  private clearAck(streamId: number) {
    const pending = this.pendingAck.get(streamId);
    if (pending) { clearTimeout(pending.timer); this.pendingAck.delete(streamId); }
    return pending;
  }

  private async *record(streamId: number, outerSignal: AbortSignal = new AbortController().signal) {
    if (!this.recordingEnabled || !this.configuration || this.requests.has(streamId)) {
      throw new HDSProtocolError(HDSProtocolSpecificErrorReason.NOT_ALLOWED);
    }
    const abort = new AbortController();
    this.requests.set(streamId, abort);
    let sourceClosed!: () => void;
    this.sourceClosures.set(streamId, new Promise<void>(resolve => { sourceClosed = resolve; }));
    const signal = AbortSignal.any([outerSignal, abort.signal]);
    const audioActive = !!this.controller.recordingManagement!.recordingManagementService
      .getCharacteristic(Characteristic.RecordingAudioActive).value;
    let initialized = false;
    let ended = false;
    const deadlineMs = performance.now() + 30_000;
    this.emitTrace({ type: 'requested', streamId });
    try {
      const source = this.source({
        streamId, deadlineMs, audioActive, signal, configuration: structuredClone(this.configuration),
      });
      for await (const packet of source) {
        if (signal.aborted) {
          if (abort.signal.reason instanceof HDSProtocolError && !outerSignal.aborted) throw abort.signal.reason;
          return;
        }
        if (!Buffer.isBuffer(packet.data) || packet.data.length === 0 || typeof packet.isLast !== 'boolean' ||
            (!initialized && packet.kind !== 'init') ||
            (initialized && packet.kind !== 'fragment') ||
            (packet.kind === 'init' && packet.isLast)) {
          throw new HDSProtocolError(HDSProtocolSpecificErrorReason.BAD_DATA);
        }
        if (performance.now() >= deadlineMs) throw new HDSProtocolError(HDSProtocolSpecificErrorReason.TIMEOUT);
        initialized = true;
        ended = packet.isLast;
        if (ended) {
          // Never keep a source alive waiting for the hub. The HAP library
          // owns connection cleanup separately from our completion verdict.
          this.clearAck(streamId);
          const timer = setTimeout(() => {
            this.clearAck(streamId);
            this.emitTrace({ type: 'ack-timeout', streamId });
          }, Math.ceil(deadlineMs - performance.now())).unref();
          this.pendingAck.set(streamId, {deadlineMs, timer});
        }
        this.emitTrace({ type: packet.kind, streamId, bytes: packet.data.length, isLast: ended });
        yield { data: packet.data, isLast: ended };
        if (ended) return;
      }
      if (!signal.aborted && !ended) {
        throw new HDSProtocolError(HDSProtocolSpecificErrorReason.BAD_DATA);
      }
      if (abort.signal.reason instanceof HDSProtocolError && !outerSignal.aborted) throw abort.signal.reason;
    } catch (error) {
      if (abort.signal.reason instanceof HDSProtocolError && !outerSignal.aborted) throw abort.signal.reason;
      if (!signal.aborted) throw error;
    } finally {
      this.requests.delete(streamId);
      this.sourceClosures.delete(streamId);
      sourceClosed();
      this.emitTrace({ type: 'cleanup', streamId });
    }
  }

  get activeSourceCount(): number { return this.requests.size; }

  close(): Promise<void> {
    return this.closing ??= this.shutdown();
  }

  private async shutdown(): Promise<void> {
    this.closed = true;
    this.publicationChanged?.();
    for (const id of this.pendingAck.keys()) this.clearAck(id);
    const sourceClosures = [...this.sourceClosures.values()];
    for (const request of this.requests.values()) {
      request.abort(new HDSProtocolError(HDSProtocolSpecificErrorReason.CANCELLED));
    }
    const connections = [...this.connections];
    for (const [connection] of connections) connection.close();
    // Drain actual connection-close notifications before destroying the stock
    // listener/controller. A local destroy request is not completed cleanup.
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        Promise.all([...connections.map(([, state]) => state.closed), ...sourceClosures]),
        new Promise<void>((_resolve, reject) => { timer = setTimeout(() => reject(new Error('HDS shutdown did not complete')), 2000); }),
      ]);
    } finally { clearTimeout(timer); }
    if (this.mode === 'physical') {
      // Accessory.destroy deletes pairing files; removeController performs a
      // factory reset. Neither operation is a shutdown for a paired camera.
      for (const stream of this.controller.streamManagements) stream.destroy();
      this.controller.recordingManagement?.destroy();
      await this.accessory.unpublish();
    } else {
      // HAP destroy clears the identifier cache before asynchronous mDNS
      // retirement finishes. Drain the advertiser first so a queued service
      // change cannot consult a deleted cache during fixture teardown.
      await this.accessory.unpublish();
      this.accessory.removeController(this.controller);
      await this.accessory.destroy();
    }
  }
}

export { PrototypeHomeKitCamera as HomeKitCamera };

let publicationState: string | undefined;
let publicationActive = false;
/** Explicit publication only; callers supply private credentials, never logs. */
export async function publishHomeKitCamera(camera: PrototypeHomeKitCamera, options: {
  grant: HomeKitNetworkGrant; stateDirectory: string; bindAddress: string; port: number;
  username: string; pincode: string; now?: () => number;
}): Promise<{ close(): Promise<void> }> {
  // Freeze the caller's grant and credentials before any filesystem await.
  options = { ...options, grant: structuredClone(options.grant) };
  const now = options.now ?? (() => performance.now());
  validateHomeKitGrant(options.grant, camera.cameraId, now());
  if (camera.mode !== 'physical' || options.grant.mode !== 'approved-lan' || !camera.publicationEnabled ||
      !options.grant.localAddresses.includes(options.bindAddress) || !Number.isInteger(options.port) || options.port < 1024 || options.port > 65535 ||
      !/^([0-9A-F]{2}:){5}[0-9A-F]{2}$/i.test(options.username) || !/^\d{3}-\d{2}-\d{3}$/.test(options.pincode) ||
      !isAbsolute(options.stateDirectory) || resolve(options.stateDirectory) !== options.stateDirectory || options.stateDirectory === parse(options.stateDirectory).root) {
    throw new Error('HomeKit publication grant or private state is invalid');
  }
  if (publicationActive || publicationState && publicationState !== options.stateDirectory) throw new Error('HAP process already owns a publication or another state directory');
  publicationActive = true;
  try {
  // Existing parent components must be real directories, never symlinks. Pairing
  // state is isolated from any deployed Halo state; require a dedicated leaf.
  let current = parse(options.stateDirectory).root;
  for (const part of options.stateDirectory.slice(current.length).split('/')) {
    current = join(current, part);
    try { const stat = await lstat(current); if (stat.isSymbolicLink() || !stat.isDirectory()) throw new Error('Unsafe HomeKit state path'); }
    catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error; await mkdir(current, { mode: 0o700 }); }
  }
  const state = await lstat(options.stateDirectory);
  if (await realpath(options.stateDirectory) !== options.stateDirectory || (state.mode & 0o077) !== 0 || state.uid !== process.getuid?.()) {
    throw new Error('HomeKit state directory must be private and owned by this user');
  }
  const marker = join(options.stateDirectory, '.halo-one-camera-prototype.json');
  const entries = await readdir(options.stateDirectory);
  if (entries.length === 0) {
    await writeFile(marker, JSON.stringify({ scope: 'halo-one-camera-prototype', cameraId: camera.cameraId }), { flag: 'wx', mode: 0o600 });
  } else {
    const stat = await lstat(marker);
    if (!stat.isFile() || stat.isSymbolicLink() || (stat.mode & 0o077) !== 0 || stat.uid !== process.getuid?.()) throw new Error('Unrecognized HomeKit state directory');
    const saved = JSON.parse(await readFile(marker, 'utf8'));
    if (saved.scope !== 'halo-one-camera-prototype' || saved.cameraId !== camera.cameraId) throw new Error('HomeKit state belongs to another scope');
  }
  validateHomeKitGrant(options.grant, camera.cameraId, now());
  if (!camera.publicationEnabled) throw new Error('HomeKit publication policy ended during setup');
  HAPStorage.setCustomStoragePath(options.stateDirectory);
  publicationState = options.stateDirectory;
  try {
    await camera.accessory.publish({ username: options.username, pincode: options.pincode, port: options.port,
      bind: options.bindAddress, category: camera.controller instanceof DoorbellController ? 18 : 17 });
    validateHomeKitGrant(options.grant, camera.cameraId, now());
    if (!camera.publicationEnabled) throw new Error('HomeKit publication policy ended during setup');
    await camera.waitForPublication(Math.min(10_000, options.grant.expiresAtMs - now()));
    validateHomeKitGrant(options.grant, camera.cameraId, now());
    if (!camera.publicationEnabled) throw new Error('HomeKit publication policy ended during setup');
  } catch (error) { await camera.accessory.unpublish(); throw error; }
  let closing: Promise<void> | undefined;
  const close = () => closing ??= (async () => {
    try { await camera.close(); }
    finally { await camera.accessory.unpublish(); publicationActive = false; }
  })();
  const expiry = setTimeout(() => { void close().catch(() => {}); }, Math.max(0, options.grant.expiresAtMs - now()));
  expiry.unref();
  return { close: () => { clearTimeout(expiry); return close(); } };
  } catch (error) { publicationActive = false; throw error; }
}

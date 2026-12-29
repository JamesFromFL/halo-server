import {singleAttemptSdk} from './account-http.ts';
import {cameraInventory, selectInventoryCamera} from './camera-inventory.ts';
import type {ExpectedCamera, RawRingInventory} from './camera-inventory.ts';
export type {RawRingInventory} from './camera-inventory.ts';
import {discoveryFailure, discoveryLimitMs} from './account-discovery.ts';
import type {DiscoveryFailure, StartupStage, StartupFailure} from './account-discovery.ts';
import {RingApi, RingCamera} from 'ring-client-api';
import type {RingApiOptions, CameraData} from 'ring-client-api';
import {appApi, clientApi} from 'ring-client-api/rest-client';
import type {RingRestClient} from 'ring-client-api/rest-client';
import {useLogger} from 'ring-client-api/util';
import {EMPTY} from 'rxjs';
import {PushReceiver} from '@eneris/push-receiver';
import type {Credentials} from '@eneris/push-receiver/dist/types.js';
import {SafetyError, systemClock} from './safety.ts';
import type {Clock} from './safety.ts';
import {normalizeRingEvent} from './ring-events.ts';
import type {CameraEvent} from './ring-events.ts';

export interface AccountPermit {runId: string; cameraId: string; expiresAtMs: number; allowAccountAccess: true}
export interface AccountCamera {disconnect(): void}
export interface AccountCallbacks {
  notification(envelope: unknown): void;
  failure(): void;
  diagnostic?(code: string): void;
  refreshToken(token: string): Promise<void>;
  pushCredentials(credentials: Credentials): Promise<void>;
}
export interface RingAccountTransport {
  fetchRingDevices(signal: AbortSignal): Promise<RawRingInventory>;
  selectCamera(data: CameraData, isDoorbot: boolean, monitorEvents: boolean): AccountCamera | undefined;
  startEvents(signal: AbortSignal): Promise<void>;
  requestSignallingTicket(signal: AbortSignal): Promise<{ticket: string}>;
  close(): Promise<void>;
  /** An SDK destroy/clearTimeouts request is not a socket/process termination proof. */
  proveClosed(): boolean | Promise<boolean>;
}
export interface RingAccountOptions {
  permit?: AccountPermit;
  expectedCamera?: ExpectedCamera;
  monitorEvents: boolean;
  transport: (callbacks: AccountCallbacks) => RingAccountTransport;
  onEvent(event: CameraEvent): void;
  onRefreshToken(token: string): Promise<void>;
  onPushCredentials(credentials: Credentials): Promise<void>;
  diagnostic?(code: string): void;
  clock?: Clock;
  wallNow?: () => number;
  startTimeoutMs?: number;
  cleanupTimeoutMs?: number;
  retryDelayMs?: number;
  maximumAttempts?: number;
}
function object(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}
/** Parse the public push receiver envelope. Unknown/unbounded data never reaches event consumers. */
export function decodeSelectedPush(envelope: unknown, cameraId: string, atMs: number, wallNowMs: number) {
  const data = object(object(object(envelope)?.message)?.data);
  if (!data || Object.keys(data).length > 16) return {accepted: false as const, reason: 'malformed'};
  const decoded: Record<string, unknown> = Object.create(null); let total = 0;
  for (const [key, value] of Object.entries(data)) {
    if (typeof value !== 'string' || key.length > 64 || (total += Buffer.byteLength(value)) > 32_768)
      return {accepted: false as const, reason: 'malformed'};
    try { decoded[key] = JSON.parse(value); } catch { decoded[key] = value; }
  }
  return normalizeRingEvent(decoded, cameraId, atMs, wallNowMs);
}

/** One account lease, one selected camera, events without media. No token is read from disk or environment. */
export class OneCameraRingAccount {
  private options: RingAccountOptions;
  private clock: Clock;
  private permit: Readonly<AccountPermit> | undefined;
  private abort = new AbortController();
  private transport?: RingAccountTransport;
  private camera?: AccountCamera;
  private selected?: {data: CameraData; isDoorbot: boolean};
  private state: 'idle'|'starting'|'ready'|'closed'|'quarantined' = 'idle';
  private starting?: Promise<void>;
  private closing?: Promise<void>;
  private expiry: unknown;
  private seen = new Set<string>();
  private active = new Set<Promise<unknown>>();
  private tokenTasks = new Set<Promise<void>>();
  private secretTail: Promise<void> = Promise.resolve();
  private attempts = 0;
  private discoveryError?: DiscoveryFailure;
  private startupError?: StartupFailure;
  get failedStartup(): StartupFailure | undefined { return this.startupError; }
  get failedDiscovery(): DiscoveryFailure | undefined { return this.discoveryError; }
  private retiring = new WeakMap<RingAccountTransport, Promise<void>>();
  constructor(options: RingAccountOptions) {
    this.options = options; this.clock = options.clock ?? systemClock;
    if (options.permit) this.permit = Object.freeze({...options.permit});
    for (const value of [options.startTimeoutMs ?? 10000, options.cleanupTimeoutMs ?? 3000, options.retryDelayMs ?? 1000])
      if (!Number.isFinite(value) || value <= 0 || value > 30000) throw new SafetyError('invalid-account-limit');
    if (!Number.isInteger(options.maximumAttempts ?? 2) || (options.maximumAttempts ?? 2) < 1 || (options.maximumAttempts ?? 2) > 3)
      throw new SafetyError('invalid-account-attempts');
  }
  private emit(code: string) { try { this.options.diagnostic?.(code); } catch { /* diagnostics cannot grant permission */ } }
  private allowed() {
    const p = this.permit;
    if (!p || p.allowAccountAccess !== true || !p.runId || !/^[1-9][0-9]{0,15}$/.test(p.cameraId)
      || !Number.isSafeInteger(Number(p.cameraId)) || !Number.isFinite(p.expiresAtMs)) throw new SafetyError('account-permit-required');
    if (this.abort.signal.aborted || this.clock.now() >= p.expiresAtMs) throw new SafetyError('account-lease-ended');
  }
  private bounded<T>(promise: Promise<T>, ms: number): Promise<T> {
    return new Promise((resolve, reject) => {
      const timer = this.clock.setTimeout(() => reject(new SafetyError('account-operation-timeout')), ms);
      promise.then(value => {this.clock.clearTimeout(timer);resolve(value);}, error => {this.clock.clearTimeout(timer);reject(error);});
    });
  }
  private track<T>(promise: Promise<T>): Promise<T> {
    this.active.add(promise);void promise.finally(()=>this.active.delete(promise)).catch(()=>{});return promise;
  }
  private secret(callback:()=>Promise<void>): Promise<void> {
    if (this.abort.signal.aborted) return Promise.resolve();
    if (this.tokenTasks.size >= 8) { this.fail(); return Promise.reject(new SafetyError('token-update-capacity')); }
    // Atomic file replacement alone does not preserve callback order: an older
    // slow write must not overwrite a newer refresh token or push credential.
    const task = this.secretTail.catch(() => {}).then(callback);
    this.secretTail = task; this.tokenTasks.add(task);
    void task.finally(()=>this.tokenTasks.delete(task)).catch(()=>this.fail());return task;
  }
  private fail() {this.emit('account-transport-failed');void this.close().catch(()=>{});}
  private notification(envelope: unknown) {
    if (!this.options.monitorEvents || this.state !== 'starting' && this.state !== 'ready' || this.abort.signal.aborted) return;
    try { this.allowed(); } catch { this.fail(); return; }
    const result = decodeSelectedPush(envelope, this.permit!.cameraId, this.clock.now(), (this.options.wallNow ?? Date.now)());
    if (!result.accepted) {this.emit(`event-${result.reason}`);return;}
    if (this.seen.has(result.event.id)) {this.emit('event-duplicate');return;}
    if (this.seen.size >= 1024) {this.emit('event-budget-exhausted');return;}
    this.seen.add(result.event.id);
    try {this.options.onEvent(result.event);this.emit('event-dispatched');} catch {this.emit('event-consumer-failed');}
  }
  start(): Promise<void> {
    if (this.starting) return this.starting;
    try {this.allowed();if(this.state!=='idle')throw new SafetyError('account-unavailable');} catch(error){return Promise.reject(error);}
    this.state='starting';this.expiry=this.clock.setTimeout(()=>this.fail(),this.permit!.expiresAtMs-this.clock.now());
    this.starting=this.startNow();void this.starting.catch(()=>{});return this.starting;
  }
  private async startNow(): Promise<void> {
    const now = this.clock.now();
    const deadline = Math.min(this.permit!.expiresAtMs, now + (this.options.startTimeoutMs ?? 10000));
    const discoveryDeadline = Math.min(deadline, now + discoveryLimitMs);
    const remaining = (end: number) => {
      this.allowed();
      const ms = end - this.clock.now();
      if (ms <= 0) throw new SafetyError('account-operation-timeout');
      return ms;
    };
    try {
      for(;;) {
        this.allowed();this.attempts++;
        this.discoveryError = undefined;
        this.startupError = undefined;
        let stage: StartupStage | undefined;
        let transport: RingAccountTransport;
        try {
          transport = this.options.transport({
            notification: e => this.notification(e), failure: () => this.fail(),
            diagnostic: code => {
              if (code === 'account-push-connection-started') stage = 'push-connection';
              if (code === 'account-push-registration-started') stage = 'push-registration';
              this.emit(code);
            },
            refreshToken: token => this.secret(() => this.options.onRefreshToken(token)),
            pushCredentials: credentials => this.secret(() => this.options.onPushCredentials(credentials)),
          });
        } catch (error) {
          this.discoveryError = 'account-transport-setup-failed';
          throw error;
        }
        this.emit('account-inventory-started');
        this.retiring.delete(transport);this.transport=transport;
        try {
          const inventoryMs = remaining(discoveryDeadline);
          const inventory = await this.bounded(this.track(transport.fetchRingDevices(this.abort.signal)), inventoryMs);
          remaining(discoveryDeadline);
          const {data,isDoorbot}=selectInventoryCamera(inventory,this.permit!.cameraId,this.options.expectedCamera);
          stage = 'camera-selection';
          this.emit('account-camera-selection-started');
          this.camera=transport.selectCamera(data,isDoorbot,this.options.monitorEvents);this.selected={data,isDoorbot};
          if (this.options.monitorEvents) {
            stage = 'event-subscriptions';
            const eventMs = remaining(deadline);
            await this.bounded(this.track(transport.startEvents(this.abort.signal)), eventMs);
          }
          stage = 'credential-save';
          const saveMs = remaining(deadline);
          await this.bounded(Promise.all([...this.tokenTasks]), saveMs);
          remaining(deadline);
          this.state='ready';this.emit('account-ready');return;
        } catch(error) {
          // Report the original stage on the mandatory init response even
          // when optional telemetry or transport retirement stalls.
          if (!this.abort.signal.aborted) {
            if (!stage) this.discoveryError = discoveryFailure(error);
            else {
              const timeout = error instanceof SafetyError && error.code === 'account-operation-timeout';
              this.startupError = `account-${stage}-${timeout ? 'timeout' : 'failed'}`;
            }
          }
          await this.retireTransport();
          if(error instanceof SafetyError && error.code !== 'ring-request-failed' || this.abort.signal.aborted || this.attempts>=(this.options.maximumAttempts??2))throw error;
          const delay=(this.options.retryDelayMs??1000)*this.attempts;
          if(this.clock.now()+delay>=deadline)throw new SafetyError('account-operation-timeout');
          this.emit('account-retry');await new Promise<void>((resolve,reject)=>{
            const timer=this.clock.setTimeout(()=>{this.abort.signal.removeEventListener('abort',cancel);resolve();},delay);
            const cancel=()=>{this.clock.clearTimeout(timer);reject(new SafetyError('account-lease-ended'));};
            this.abort.signal.addEventListener('abort',cancel,{once:true});
          });
        }
      }
    } catch {this.abort.abort();this.clock.clearTimeout(this.expiry);if(this.state!=='quarantined')this.state='closed';throw new SafetyError('account-start-failed');}
  }
  get selectedData(): CameraData {if(this.state!=='ready'||!this.selected)throw new SafetyError('account-not-ready');return structuredClone(this.selected.data);}
  get isDoorbot(): boolean {if(this.state!=='ready'||!this.selected)throw new SafetyError('account-not-ready');return this.selected.isDoorbot;}
  private assertSelectedRequest(request:{cameraId:string;signal:AbortSignal}):void {
    this.allowed();if(this.state!=='ready'||request.cameraId!==this.permit!.cameraId)throw new SafetyError('signalling-scope-denied');
    if(request.signal.aborted||this.active.size>=4)throw new SafetyError('signalling-unavailable');
  }
  private async readSelectedNow(request:{cameraId:string;signal:AbortSignal},deadline:number):Promise<CameraData> {
    this.assertSelectedRequest(request);
    const signal=AbortSignal.any([request.signal,this.abort.signal]);
    if(this.clock.now()>=deadline)throw new SafetyError('account-operation-timeout');
    const inventory=await this.bounded(this.track(this.transport!.fetchRingDevices(signal)),deadline-this.clock.now());
    this.allowed();if(signal.aborted)throw new SafetyError('signalling-unavailable');
    if(this.clock.now()>=deadline)throw new SafetyError('account-operation-timeout');
    const next=selectInventoryCamera(inventory,this.permit!.cameraId,this.options.expectedCamera);
    if(next.data.kind!==this.selected!.data.kind || next.data.description!==this.selected!.data.description ||
       next.isDoorbot!==this.selected!.isDoorbot) throw new SafetyError('account-camera-identity-changed');
    this.selected=next;
    return structuredClone(this.selected.data);
  }
  /** Fresh selected metadata on media demand only; no polling, objects or signalling ticket. */
  async refreshSelectedData(request:{cameraId:string;signal:AbortSignal}):Promise<CameraData> {
    this.assertSelectedRequest(request);
    try {return await this.readSelectedNow(request,Math.min(this.permit!.expiresAtMs,this.clock.now()+5000));}
    catch(error){if(error instanceof SafetyError&&error.code==='account-operation-timeout')this.fail();throw new SafetyError('selected-data-request-failed');}
  }
  async requestSignallingTicket(request:{cameraId:string;signal:AbortSignal}):Promise<{ticket:string}> {
    this.assertSelectedRequest(request);
    const signal=AbortSignal.any([request.signal,this.abort.signal]);
    const deadline=Math.min(this.permit!.expiresAtMs,this.clock.now()+5000);
    try {
      // Ring mode/privacy can change after initialization. Recheck on actual media demand,
      // without constructing other cameras or maintaining an idle polling loop.
      const current=await this.readSelectedNow(request,deadline);
      this.allowed();if(signal.aborted)throw new SafetyError('signalling-unavailable');
      if(this.clock.now()>=deadline)throw new SafetyError('account-operation-timeout');
      if(current.settings.live_view_disabled===true)throw new SafetyError('ring-live-view-disabled');
      const result=await this.bounded(this.track(this.transport!.requestSignallingTicket(signal)),deadline-this.clock.now());
      this.allowed();if(signal.aborted||typeof result.ticket!=='string'||result.ticket.length<1||result.ticket.length>16384)throw new SafetyError('invalid-signalling-ticket');
      return {ticket:result.ticket};
    } catch(error) {
      if(error instanceof SafetyError&&error.code==='account-operation-timeout')this.fail();
      throw new SafetyError('signalling-request-failed');
    }
  }
  private retireTransport(): Promise<void> {
    const transport=this.transport;if(!transport)return Promise.resolve();
    const existing=this.retiring.get(transport);if(existing)return existing;
    const operation=this.bounded(Promise.resolve().then(async()=>{
      this.camera?.disconnect();this.camera=undefined;this.selected=undefined;
      await transport.close();
      // An abort settles fetch and then the SDK continuation. Drain that chain
      // within the existing cleanup deadline before checking transport proof.
      await Promise.allSettled([...this.active]);
      if(!await transport.proveClosed())throw new SafetyError('account-closure-unproved');
      if(this.transport===transport)this.transport=undefined;
    }),this.options.cleanupTimeoutMs??3000).catch(()=>{this.state='quarantined';throw new SafetyError('account-closure-unproved');});
    this.retiring.set(transport,operation);void operation.catch(()=>{});return operation;
  }
  close():Promise<void> {
    if(this.closing)return this.closing;
    this.abort.abort();this.clock.clearTimeout(this.expiry);
    this.closing=Promise.resolve().then(async()=>{
      await this.retireTransport();
      try {await this.bounded(Promise.allSettled([...this.active,...this.tokenTasks]),this.options.cleanupTimeoutMs??3000);}
      catch {this.state='quarantined';throw new SafetyError('account-closure-unproved');}
      if(this.state!=='quarantined')this.state='closed';this.emit('account-closed');
    });return this.closing;
  }
  status(){return{state:this.state,attempts:this.attempts,selected:this.selected!==undefined,inFlight:this.active.size};}
}

export interface SdkAccountRuntime {
  /** Must verify an explicit account lease in the dedicated supervised host. Never supplied by default. */
  assertAuthorized(): void;
  /** Host must suppress raw SDK stdout/stderr; diagnostics here contain fixed codes only. */
  sanitizedStdio: true;
  /** Independent transport/process proof; no stock implementation is claimed. */
  proveClosed(): boolean | Promise<boolean>;
}
export interface SdkAccountBindings {
  createApi?(options: RingApiOptions & {refreshToken: string}): Pick<RingApi, 'restClient'|'onRefreshTokenUpdated'|'disconnect'>;
  createPush(options: ConstructorParameters<typeof PushReceiver>[0]): Pick<PushReceiver,
    'whenReady'|'onNotification'|'onCredentialsChanged'|'on'|'connect'|'destroy'|'fcmToken'>;
  createCamera?(data: CameraData, isDoorbot: boolean, rest: RingRestClient): RingCamera;
}
export interface SdkAccountTransportOptions {
  refreshToken: string; systemId: string; runtime: SdkAccountRuntime;
  pushCredentials?: Credentials;
  callbacks: AccountCallbacks;
  /** Inject public SDK-compatible transports in isolated tests; no globals or real sockets needed. */
  bindings?: SdkAccountBindings;
}
/** Actual public SDK bindings. Import is inert; construction requires an explicit supervised runtime. */
export function createRingSdkAccountTransport(options: SdkAccountTransportOptions): RingAccountTransport {
  if(!options.runtime||options.runtime.sanitizedStdio!==true||!options.refreshToken||!options.systemId)throw new SafetyError('supervised-account-runtime-required');
  options.runtime.assertAuthorized();
  // Public SDK logging hook. This factory belongs in its own supervised account host.
  useLogger({logInfo(){},logError(){}});
  const bindings=options.bindings??{createPush:(config:ConstructorParameters<typeof PushReceiver>[0])=>new PushReceiver(config)};
  const createApi=bindings.createApi??((config:RingApiOptions&{refreshToken:string})=>new RingApi(config));
  const api=createApi({refreshToken:options.refreshToken,systemId:options.systemId,controlCenterDisplayName:'Halo single-camera qualification',debug:false} as RingApiOptions&{refreshToken:string});
  const rest=api.restClient;let closed=false,push:ReturnType<SdkAccountBindings['createPush']>|undefined,camera:RingCamera|undefined;
  const disposers:Array<()=>void>=[];const operations=new Set<Promise<unknown>>();const abort=new AbortController();
  let selectedId:number|undefined;
  const track=<T>(p:Promise<T>)=>{operations.add(p);void p.finally(()=>operations.delete(p)).catch(()=>{});return p;};
  const guard=()=>{if(closed)throw new SafetyError('account-transport-closed');options.runtime.assertAuthorized();};
  const http=bindings.createApi ? undefined : singleAttemptSdk();
  // Reuse the SDK's cached auth, hardware identity and token rotation. One
  // application session for this account run, no session per privacy read.
  let session: Promise<void>|undefined, rotation: Promise<void>|undefined;
  async function begin(signal: AbortSignal) {
    if (!http) return;
    options.callbacks.diagnostic?.('account-refresh-started');
    await http.run('refresh','POST','https://oauth.ring.com/oauth/token',signal,()=>rest.getCurrentAuth());
    await rotation;
    guard();
    options.callbacks.diagnostic?.('account-session-started');
    await http.run('session','POST',clientApi('session'),signal,()=>rest.getSession());
  }
  const request=async<T>(url:string,method:string,json?:object,signal?:AbortSignal):Promise<T>=>{
    guard();
    const combined=AbortSignal.any([abort.signal,AbortSignal.timeout(5000),...(signal?[signal]:[])]);
    const call=()=>rest.request<T>({url,method,json,signal:combined,allowNoResponse:true,timeout:5000});
    try{return await track(http ? http.run('request',method,url,combined,call) : call());}
    catch{throw new SafetyError('ring-request-failed');}
  };
  async function inventory(signal: AbortSignal): Promise<RawRingInventory> {
    guard();
    const combined=AbortSignal.any([abort.signal,signal,AbortSignal.timeout(session ? 5000 : 12000)]);
    combined.throwIfAborted();
    await (session ??= begin(combined));
    guard();combined.throwIfAborted();
    const url=clientApi('ring_devices');
    options.callbacks.diagnostic?.('account-device-list-started');
    const read=()=>rest.request<unknown>({url,method:'GET',signal:combined,allowNoResponse:true});
    const raw=http ? await http.run('inventory','GET',url,combined,read) : await read();
    guard();combined.throwIfAborted();
    return cameraInventory(raw);
  }
  const tokens=api.onRefreshTokenUpdated.subscribe(({newRefreshToken})=>{
    if(closed)return;
    rotation=options.callbacks.refreshToken(newRefreshToken);
    void rotation.catch(()=>options.callbacks.failure());
  });
  disposers.push(()=>tokens.unsubscribe());
  const subscriptions:Promise<unknown>[]=[];
  return {
    fetchRingDevices:signal=>track(inventory(signal)),
    selectCamera(data,isDoorbot,monitorEvents){
      guard();if(camera||selectedId!==undefined)throw new SafetyError('only-one-camera');selectedId=data.id;
      if(!monitorEvents)return;
      // The constructor subscribes to selected-camera ding+motion only. No full account graph or 65s active-ding timer is created.
      const scopedRest={onSession:EMPTY,request:(input:{url:string;method?:string})=>{
        const allowed=[clientApi(`doorbots/${selectedId}/subscribe`),clientApi(`doorbots/${selectedId}/motions_subscribe`)];
        if(input.method!=='POST'||!allowed.includes(input.url))return Promise.reject(new SafetyError('camera-rest-scope-denied'));
        const task=request(input.url,'POST');subscriptions.push(task);return task;
      }} as unknown as RingRestClient;
      camera=bindings.createCamera?bindings.createCamera(data,isDoorbot,scopedRest):new RingCamera(data,isDoorbot,scopedRest,true);return camera;
    },
    async startEvents(signal){
      guard();if(!camera)throw new SafetyError('account-events-not-authorized');
      options.callbacks.diagnostic?.('account-event-subscriptions-started');
      await Promise.all(subscriptions);guard();if(signal.aborted)throw new SafetyError('account-transport-closed');
      options.callbacks.diagnostic?.('account-push-connection-started');
      push=bindings.createPush({firebase:{apiKey:'AIzaSyCv-hdFBmmdBBJadNy-TFwB-xN_H5m3Bk8',projectId:'ring-17770',messagingSenderId:'876313859327',appId:'1:876313859327:android:e10ec6ddb3c81f39'},credentials:options.pushCredentials,debug:false});
      const receiver=push;
      const connect=receiver.connect.bind(receiver);
      let connectionAttempted=false;
      // Parser and heartbeat failures can schedule connect() without emitting
      // ON_DISCONNECT. A physical batch grants one event connection attempt.
      receiver.connect=async()=>{
        if (connectionAttempted) {
          receiver.destroy();
          void receiver.whenReady.catch(()=>{});
          if (!closed) {
            options.callbacks.diagnostic?.('account-push-reconnect-blocked');
            options.callbacks.failure();
          }
          return;
        }
        connectionAttempted=true;
        await connect();
      };
      void receiver.whenReady.catch(()=>{});
      disposers.push(receiver.onNotification(envelope=>{if(!closed)options.callbacks.notification(envelope);}) as ()=>void);
      disposers.push(receiver.onCredentialsChanged(({newCredentials})=>{if(!closed)void options.callbacks.pushCredentials(newCredentials).catch(()=>options.callbacks.failure());}) as ()=>void);
      disposers.push(receiver.on('ON_DISCONNECT',()=>{
        // The component schedules reconnect after invoking listeners. Retire on the following microtask, canceling that retry.
        queueMicrotask(()=>{receiver.destroy();void receiver.whenReady.catch(()=>{});if(!closed)options.callbacks.failure();});
      }) as ()=>void);
      disposers.push(receiver.on('ON_CONNECT', () => {
        if (!closed) options.callbacks.diagnostic?.('account-push-socket-connected');
      }) as () => void);
      const connecting = track(http
        ? http.connectPush(AbortSignal.any([abort.signal, signal]), () => receiver.connect(), options.callbacks.diagnostic)
        : receiver.connect());
      try {await connecting;guard();if(signal.aborted)throw new SafetyError('account-transport-closed');
        options.callbacks.diagnostic?.('account-push-ready');
        const token=receiver.fcmToken;if(!token)throw new SafetyError('push-token-missing');
        const register=()=>request(clientApi('device'),'PATCH',{device:{metadata:{...rest.baseSessionMetadata,pn_dict_version:'2.0.0',pn_service:'fcm'},os:'android',push_notification_token:token}},signal);
        options.callbacks.diagnostic?.('account-push-registration-started');
        await register();
        let refresh:Promise<void>|undefined;let refreshes=0;
        // ReplaySubject immediately replays the bootstrap session. Its
        // subscriptions and push token were just registered above.
        let subscribing=true;
        const sessionSubscription=rest.onSession.subscribe(()=>{
          if(subscribing||closed||refresh)return;
          if(++refreshes>8){options.callbacks.failure();return;}
          refresh=Promise.resolve().then(async()=>{
            guard();await request(clientApi(`doorbots/${selectedId}/subscribe`),'POST',undefined,signal);
            await request(clientApi(`doorbots/${selectedId}/motions_subscribe`),'POST',undefined,signal);await register();
          });void refresh.catch(()=>{if(!closed)options.callbacks.failure();}).finally(()=>{refresh=undefined;});
        });subscribing=false;disposers.push(()=>sessionSubscription.unsubscribe());
      }finally{if(closed||signal.aborted){receiver.destroy();void receiver.whenReady.catch(()=>{});}}
    },
    requestSignallingTicket:signal=>{if(selectedId===undefined)throw new SafetyError('camera-not-selected');return request<{ticket:string}>(appApi('clap/ticket/request/signalsocket'),'POST',undefined,signal);},
    async close(){if(closed)return;closed=true;abort.abort();for(const dispose of disposers)dispose();camera?.disconnect();push?.destroy();if(push)void push.whenReady.catch(()=>{});rest.clearTimeouts();api.disconnect();http?.close();},
    async proveClosed(){return closed&&operations.size===0&&await options.runtime.proveClosed();},
  };
}

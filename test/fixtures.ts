import { Subject } from 'rxjs';
import { RingCamera, PushNotificationAction } from 'ring-client-api';
import type { Clock } from '../src/safety.ts';

export class ManualClock implements Clock {
  time = 0; serial = 0; timers = new Map<number, { at: number; callback: () => void }>();
  now = () => this.time;
  setTimeout = (callback: () => void, ms: number) => {
    const id = ++this.serial; this.timers.set(id, { at: this.time + ms, callback }); return id;
  };
  clearTimeout = (id: unknown) => { this.timers.delete(id as number); };
  async advance(ms: number) {
    const end = this.time + ms;
    for (;;) {
      const next = [...this.timers].filter(([, v]) => v.at <= end).sort((a, b) => a[1].at - b[1].at)[0];
      if (!next) break;
      this.time = next[1].at; this.timers.delete(next[0]); next[1].callback(); await flush();
    }
    this.time = end; await flush();
  }
}
export async function flush() { for (let i = 0; i < 30; i++) await Promise.resolve(); }
export const WALL = Date.parse('2026-11-17T12:00:00Z');
export function notification(options: { id?: string; camera?: number; kind?: 'motion' | 'doorbell'; time?: number } = {}): any {
  return {
    version: '2.0.0', android_config: { category: options.kind === 'doorbell' ? PushNotificationAction.Ding : PushNotificationAction.Motion, body: 'Synthetic fixture' },
    data: { device: { id: options.camera ?? 101, kind: 'doorbell_v4', name: 'Synthetic camera', e2ee_enabled: false },
      event: { ding: { id: options.id ?? 'synthetic-event-1', created_at: new Date(options.time ?? WALL).toISOString(), subtype: 'motion' } } },
  };
}

/** Actual public RingCamera object, completely synthetic REST and no Ring account. */
export function sdkFixture() {
  const calls: { method: string; url: string }[] = [];
  const rest = { onSession: new Subject(), request: async (request: { method: string; url: string }) => {
    if (!/^https:\/\/api\.ring\.com\/clients_api\/doorbots\/101\/(subscribe|motions_subscribe)$/.test(request.url))
      throw new Error('SDK fixture attempted an unexpected API operation');
    calls.push(request); return {};
  } };
  const camera = new RingCamera({ id: 101, kind: 'doorbell_v4', description: 'Synthetic camera', settings: {}, alerts: {} } as any,
    true, rest as any, true);
  let mediaCalls = 0;
  camera.startLiveCall = async () => { mediaCalls++; throw new Error('Physical media unavailable in fixture'); };
  const timers = new Set<ReturnType<typeof setTimeout>>();
  return { camera, calls, get mediaCalls() { return mediaCalls; },
    push(payload: any) {
      // The SDK schedules a 65s notification-expiry timeout without exposing a
      // disposer. Own just timers created synchronously by this fixture call.
      const original = globalThis.setTimeout;
      globalThis.setTimeout = ((...args: any[]) => {
        const timer = Reflect.apply(original, globalThis, args); timers.add(timer); return timer;
      }) as typeof setTimeout;
      try { camera.processPushNotification(payload); } finally { globalThis.setTimeout = original; }
    },
    close() { camera.disconnect(); for (const timer of timers) clearTimeout(timer); timers.clear(); },
  };
}

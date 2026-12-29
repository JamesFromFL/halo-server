import { createHash } from 'node:crypto';
import { PushNotificationAction } from 'ring-client-api';

export interface CameraEvent {
  id: string;
  cameraId: string;
  kind: 'motion' | 'doorbell';
  receivedAtMs: number;
  sourceAgeMs: number;
  occurredAtMs?: number; // Ring epoch, distinct from process-local receipt time
}
type Intake = { accepted: true; event: CameraEvent } | { accepted: false; reason: string };
const object = (value: unknown): Record<string, any> | undefined =>
  value !== null && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, any> : undefined;

/** The public Ring SDK's v2 callback contract. No cloud-recording URL or live-session hint is consumed. */
export function normalizeRingEvent(payload: unknown, cameraId: string, receivedAtMs: number, wallNowMs: number): Intake {
  const p = object(payload), data = object(p?.data), device = object(data?.device);
  const ding = object(object(data?.event)?.ding), config = object(p?.android_config);
  if (!p || !device || !ding || !config || !Number.isFinite(receivedAtMs) || !Number.isFinite(wallNowMs))
    return { accepted: false, reason: 'malformed' };
  if (!Number.isSafeInteger(device.id) || device.id < 1 || String(device.id) !== cameraId)
    return { accepted: false, reason: 'wrong-camera' };
  const kind = config.category === PushNotificationAction.Motion ? 'motion'
    : config.category === PushNotificationAction.Ding ? 'doorbell' : undefined;
  if (!kind) return { accepted: false, reason: 'unsupported-event' };
  if (typeof ding.id !== 'string' || ding.id.length < 1 || ding.id.length > 256 || typeof ding.created_at !== 'string')
    return { accepted: false, reason: 'malformed' };
  const occurredAt = Date.parse(ding.created_at), age = wallNowMs - occurredAt;
  if (!Number.isFinite(occurredAt) || age > 30_000 || age < -5_000)
    return { accepted: false, reason: 'stale-or-clock-skew' };
  // Content-free run-local correlation; never record the original payload/device name.
  const id = createHash('sha256').update(`${cameraId}:${ding.id}:${kind}`).digest('hex').slice(0, 24);
  return { accepted: true, event: { id, cameraId, kind, receivedAtMs, sourceAgeMs: age, occurredAtMs: occurredAt } };
}

export interface EventSubscription { unsubscribe(): void }
export interface SelectedCameraEvents {
  readonly id: number;
  readonly onNewNotification: { subscribe(next: (payload: unknown) => void): EventSubscription };
}

/** Attaches only to the explicitly selected camera object; never constructs an account or discovers devices. */
export function attachRingEvents(camera: SelectedCameraEvents, options: {
  cameraId: string; now: () => number; wallNow: () => number;
  accepted: (event: CameraEvent) => void; rejected: (reason: string) => void;
}): EventSubscription {
  if (String(camera.id) !== options.cameraId) throw new Error('camera-not-permitted');
  return camera.onNewNotification.subscribe(payload => {
    const result = normalizeRingEvent(payload, options.cameraId, options.now(), options.wallNow());
    if (result.accepted) options.accepted(result.event); else options.rejected(result.reason);
  });
}

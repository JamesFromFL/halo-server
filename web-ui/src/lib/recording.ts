import type { CameraPage, Device } from './types.ts';

export function recordingCamera(page: CameraPage | null, device: Device | undefined) {
  if (
    !page ||
    !device ||
    page.profile_id !== device.scope.profile_id ||
    page.account_generation !== device.scope.account_generation ||
    !Array.isArray(page.cameras)
  )
    return undefined;
  return page.cameras.find((row) => row?.camera_id === device.camera_id);
}

export function recordingEligibility(
  fresh: boolean,
  selected: boolean,
  available: unknown,
  camera: Record<string, unknown> | undefined,
) {
  if (!fresh)
    return {
      eligible: false,
      label: 'Unknown',
      detail: 'Reconnect to Halo to check this camera’s event recording.',
    };
  if (!selected)
    return {
      eligible: false,
      label: 'Not selected',
      detail: 'Expose this camera in Apple Home before enabling event recording.',
    };
  if (!camera || available !== true)
    return {
      eligible: false,
      label: 'Unavailable',
      detail: 'Recording details are unavailable. Refresh this device before continuing.',
    };
  return camera.recording_supported === true
    ? {
        eligible: true,
        label: 'Video available',
        detail:
          'Video-capable cameras can use event recording regardless of model or power source.',
      }
    : {
        eligible: false,
        label: 'Video unavailable',
        detail: 'Halo needs a discovered video-capable camera to enable event recording.',
      };
}

const stages: Record<string, [string, Record<string, string>]> = {
  trigger: [
    'Ring event',
    {
      offered: 'Offered',
      active: 'Active',
      denied: 'Denied',
      expired: 'Expired',
      offline: 'Offline',
    },
  ],
  format: [
    'Recording format',
    { selected: 'Selected', cleared: 'Cleared', restored: 'Restored', rejected: 'Rejected' },
  ],
  request: ['Home hub request', { accepted: 'Accepted', rejected: 'Rejected' }],
  source: ['Ring stream', { opening: 'Opening', ready: 'Ready', failed: 'Failed' }],
  queued: ['Queued for transfer', { init: 'Initial data', fragment: 'Media fragment' }],
  init: ['Initial data', { sent: 'Sent' }],
  fragment: ['Media fragments', { sent: 'Sent' }],
  final: ['Final data', { sent: 'Sent' }],
  hds: ['Home hub transfer', { acknowledged: 'Acknowledged', closed: 'Closed' }],
  stop: ['Recording source', { released: 'Released', cleanup_failed: 'Cleanup failed' }],
};

const failures: Record<string, string> = {
  source_timeout: 'Ring stream timed out',
  source_failed: 'Ring stream failed',
  invalid_output: 'Invalid recording output',
  timeout: 'Recording timed out',
  no_keyframe: 'No decodable keyframe',
  audio_alignment: 'Audio timing mismatch',
  cadence: 'Video frame rate mismatch',
  continuity: 'Media discontinuity',
  encoder: 'Encoder failed',
  transport: 'Transfer failed',
  cleanup_pending: 'Release unconfirmed',
};

const timingLabels: Record<string, string> = {
  push_received: 'Push received',
  motion_sent: 'Motion sent to adapter',
  motion_applied: 'HomeKit motion updated',
  request: 'Home hub requested recording',
  request_received: 'Request reached Halo',
  source_ready: 'Source ready',
  first_idr: 'First keyframe',
  first_audio: 'First audio',
  first_fragment: 'First fragment',
  final_fragment: 'Final fragment',
  acknowledged: 'Home hub acknowledged',
  released: 'Source released',
};

function timeline(value: unknown) {
  if (!object(value)) return [];
  return Object.entries(timingLabels)
    .flatMap(([key, title]) => {
      const offset = value[key];
      if (typeof offset !== 'number' || !Number.isSafeInteger(offset) || Math.abs(offset) > 3600000)
        return [];
      return [{ title, offset, time: (offset < 0 ? '−' : '+') + duration(Math.abs(offset)) }];
    })
    .sort((a, b) => a.offset - b.offset);
}

export function deliveryLabel(
  fresh: boolean,
  device: Device,
  detail: ReturnType<typeof recordingActivity> = null,
) {
  if (!fresh) return 'Delivery unknown';
  const failure = device.homekit.delivery_failure;
  if (failure) return label(failures, failure);
  const latest = device.homekit.latest_delivery;
  if (latest && Object.hasOwn(stages, latest.stage)) {
    const [title, labels] = stages[latest.stage];
    return title + ' · ' + label(labels, latest.outcome);
  }
  return (
    detail?.failure ??
    (detail ? detail.latest.title + ' · ' + detail.latest.result : 'No delivery reported')
  );
}

const endings: Record<string, string> = {
  quiet: 'Activity stopped',
  new_incident: 'New event',
  limit: 'Time limit reached',
  controller_stop: 'Home hub stopped recording',
  source_failed: 'Ring stream failed',
  transfer_failed: 'Transfer failed',
  privacy: 'Privacy restriction',
  shutdown: 'Server shutdown',
  cleanup_failed: 'Cleanup failed',
  complete: 'Session ended',
};

function label(labels: Record<string, string>, value: unknown) {
  return typeof value === 'string' && Object.hasOwn(labels, value) ? labels[value] : 'Unknown';
}

function duration(value: unknown): string | null {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) return null;
  return value < 1000 ? `${value} ms` : `${value / 1000} s`;
}

function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

/** Keep only reported observations. A transfer receipt cannot establish Apple Home playback. */
export function recordingActivity(fresh: boolean, trace: unknown) {
  if (!fresh || !object(trace) || typeof trace.active !== 'boolean' || !object(trace.stages))
    return null;
  const entries = [];
  for (const [key, [title, labels]] of Object.entries(stages)) {
    const stage = trace.stages[key];
    if (!object(stage)) continue;
    const { at, count, outcome } = stage;
    if (
      typeof at !== 'number' ||
      !(at > 0 && at <= 8.64e12) ||
      typeof count !== 'number' ||
      !Number.isSafeInteger(count) ||
      count < 1
    )
      continue;
    const code =
      key === 'hds' && typeof outcome === 'string' ? /^closed_(\d{1,5})$/.exec(outcome) : null;
    entries.push({
      at,
      title,
      count,
      result: code ? `Closed (code ${code[1]})` : label(labels, outcome),
    });
  }
  entries.sort((a, b) => a.at - b.at);
  const latest = entries.at(-1);
  if (!latest) return null;
  return {
    entries,
    latest,
    timings: timeline(trace.timings_ms),
    traceId:
      typeof trace.trace_id === 'string' && /^[a-f0-9]{12}$/.test(trace.trace_id)
        ? trace.trace_id
        : null,
    failure: trace.failure_code == null ? null : label(failures, trace.failure_code),
    prebuffer: duration(trace.prebuffer_ms),
    active: trace.active,
    cleanupFailed: trace.end_reason === 'cleanup_failed',
    owner: trace.active && trace.owner === 'homekit_recording' ? 'HomeKit recording' : null,
    remaining: trace.active ? duration(trace.deadline_ms) : null,
    elapsed: duration(trace.elapsed_ms),
    video: duration(trace.video_delay_ms),
    audio: duration(trace.audio_delay_ms),
    ending: !trace.active && trace.end_reason != null ? label(endings, trace.end_reason) : null,
  };
}

export function recordingReadiness(
  fresh: boolean,
  value: unknown,
  activity: ReturnType<typeof recordingActivity> = null,
): string {
  if (!fresh) return 'Unknown';
  if (activity?.cleanupFailed) return 'Release unconfirmed';
  if (activity?.active) return 'Recording session active';
  switch (value) {
    case 'disabled':
      return 'Disabled';
    case 'unavailable':
      return 'Unavailable';
    case 'waiting_for_format':
      return 'Waiting for Apple Home format';
    case 'waiting_for_event':
      return 'Waiting for event';
    default:
      return 'Unknown';
  }
}

/** Fixed diagnostic vocabulary. Raw decoder/SDK exceptions must never cross IPC. */
const reasons = new Set([
  'source-sender-clock-not-ready', 'source-clock-identity-mismatch',
  'live-source-clock-invalid', 'live-source-clock-identity-changed',
  'live-source-clock-discontinuity', 'live-source-clock-drift',
  'source-audio-unavailable', 'source-audio-cancelled',
  'media-branch-denied', 'media-worker-input-not-ready',
  'copied-source-complete-idr-unavailable', 'copied-source-start-timestamp-missing', 'copied-source-startup-expired',
  'unsupported-live-selection', 'invalid-live-transport',
  'invalid-recording-output', 'recording-finalization-failed', 'live-transport-failed',
  'live-not-available', 'live-not-owned', 'media-not-ready',
  'live-start-canceled', 'live-operation-canceled', 'live-reconfigure-canceled', 'media-branch-canceled',
  'invalid-media-deadline', 'invalid-media-video-selection', 'selected-h264-level-exceeded',
  'media-input-port-unavailable', 'media-input-send-failed', 'media-input-backpressure',
  'media-sdp-input-failed', 'media-worker-start-failed', 'media-source-identity-changed', 'live-worker-ended',
  'live-generation-failed', 'live-reconfiguration-failed',
  'relay-transport-invalid', 'relay-bind-failed', 'relay-closed',
  'relay-generation-denied', 'relay-generation-bind-failed', 'relay-generation-unavailable',
  'relay-generation-keyframe-clock-timeout', 'relay-generation-closed',
  'relay-socket-failed', 'relay-generation-socket-failed', 'relay-output-exceeds-mtu',
  'relay-send-backpressure', 'relay-send-failed',
  'other-media-failure',
]);
export function isMediaFailureReason(value: unknown): value is string {
  return typeof value === 'string' && reasons.has(value);
}
export function mediaFailureReason(error: unknown): string {
  return error instanceof Error && isMediaFailureReason(error.message) ? error.message : 'other-media-failure';
}
/** A cancellation code still requires independent, explicit owner intent. */
export function isMediaCancellationReason(error: unknown): boolean {
  return error instanceof Error && [
    'source-audio-cancelled', 'media-branch-canceled', 'live-start-canceled',
    'live-operation-canceled', 'live-reconfigure-canceled', 'relay-generation-closed', 'relay-closed',
  ].includes(error.message);
}

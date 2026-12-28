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

export function recordingReadiness(fresh: boolean, value: unknown): string {
  if (!fresh) return 'Unknown';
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

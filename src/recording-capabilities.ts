import type { CameraRecordingOptions } from '@homebridge/hap-nodejs';

/** Shared by the runnable accessory and its wire-advertisement regression. */
export function qualificationRecordingCapabilities(): CameraRecordingOptions {
  return {
    prebufferLength: 4000,
    mediaContainerConfiguration: { type: 0, fragmentLength: 4000 },
    video: {
      type: 0,
      parameters: { profiles: [0, 1, 2], levels: [0, 1, 2] },
      // Recording requires both 1080p/720p and 15 fps plus 24 or 30 fps.
      // Each selection describes an output, not a change to the Ring source.
      resolutions: [[1920, 1080, 30], [1920, 1080, 15], [1280, 720, 30], [1280, 720, 15], [640, 360, 30]],
    },
    audio: { codecs: { type: 0, audioChannels: 1, samplerate: [1, 2, 3, 5] } },
  };
}

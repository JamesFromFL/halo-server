import { createSocket } from 'node:dgram';
import type { Socket } from 'node:dgram';
import type { StartStreamRequest } from '@homebridge/hap-nodejs';
import type { HomeKitLiveFactory } from './homekit-live.ts';
import { GuardedRingHandle } from './guarded-ring.ts';
import { RunMetrics } from './metrics.ts';

async function closeSocket(socket: Socket): Promise<void> {
  await new Promise<void>(resolve => { try { socket.close(() => resolve()); } catch { resolve(); } });
}
/** Explicit projection only: negotiated keys, endpoints and session identities never enter telemetry. */
function mediaSelection(selected: StartStreamRequest) {
  const v = selected.video, a = selected.audio;
  const codec = ['OPUS', 'PCMU', 'PCMA', 'AAC-eld', 'mSBC', 'AMR', 'AMR-WB'].includes(a.codec)
    ? a.codec.toLowerCase() : 'unsupported';
  return {videoWidth: v.width, videoHeight: v.height, videoFps: v.fps, videoProfile: v.profile, videoLevel: v.level,
    videoBitrateKbps: v.max_bit_rate, videoMtu: v.mtu, videoRtcpIntervalMs: v.rtcp_interval * 1000,
    audioCodec: codec, audioRateKhz: a.sample_rate, audioChannels: a.channel, audioPacketMs: a.packet_time,
    audioBitrateMode: a.bit_rate, audioBitrateKbps: a.max_bit_rate, audioRtcpIntervalMs: a.rtcp_interval * 1000};
}
/** All remote addresses have already passed HomeKitLiveDelegate's exact test grant. */
export function guardedLiveFactory(metrics: RunMetrics): HomeKitLiveFactory {
  return {
    async reserve({ address, signal }) {
      const sockets = [createSocket('udp4'), createSocket('udp4')];
      try {
        await Promise.all(sockets.map(socket => new Promise<void>((resolve, reject) => {
          socket.once('error', reject); socket.bind(0, address, resolve);
        })));
        if (signal.aborted) throw new Error('prepare-cancelled');
        let closing: Promise<void> | undefined;
        return { video: sockets[0].address().port, audio: sockets[1].address().port,
          close: () => closing ??= Promise.all(sockets.map(closeSocket)).then(() => {}) };
      } catch { await Promise.all(sockets.map(closeSocket)); throw new Error('prepare-ports-unavailable'); }
    },
    async start(request, signal) {
      if (!(request.source instanceof GuardedRingHandle) || signal.aborted) throw new Error('guarded-source-required');
      const source = request.source;
      const started = performance.now();
      let selection = mediaSelection(request.selected);
      metrics.emit('live.selection.requested', selection);
      const view = await source.startLive({ prepared: request.prepared, selected: request.selected, local: request.local, ssrc: request.ssrc,
        maximumDurationMs: Math.max(1, Math.min(90_000, request.deadlineMs - performance.now())) }, signal);
      metrics.observe('live_media_initialization', performance.now() - started);
      metrics.emit('live.selection.applied', selection);
      let proved = false; let closing: Promise<void> | undefined;
      return {
        failure: view.failure,
        async reconfigure(request) {
          const v = request.video;
          const next = {...selection, videoWidth: v.width, videoHeight: v.height, videoFps: v.fps,
            videoBitrateKbps: v.max_bit_rate, videoRtcpIntervalMs: v.rtcp_interval * 1000};
          metrics.emit('live.reconfigure.requested', next);
          await source.process.rpc.call('liveReconfigure', request);
          selection = next;
          metrics.emit('live.reconfigure.applied', selection);
        },
        close: () => closing ??= view.close().then(() => { proved = view.proveClosed(); }),
        proveClosed: () => proved && view.proveClosed(),
      };
    },
  };
}

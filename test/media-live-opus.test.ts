import test, { after } from 'node:test';
import assert from 'node:assert/strict';
import { createSocket } from 'node:dgram';
import type { Socket } from 'node:dgram';
import { randomBytes } from 'node:crypto';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { mkdtemp, writeFile, readFile, rm, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RtpPacket, SrtpSession, SrtcpSession, ProtectionProfileAes128CmHmacSha1_80 } from 'werift-rtp';
import type { PrepareStreamRequest, StartStreamRequest } from '@homebridge/hap-nodejs';
import { ReceivedMedia } from '../src/media/received-media.ts';
import { assertPrivateLoopback } from '../src/live-prototype.ts';
import { syntheticRtpSource, annexB, opusOgg } from './media-fixture.ts';
import { opusSamples, pcmStatistics } from '../scripts/analyze-source.ts';

const exec = promisify(execFile);
function compareSelectedRate(reference: Buffer, candidate: Buffer, rate: number, inputOffset: number) {
  const source = Float64Array.from({ length: reference.length / 4 }, (_, at) => reference.readFloatLE(at * 4));
  const delivered = Float64Array.from({ length: candidate.length / 4 }, (_, at) => candidate.readFloatLE(at * 4));
  // Use a fixed window after encoder startup with a fine content-alignment grid.
  // Variable overlap and a 1 ms coarse scan can select the wrong chirp phase.
  // The measured delay is reported only; the media itself is never shifted.
  // RTP identifies which source sample entered this encoder. Keep the same
  // comparison window and maximum residual lag even for a delayed start.
  assert.ok(Number.isSafeInteger(inputOffset) && inputOffset >= 0);
  const first = Math.round(rate / 4), count = Math.min(Math.round(rate / 2), source.length - inputOffset - rate / 2, delivered.length - rate / 2);
  assert.ok(count >= Math.round(rate / 3));
  const score = (lag: number, stride: number) => {
    let cross = 0, xx = 0, yy = 0;
    for (let at = first; at < first + count; at += stride) { const x = source[at + inputOffset], y = delivered[at + lag]; cross += x * y; xx += x * x; yy += y * y; }
    return cross / Math.sqrt(xx * yy);
  };
  const grid = Math.max(1, Math.floor(rate / 12000)), stride = Math.max(1, Math.floor(rate / 6000)), maximumLag = Math.round(rate / 5);
  let lag = 0, correlation = -Infinity;
  for (let at = -maximumLag; at <= maximumLag; at += grid) { const value = score(at, stride); if (value > correlation) { correlation = value; lag = at; } }
  const coarse = lag; correlation = -Infinity;
  for (let at = coarse - grid; at <= coarse + grid; at++) { const value = score(at, 1); if (value > correlation) { correlation = value; lag = at; } }
  let signal = 0, residual = 0, cross = 0;
  for (let at = first; at < first + count; at++) { const x = source[at + inputOffset], y = delivered[at + lag]; signal += x * x; residual += (x - y) ** 2; cross += x * y; }
  return { sourceStartSample: first + inputOffset, outputStartSample: first + lag, inputOffsetSamples: inputOffset,
    normalizedCorrelation: correlation, measuredCandidateLagSamples: lag, measuredCandidateLagMs: lag * 1000 / rate,
    comparedRateHz: rate, comparedSamples: count, sourceReferencedSnrDb: 10 * Math.log10(signal / residual), gain: cross / signal };
}
async function udp(): Promise<Socket> {
  const socket = createSocket('udp4');
  await new Promise<void>((resolve, reject) => { socket.once('error', reject); socket.bind(0, '127.0.0.1', resolve); });
  return socket;
}
async function close(socket: Socket): Promise<void> { await new Promise<void>(resolve => { try { socket.close(() => resolve()); } catch { resolve(); } }); }
const qualified: object[] = [];
for (const loaded of [false, true]) for (const sampleRateKHz of [16, 24]) for (const packetTimeMs of [20, 40, 60]) {
  test(`negotiated live Opus ${sampleRateKHz} kHz mono / ${packetTimeMs} ms authenticates and decodes actual received media (${loaded ? 'delayed scheduler' : 'idle'})`, { timeout: 20000 }, async () => {
    assertPrivateLoopback();
    const receivers = [await udp(), await udp()], reservations = [await udp(), await udp()];
    const local = { video: reservations[0].address().port, audio: reservations[1].address().port };
    await Promise.all(reservations.map(close));
    const sessionID = `opus-${sampleRateKHz}-${packetTimeMs}`;
    const prepared: PrepareStreamRequest = { sessionID, sourceAddress: '127.0.0.1', targetAddress: '127.0.0.1', addressVersion: 'ipv4',
      video: { port: receivers[0].address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14) },
      audio: { port: receivers[1].address().port, srtpCryptoSuite: 0, srtp_key: randomBytes(16), srtp_salt: randomBytes(14) } };
    const selected: StartStreamRequest = { sessionID, type: 'start' as StartStreamRequest['type'],
      video: { codec: 0, profile: 0, level: 0, packetizationMode: 0, width: 320, height: 180, fps: 15, pt: 99, ssrc: 1, max_bit_rate: 500, rtcp_interval: 0.5, mtu: 1200 },
      audio: { codec: 'OPUS' as StartStreamRequest['audio']['codec'], channel: 1, bit_rate: 0, sample_rate: sampleRateKHz, packet_time: packetTimeMs,
        pt: 110, ssrc: 2, max_bit_rate: 32, rtcp_interval: 0.5, comfort_pt: 13, comfortNoiseEnabled: false } };
    const media = new ReceivedMedia({ video: { payloadType: 96 }, audio: { codec: 'opus', payloadType: 111, channels: 1 }, requestKeyFrame() {} });
    const packets: Buffer[][] = [[], []], reports: number[] = [0, 0], errors: unknown[] = [];
    const audioSenderClocks: {ntp: number; timestamp: number}[] = [];
    let enough!: () => void; const completed = new Promise<void>(resolve => { enough = resolve; });
    receivers.forEach((socket, index) => {
      const key = index ? prepared.audio : prepared.video;
      const config = { profile: ProtectionProfileAes128CmHmacSha1_80, keys: { localMasterKey: key.srtp_key, localMasterSalt: key.srtp_salt,
        remoteMasterKey: key.srtp_key, remoteMasterSalt: key.srtp_salt } };
      const rtp = new SrtpSession(config), rtcp = new SrtcpSession(config);
      socket.on('message', (bytes, peer) => {
        try {
          assert.equal(peer.port, index ? local.audio : local.video);
          if (bytes[1] >= 192 && bytes[1] <= 223) { const plain = rtcp.decrypt(bytes); assert.equal(plain[1], 200); reports[index]++;
            if(index)audioSenderClocks.push({ntp:plain.readUInt32BE(8)+plain.readUInt32BE(12)/0x100000000,timestamp:plain.readUInt32BE(16)});return; }
          const raw = rtp.decrypt(bytes), packet = RtpPacket.deSerialize(raw);
          assert.equal(packet.header.payloadType, index ? 110 : 99); assert.equal(packet.header.ssrc, index ? 54321 : 12345);
          packets[index].push(raw);
          if (packets[0].filter(raw => RtpPacket.deSerialize(raw).header.marker).length >= 15 && packets[1].length * packetTimeMs >= 1200) enough();
        } catch (failure) { errors.push(failure); enough(); }
      });
    });
    const directory = await mkdtemp(join(tmpdir(), 'halo-live-opus-'));
    let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined;
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      producer = await syntheticRtpSource(media, 'opus', false, true);
      // Let genuine source RTP advance beyond the 250 ms startup window.
      // Inject a bounded event-loop stall during startup in the loaded matrix.
      if (loaded) await new Promise(resolve => setTimeout(resolve, 650));
      const scheduled = performance.now();
      const scheduler = new Promise<number>(resolve => setTimeout(() => resolve(performance.now() - scheduled - 10), 10));
      if (loaded) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 45);
      const branch = await media.live({ prepared, selected, local, ssrc: { video: 12345, audio: 54321 }, maximumDurationMs: 12000 }, new AbortController().signal);
      await Promise.race([completed, new Promise((_, reject) => { timeout = setTimeout(() => reject(new Error('live-opus-media-timeout')), 7000); })]);
      assert.deepEqual(errors, []);
      const stats = branch.stats(); await branch.close(); assert.equal(branch.proveClosed(), true);
      await media.close(); assert.equal(media.proveClosed(), true); await producer.close();
      const source = producer.packets[1].map(bytes => RtpPacket.deSerialize(bytes).payload); producer = undefined;
      const audio = packets[1].map(raw => RtpPacket.deSerialize(raw));
      assert.ok(audio.length >= Math.ceil(1200 / packetTimeMs)); assert.ok(reports.every(count => count > 0));
      const encodedBandwidths = new Set<number>();
      for (let index = 0; index < audio.length; index++) {
        assert.equal(opusSamples(audio[index].payload), packetTimeMs * 48, 'TOC duration agrees with the controller-selected packet_time');
        const toc = audio[index].payload[0], configuration = toc >> 3;
        const bandwidthHz = configuration < 12 ? [8000, 12000, 16000][configuration >> 2]
          : configuration < 16 ? [24000, 48000][(configuration - 12) >> 1] : [8000, 16000, 24000, 48000][(configuration - 16) >> 2];
        assert.equal(toc & 4, 0, 'actual Opus payload is mono, not just its reconstructed Ogg header');
        assert.ok(bandwidthHz <= sampleRateKHz * 1000, 'actual coded Opus bandwidth respects selected encoder rate'); encodedBandwidths.add(bandwidthHz);
        if (index) {
          assert.equal((audio[index].header.sequenceNumber - audio[index - 1].header.sequenceNumber) & 65535, 1);
          assert.equal((audio[index].header.timestamp - audio[index - 1].header.timestamp) >>> 0, opusSamples(audio[index - 1].payload) * sampleRateKHz / 48, 'legacy HAP wire RTP advances by actual payload duration at the selected clock rate');
        }
      }
      // Independent wire oracle: selected HAP rate, not any production relay helper.
      // RTCP must use the same units as the authenticated output RTP headers.
      const wireClockHz=sampleRateKHz*1000;
      for(let i=1;i<audioSenderClocks.length;i++){const a=audioSenderClocks[0],b=audioSenderClocks[i];
        const ticks=(b.timestamp-a.timestamp)|0;assert.ok(Math.abs(ticks-(b.ntp-a.ntp)*wireClockHz)<=1.1,'sender-report NTP/RTP slope must equal the selected HAP wire clock within one tick');}
      const encoded = opusOgg(audio.map(packet => packet.payload));
      let endGranule = 0n;
      for (let offset = 0; offset < encoded.length;) {
        assert.equal(encoded.toString('ascii', offset, offset + 4), 'OggS');
        endGranule = encoded.readBigUInt64LE(offset + 6); const count = encoded[offset + 26];
        const length = [...encoded.subarray(offset + 27, offset + 27 + count)].reduce((sum, byte) => sum + byte, 0);
        offset += 27 + count + length;
      }
      const expectedSamples48k = audio.reduce((sum, packet) => sum + opusSamples(packet.payload), 0);
      assert.equal(endGranule, BigInt(expectedSamples48k), 'Ogg duration is reconstructed from TOC, not an assumed 20 ms');
      await writeFile(join(directory, 'output.ogg'), encoded); await writeFile(join(directory, 'source.ogg'), opusOgg(source));
      await writeFile(join(directory, 'video.h264'), annexB(packets[0]));
      const probe = JSON.parse((await exec('/usr/bin/ffprobe', ['-v', 'error', '-show_streams', '-show_packets', '-select_streams', 'a:0', '-of', 'json', join(directory, 'output.ogg')], { timeout: 5000, maxBuffer: 2 * 1024 * 1024 })).stdout);
      assert.equal(probe.streams[0].codec_name, 'opus'); assert.equal(probe.streams[0].channels, 1);
      // Opus payload/Ogg decoding remains at 48 kHz. The legacy HomeKit wire
      // timestamp clock is independently selected at 16/24 kHz; it does not
      // change codec payload duration or decoded sample counts.
      assert.equal(Number(probe.streams[0].sample_rate), 48000);
      assert.ok(probe.packets.every((packet: { duration: number }) => packet.duration === packetTimeMs * 48));
      for (const [name, rate] of [['output', 48000], ['selected-rate', sampleRateKHz * 1000], ['source-selected', sampleRateKHz * 1000]] as const) {
        await exec('/usr/bin/ffmpeg', ['-v', 'error', '-c:a', 'libopus', '-i', join(directory, name.startsWith('source') ? 'source.ogg' : 'output.ogg'), '-ac', '1', '-ar', String(rate), '-c:a', 'pcm_f32le', '-f', 'f32le', join(directory, `${name}.pcm`)], { timeout: 5000 });
      }
      const outputPcm = await readFile(join(directory, 'output.pcm'));
      const selectedPcm = await readFile(join(directory, 'selected-rate.pcm'));
      assert.equal(outputPcm.length / 4, expectedSamples48k);
      assert.equal(selectedPcm.length / 4, expectedSamples48k * sampleRateKHz / 48);
      const outputStatistics = pcmStatistics(outputPcm, 1), selectedStatistics = pcmStatistics(selectedPcm, 1, sampleRateKHz * 1000);
      assert.equal(outputStatistics.nearFullScaleSamples, 0); assert.equal(selectedStatistics.nearFullScaleSamples, 0);
      assert.ok(outputStatistics.rms > 0.02); assert.ok(selectedStatistics.rms > 0.02);
      const schedulerDelayMs = await scheduler;
      assert.ok(stats.encoderReadyMs! > 0);
      assert.ok(stats.firstAudioInputOffsetSamples! >= 0);
      if (loaded) assert.ok(schedulerDelayMs >= 30 && stats.firstAudioInputOffsetSamples! > 9600);
      const comparison = compareSelectedRate(await readFile(join(directory, 'source-selected.pcm')), selectedPcm,
        sampleRateKHz * 1000, stats.firstAudioInputOffsetSamples! * sampleRateKHz / 48);
      assert.ok(comparison.normalizedCorrelation > 0.98, JSON.stringify(comparison));
      await exec('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', join(directory, 'video.h264'), '-frames:v', '10', '-pix_fmt', 'yuv420p', '-f', 'rawvideo', join(directory, 'video.yuv')], { timeout: 5000 });
      assert.equal((await readFile(join(directory, 'video.yuv'))).length, 10 * 320 * 180 * 3 / 2);
      qualified.push({ loaded, schedulerDelayMs, selectedEncoderInputRateHz: sampleRateKHz * 1000, selectedPacketTimeMs: packetTimeMs, channels: 1, sourceAndEncoderRtpClockHz: 48000, homeKitAudioWireClockHz: wireClockHz, audioSenderClocks,
        actualCodedBandwidthHz: [...encodedBandwidths],
        probedOpusDecoderRateHz: Number(probe.streams[0].sample_rate), decodedSelectedRateHz: sampleRateKHz * 1000, tocDurationMs: packetTimeMs,
        audioPackets: audio.length, audioSamples48k: expectedSamples48k, outputStatistics, selectedStatistics, sourceComparison: comparison,
        videoFramesDecoded: 10, authenticatedSenderReports: reports, stats, closed: branch.proveClosed() && media.proveClosed() });
    } finally {
      clearTimeout(timeout); await media.close(); await producer?.close(); await Promise.all(receivers.map(close)); await rm(directory, { recursive: true, force: true });
    }
  });
}
after(async () => {
  await mkdir(new URL('../evidence/received-media/', import.meta.url), { recursive: true });
  await writeFile(new URL('../evidence/received-media/live-opus-matrix.json', import.meta.url), JSON.stringify({
    synthetic: true, network: 'private-loopback-only', matrixComplete: qualified.length === 12, qualified,
    source: 'Generated chirp and quieter environmental-tone surrogates encoded to original incoming Opus, not real Ring audio.',
    reconstruction: 'Every received original encoded Opus payload is retained; per-packet Ogg granules come from validated TOC durations. Unknown RTP pre-skip is zero. No missing samples are synthesized.',
    limitation: 'No Apple playback or Ring DSP fidelity claim. Source correlation is content alignment, not end-to-end latency. These steady-state cases do not qualify A/V content synchronization through a quality change.' }, null, 2) + '\n');
});

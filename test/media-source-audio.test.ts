import test from 'node:test';
import assert from 'node:assert/strict';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {mkdtemp, writeFile, readFile, rm, mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {RtpPacket} from 'werift-rtp';
import type {CameraRecordingConfiguration} from '@homebridge/hap-nodejs';
import {ReceivedMedia} from '../src/media/received-media.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {syntheticRtpSource, opusOgg} from './media-fixture.ts';
const exec = promisify(execFile);
const samples = (raw: Buffer) => Float64Array.from({length: raw.length / 2}, (_, at) => raw.readInt16LE(at * 2));
function compare(source: Float64Array, delivered: Float64Array) {
  // Alignment is measured, never applied to the media. Use the same samples for all candidate delays.
  const first = 48000, count = Math.min(72000, source.length - 72000, delivered.length - 72000);
  assert.ok(count >= 24000);
  const score = (lag: number, stride: number) => {
    let xy = 0, xx = 0, yy = 0;
    for (let at = first; at < first + count; at += stride) { const x = source[at], y = delivered[at + lag]; xy += x * y; xx += x * x; yy += y * y; }
    return xy / Math.sqrt(xx * yy);
  };
  let delaySamples = 0, correlation = -Infinity;
  for (let lag = -24000; lag <= 24000; lag += 4) { const value = score(lag, 8); if (value > correlation) { correlation = value; delaySamples = lag; } }
  const coarse = delaySamples;
  correlation = -Infinity;
  for (let lag = coarse - 4; lag <= coarse + 4; lag++) { const value = score(lag, 1); if (value > correlation) { correlation = value; delaySamples = lag; } }
  let signal = 0, residual = 0, cross = 0;
  for (let at = first; at < first + count; at++) { const x = source[at], y = delivered[at + delaySamples]; signal += x * x; residual += (y - x) ** 2; cross += x * y; }
  return {delaySamples, delayMs: delaySamples / 48, correlation, sourceReferencedSnrDb: 10 * Math.log10(signal / residual), gain: cross / signal, comparedSamples: count};
}
for (const channels of [1, 2] as const)
test(`delivered AAC is measured against original mono-coded Opus with ${channels} negotiated channel(s)`, {timeout: 15000}, async () => {
  assertPrivateLoopback();
  const configuration: CameraRecordingConfiguration = {prebufferLength: 4000, eventTriggerTypes: [1],
    mediaContainerConfiguration: {type: 0, fragmentLength: 1000},
    videoCodec: {type: 0, parameters: {profile: 0, level: 0, bitRate: 500, iFrameInterval: 1000}, resolution: [320, 180, 15]},
    audioCodec: {type: 0, audioChannels: 1, bitrateMode: 0, samplerate: 5, bitrate: 96}};
  const media = new ReceivedMedia({video: {payloadType: 96}, audio: {codec: 'opus', payloadType: 111, channels}, requestKeyFrame() {}});
  const dir = await mkdtemp(join(tmpdir(), 'halo-source-audio-')); let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined;
  try {
    producer = await syntheticRtpSource(media, 'opus', false, true);
    const branch = await media.recording({streamId: 7, configuration, audioActive: true, signal: new AbortController().signal}, 8000);
    const chunks: Buffer[] = []; const collect = (async () => { for await (const chunk of branch) chunks.push(chunk.data); })(); void collect.catch(() => {});
    await new Promise(resolve => setTimeout(resolve, 4300)); await branch.finish(); await collect;
    await producer.close(); const sourcePackets = producer.packets[1]; producer = undefined;
    await writeFile(join(dir, 'source.ogg'), opusOgg(sourcePackets.map(packet => RtpPacket.deSerialize(packet).payload)));
    await writeFile(join(dir, 'delivered.mp4'), Buffer.concat(chunks));
    await exec('/usr/bin/ffmpeg', ['-v', 'error', '-c:a', 'libopus', '-i', join(dir, 'source.ogg'), '-ac', '1', '-ar', '48000', '-f', 's16le', join(dir, 'source.pcm')], {timeout: 4000});
    await exec('/usr/bin/ffmpeg', ['-v', 'error', '-i', join(dir, 'delivered.mp4'), '-vn', '-ac', '1', '-ar', '48000', '-f', 's16le', join(dir, 'delivered.pcm')], {timeout: 4000});
    const original = samples(await readFile(join(dir, 'source.pcm'))), delivered = samples(await readFile(join(dir, 'delivered.pcm')));
    const result = compare(original, delivered), clippedSamples = [...delivered].filter(value => Math.abs(value) >= 32767).length;
    assert.ok(result.correlation > 0.995, JSON.stringify(result)); assert.ok(result.sourceReferencedSnrDb > 25, JSON.stringify(result));
    assert.ok(Math.abs(result.gain - 1) < 0.025, JSON.stringify(result)); assert.equal(clippedSamples, 0);
    await mkdir(new URL('../evidence/received-media/', import.meta.url), {recursive: true});
    await writeFile(new URL(`../evidence/received-media/source-audio-comparison${channels === 2 ? '-stereo' : ''}.json`, import.meta.url), JSON.stringify({
      synthetic: true, fixture: 'varying chirp plus two quieter environmental-tone surrogates; not actual Ring audio',
      reference: 'original incoming Opus packets decoded explicitly with libopus', delivered: 'negotiated AAC-LC 48 kHz mono 96 kbps',
      ...result, clippedSamples, stats: branch.stats(), filters: channels === 2 ? ['equal-weight stereo to mono'] : [],
      limitation: 'Cannot establish Ring capture processing, actual environmental fidelity, or Apple playback.'}, null, 2) + '\n');
  } finally { await media.close(); await producer?.close(); await rm(dir, {recursive: true, force: true}); }
});

import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SourceProbe } from '../src/source-probe.ts';
function packet(sequence: number) { const p = Buffer.alloc(16); p[0] = 128; p[1] = 224; p.writeUInt16BE(sequence, 2); p.writeUInt32BE(sequence * 3000, 4); return p; }
test('source probe observes gaps and late packets without inventing frame loss or storing media by default', () => {
  let now = 0; const probe = new SourceProbe({ clock: () => now });
  for (const seq of [1, 3, 2, 4]) { now += 20; probe.push('video', packet(seq)); }
  const r = probe.report(); assert.equal(r.video.forwardSequenceGaps, 1); assert.equal(r.video.lateOrRepeatedPackets, 1);
  assert.equal(r.video.markedFrames, 4); assert.equal(r.diagnostic, 'disabled'); assert.equal(r.originalPacketBytes, 0);
});
test('explicit diagnostic preserves exact original RTP and stops after eight seconds', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-raw-rtp-')); let now = 0;
  try {
    const probe = new SourceProbe({ directory, clock: () => now, diagnostic: { runId: 'fixture_123', ticketId: 1 } });
    const original = packet(1); probe.push('audio', original); now = 8001; probe.push('audio', packet(2)); await probe.close();
    const data = await readFile(join(directory, 'fixture_123-1.rtp'));
    assert.equal(data.subarray(0, 8).toString(), 'HALORTP1'); assert.equal(data[8], 2);
    assert.equal(data.readUInt32BE(17), original.length); assert.deepEqual(data.subarray(21), original);
    assert.equal(probe.report().diagnostic, 'bounded-capture-complete');
  } finally { await rm(directory, { recursive: true, force: true }); }
});
test('clock diagnostics preserve source NTP/RTP mappings without capture or fabricated sync claims', () => {
  let now=5; const probe=new SourceProbe({clock:()=>now});
  const sr=Buffer.alloc(28);sr[0]=128;sr[1]=200;sr.writeUInt16BE(6,2);
  sr.writeUInt32BE(99,4);sr.writeUInt32BE(4000000000,8);sr.writeUInt32BE(0x80000000,12);sr.writeUInt32BE(0xfffffff0,16);
  probe.observeClock('video',sr);now=25;sr.writeUInt32BE(2000,16);probe.observeClock('video',sr);
  const result=probe.report();assert.equal(result.senderClocks.video?.reports,2);
  assert.deepEqual(result.senderClocks.video?.first,{atMs:5,ssrc:99,ntpSeconds:4000000000,ntpFraction:0x80000000,rtpTimestamp:0xfffffff0});
  assert.equal(result.senderClocks.video?.latest.rtpTimestamp,2000);assert.equal(result.senderClocks.video?.latest.atMs,25);
  result.senderClocks.video!.first.ntpSeconds=0;assert.equal(probe.report().senderClocks.video?.first.ntpSeconds,4000000000);
  const malformed=Buffer.concat([sr,Buffer.from([128,200,0,6])]);probe.observeClock('video',malformed);
  assert.equal(probe.report().senderClocks.video?.reports,2);assert.equal(probe.report().invalidClockReports,1);
  assert.equal(probe.report().senderClocks.audio,undefined);assert.equal(probe.report().originalPacketBytes,0);
});

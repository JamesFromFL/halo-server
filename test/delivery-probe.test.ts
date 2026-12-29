import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp, readFile, rm, stat, readdir, mkdir, chmod, symlink, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {setTimeout as delay} from 'node:timers/promises';
import {DeliveryProbe, RecordingDeliveryProbe} from '../src/delivery-probe.ts';
import {SourceProbe} from '../src/source-probe.ts';
import {FragmentedMp4Parser} from '../src/media/fmp4.ts';
import type {ParsedMp4} from '../src/media/fmp4.ts';
import type {RecordingChunk} from '../src/homekit.ts';

const grant = {runId: 'delivery_fixture', ticketId: 1};
function rtp(sequence = 1) { const packet = Buffer.alloc(16); packet[0] = 128; packet[1] = 224; packet.writeUInt16BE(sequence, 2); return packet; }
async function fixture(audio = false): Promise<ParsedMp4[]> {
  const parser = new FragmentedMp4Parser({audioActive: audio});
  const result = parser.feed(await readFile(new URL(`../fixtures/media/fragmented${audio ? '' : '-video-only'}.mp4`, import.meta.url)));
  parser.end(); return result;
}
const chunk = (packet: ParsedMp4, isLast = false): RecordingChunk => ({kind: packet.kind, data: packet.data, isLast});

test('no diagnostic grant creates files or changes media buffers', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-delivery-disabled-'));
  try {
    const probe = new DeliveryProbe({directory}), packet = rtp(), original = Buffer.from(packet);
    probe.pushRtp('video', packet); probe.observeClock('video', Buffer.alloc(28));
    probe.recording.push(chunk((await fixture())[0]), false); await probe.close();
    assert.deepEqual(packet, original); assert.deepEqual(await readdir(directory), []);
    assert.equal(probe.report().live.diagnostic, 'disabled'); assert.equal(probe.report().recording.diagnostic, 'disabled');
  } finally {await rm(directory, {recursive: true, force: true});}
});

test('authorized recording tap is lazy, private, byte-identical and independently decodable', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-delivered-fmp4-'));
  try {
    const probe = new RecordingDeliveryProbe({directory: join(directory, 'recording'), diagnostic: grant});
    assert.equal(probe.report().diagnostic, 'not-requested'); assert.deepEqual(await readdir(directory), []);
    const packets = await fixture(true);
    for (let index = 0; index < packets.length; index++) {
      probe.push(chunk(packets[index], index === packets.length - 1), true);
      await delay(10); // Let the optional writer flush; the production tap never waits.
      if (probe.report().diagnostic !== 'recording-delivered-fmp4') break;
    }
    await probe.close(); const report = probe.report();
    assert.ok(report.fragments >= 1); assert.equal(report.flushed, true);
    const path = join(directory, 'recording', `${grant.runId}-1.mp4`), data = await readFile(path);
    assert.equal(data.length, report.bytes);
    assert.deepEqual(data, Buffer.concat(packets.slice(0, report.fragments + 1).map(packet => packet.data)));
    assert.equal((await stat(path)).mode & 0o777, 0o600); assert.equal((await stat(join(directory, 'recording'))).mode & 0o777, 0o700);
    const parser = new FragmentedMp4Parser({audioActive: true}); const parsed = parser.feed(data); parser.end();
    assert.equal(parsed.length, report.fragments + 1);
    await promisify(execFile)('/usr/bin/ffmpeg', ['-v', 'error', '-xerror', '-threads', '1', '-i', path, '-f', 'null', '-'], {timeout: 5000});
    // A later recording cannot append a new init or overwrite the first sample.
    probe.push(chunk(packets[0]), true); await probe.close(); assert.deepEqual(await readFile(path), data);
  } finally {await rm(directory, {recursive: true, force: true});}
});

test('recording diagnostics reject partial boundaries and enforce the exact eight-second arrival deadline', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-delivered-deadline-'));
  try {
    const packets = await fixture(), init = packets[0], fragment = packets.find(packet => packet.kind === 'fragment')!;
    let now = 0; const probe = new RecordingDeliveryProbe({directory, diagnostic: grant, clock: () => now});
    probe.push(chunk(init), false); now = 8000; probe.push(chunk(fragment), false); await probe.close();
    assert.equal(probe.report().diagnostic, 'bounded-capture-complete'); assert.equal(probe.report().fragments, 0);
    assert.deepEqual(await readFile(join(directory, `${grant.runId}-1.mp4`)), init.data);
    const partial = new RecordingDeliveryProbe({directory, diagnostic: {...grant, ticketId: 2}});
    partial.push({kind: 'fragment', data: fragment.data, isLast: false}, false); await partial.close();
    assert.equal(partial.report().diagnostic, 'invalid-or-unavailable-delivery');
    const malformed = new RecordingDeliveryProbe({directory, diagnostic: {...grant, ticketId: 3}});
    malformed.push({kind: 'init', data: init.data.subarray(0, init.data.length - 1), isLast: false}, false); await malformed.close();
    assert.equal(malformed.report().diagnostic, 'invalid-or-unavailable-delivery');
    assert.deepEqual((await readdir(directory)).sort(), [`${grant.runId}-1.mp4`]);
  } finally {await rm(directory, {recursive: true, force: true});}
});

test('recording diagnostics bound actual media duration and total bytes before accepting another fragment', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-delivered-bounds-'));
  try {
    const packets = await fixture(), initial = packets[0], first = packets.find(packet => packet.kind === 'fragment')!;
    assert.equal(first.kind, 'fragment'); if (first.kind !== 'fragment') throw new Error('fixture');
    const probe = new RecordingDeliveryProbe({directory, diagnostic: grant, clock: () => 0});
    probe.push(chunk(initial), false);
    let accepted = 0;
    for (let sequence = 1; sequence < 20; sequence++) {
      const data = Buffer.from(first.data);
      const mfhd = data.indexOf(Buffer.from('mfhd')); assert.ok(mfhd > 0); data.writeUInt32BE(sequence, mfhd + 8);
      const tfdt = data.indexOf(Buffer.from('tfdt')); assert.ok(tfdt > 0);
      const time = first.tracks[0].decodeTime + first.tracks[0].duration * (sequence - 1);
      if (data[tfdt + 4] === 1) data.writeBigUInt64BE(BigInt(time), tfdt + 8); else data.writeUInt32BE(time, tfdt + 8);
      probe.push({kind: 'fragment', data, isLast: false}, false); await delay(10);
      if (probe.report().diagnostic !== 'recording-delivered-fmp4') break;
      accepted++;
    }
    await probe.close();
    assert.equal(probe.report().diagnostic, 'bounded-capture-complete'); assert.equal(probe.report().fragments, accepted);
    assert.ok(probe.report().mediaDurationMs <= 8000.001); assert.ok(accepted >= 2);
    const oversized = new RecordingDeliveryProbe({directory, diagnostic: {...grant, ticketId: 2}});
    oversized.push({kind: 'init', data: Buffer.alloc(16 * 1024 * 1024 + 1), isLast: false}, false); await oversized.close();
    assert.equal(oversized.report().bytes, 0); assert.equal(oversized.report().diagnostic, 'bounded-capture-complete');
    assert.deepEqual((await readdir(directory)).sort(), [`${grant.runId}-1.mp4`]);
  } finally {await rm(directory, {recursive: true, force: true});}
});

test('delivery diagnostics refuse public/symlink directories and never overwrite an existing sample', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-delivered-private-'));
  try {
    const init = (await fixture())[0], shared = join(directory, 'shared'); await mkdir(shared); await chmod(shared, 0o755);
    const publicProbe = new RecordingDeliveryProbe({directory: shared, diagnostic: grant}); publicProbe.push(chunk(init), false); await publicProbe.close();
    assert.equal(publicProbe.report().diagnostic, 'invalid-or-unavailable-delivery'); assert.deepEqual(await readdir(shared), []);
    const link = join(directory, 'link'); await symlink(shared, link);
    const linked = new RecordingDeliveryProbe({directory: link, diagnostic: grant}); linked.push(chunk(init), false); await linked.close();
    assert.equal(linked.report().diagnostic, 'invalid-or-unavailable-delivery');
    const linkedParent = join(link, 'must-not-create', 'recording');
    const ancestor = new RecordingDeliveryProbe({directory: linkedParent, diagnostic: grant}); ancestor.push(chunk(init), false); await ancestor.close();
    assert.equal(ancestor.report().diagnostic, 'invalid-or-unavailable-delivery'); assert.deepEqual(await readdir(shared), []);
    assert.throws(() => new SourceProbe({directory: linkedParent, diagnostic: grant}), /private-diagnostic-directory-required/);
    assert.throws(() => new SourceProbe({directory: link, diagnostic: grant}), /private-diagnostic-directory-required/);
    assert.deepEqual(await readdir(shared), []);
    const saved = join(directory, `${grant.runId}-1.mp4`); await writeFile(saved, 'existing private sample', {mode: 0o600});
    const duplicate = new RecordingDeliveryProbe({directory, diagnostic: grant}); duplicate.push(chunk(init), false); await duplicate.close();
    assert.equal(duplicate.report().diagnostic, 'write-failed'); assert.equal(duplicate.report().flushed, false);
    assert.equal((await readFile(saved)).toString(), 'existing private sample');
  } finally {await rm(directory, {recursive: true, force: true});}
});

test('RTP diagnostic exact deadline and header-inclusive byte count remain bounded', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'halo-delivered-rtp-bounds-'));
  try {
    let now = 0; const probe = new SourceProbe({directory, clock: () => now, diagnostic: grant});
    probe.push('video', rtp()); now = 8000; probe.push('audio', rtp(2)); await probe.close();
    const data = await readFile(join(directory, `${grant.runId}-1.rtp`));
    assert.equal(data.length, 8 + 13 + 16); assert.equal(probe.report().originalPacketBytes, data.length);
    assert.equal(probe.report().diagnostic, 'bounded-capture-complete');
    const capped = new SourceProbe({directory, clock: () => 0, diagnostic: {...grant, ticketId: 2}});
    const large = Buffer.alloc(65507); large[0] = 128; large[1] = 96;
    for (let index = 0; index < 400; index++) { large.writeUInt16BE(index, 2); capped.push('video', large); await delay(1); }
    await capped.close(); const full = await readFile(join(directory, `${grant.runId}-2.rtp`));
    assert.ok(full.length <= 16 * 1024 * 1024); assert.equal(capped.report().originalPacketBytes, full.length);
    assert.equal(capped.report().diagnostic, 'bounded-capture-complete');
    assert.equal(capped.report().video.packets, 400, 'observation continues without retaining more payloads');
  } finally {await rm(directory, {recursive: true, force: true});}
});

import test from 'node:test';
import assert from 'node:assert/strict';
import {LiveSourceClock} from '../src/media/live-source-clock.ts';
const scale=1n<<32n, base=4000000000n*scale;
function sr(ssrc:number,timestamp:number,ntp:bigint):Buffer {const b=Buffer.alloc(28);b[0]=128;b[1]=200;b.writeUInt16BE(6,2);b.writeUInt32BE(ssrc,4);b.writeBigUInt64BE(ntp,8);b.writeUInt32BE(timestamp>>>0,16);return b;}
function fixture(audioTimestamp=1000,videoTimestamp=2000) {
 const initial={audio:sr(1,audioTimestamp,base),video:sr(2,videoTimestamp,base),epochUs:'1791011200000000'};
 return {initial,clock:new LiveSourceClock(initial,48000)};
}
function later(kind:'audio'|'video',seconds:number,residualMs:number,audioTimestamp=1000,videoTimestamp=2000) {
 const rate=kind==='audio'?48000:90000;
 return sr(kind==='audio'?1:2,(kind==='audio'?audioTimestamp:videoTimestamp)+Math.round((seconds+residualMs/1000)*rate),base+BigInt(Math.round(seconds*1e9))*scale/1000000000n);
}
test('live clock adapter preserves initial genuine signed A/V anchor and caller-owned raw reports',()=>{
 const {initial,clock}=fixture();const original=clock.snapshot();
 const raw=later('audio',1,7),saved=Buffer.from(raw);clock.observe('audio',raw);const decoder=clock.decoderReport('audio',raw);
 assert.deepEqual(raw,saved);assert.equal(decoder.readUInt32BE(16),49000);assert.equal(raw.readUInt32BE(16),49336);
 assert.deepEqual(clock.snapshot(),original);original.audio!.fill(0);assert.deepEqual(clock.snapshot(),initial);
 assert.equal(clock.stats().audio.latestResidualMs,7);
});
test('live clock preserves compound RTCP metadata and advances across RTP timestamp rollover',()=>{
 const {clock}=fixture(0xfffffff0,0xfffffff0);const raw=later('audio',0.02,8,0xfffffff0,0xfffffff0);const rr=Buffer.from([128,201,0,1,0,0,0,1]);
 const compound=Buffer.concat([raw,rr]);clock.observe('audio',compound);const decoder=clock.decoderReport('audio',compound);
 assert.equal(decoder.readUInt32BE(16),(0xfffffff0+960)>>>0);assert.deepEqual(decoder.subarray(28),rr);assert.deepEqual(compound.subarray(0,28),raw);
});
test('an isolated field-sized source SR outlier is observed with bounded metadata rather than moving decoder media time',()=>{
 const {clock}=fixture();for(const [i,ms] of [0,-13.59,-0.62,-11.87,-119.247,-3.23,-3.20,1,0,0].entries())clock.observe('video',later('video',i+1,ms));
 assert.equal(clock.stats().video.reports,10);assert.equal(clock.stats().video.retainedReports,5);assert.ok(clock.stats().video.maximumAbsoluteResidualMs>119);
 assert.ok(Math.abs(clock.stats().video.medianResidualMs!)<4);
});
test('large raw SR map residual is diagnostic while source identity mismatch still fails',()=>{
 const a=fixture().clock;assert.doesNotThrow(()=>a.observe('audio',later('audio',1,251)));assert.equal(a.stats().audio.largeResidualWarnings,1);
 const b=fixture().clock;const raw=later('audio',1,0);raw.writeUInt32BE(99,4);assert.throws(()=>b.observe('audio',raw),/live-source-clock-identity-changed/);
});
test('a sustained raw SR map offset is warned without claiming decoded-content drift',()=>{
 const {clock}=fixture();for(let i=0;i<4;i++)clock.observe('audio',later('audio',i+1,50));
 assert.doesNotThrow(()=>clock.observe('audio',later('audio',5,50)));assert.equal(clock.stats().audio.retainedReports,5);assert.equal(clock.stats().audio.medianResidualWarnings,1);
});
test('opposite signed raw SR offsets flag uncertainty rather than inventing 60 ms content drift',()=>{
 const {clock}=fixture();for(let i=0;i<5;i++)clock.observe('audio',later('audio',i+1,30));
 for(let i=0;i<4;i++)clock.observe('video',later('video',i+1,-30));
 assert.doesNotThrow(()=>clock.observe('video',later('video',5,-30)));assert.equal(clock.stats().relativeMedianWarnings,1);
});
test('malformed RTCP is rejected without growing retained metadata',()=>{
 const {clock}=fixture();assert.throws(()=>clock.observe('audio',Buffer.from([128,200,0,6])),/live-source-clock-invalid/);
 assert.equal(clock.stats().audio.retainedReports,0);
});

test('raw source-report forwarding remains byte-identical alongside the live-only clock observer',async()=>{
 const {ReceivedMedia}=await import('../src/media/received-media.ts');const {clock}=fixture();
 const media=new ReceivedMedia({video:{payloadType:96},audio:{codec:'opus',payloadType:111,channels:2},requestKeyFrame(){}});
 const internal=media as unknown as {liveClock:LiveSourceClock;branches:Set<unknown>};internal.liveClock=clock;
 const seen:Buffer[]=[];const observer={send(kind:string,bytes:Buffer,rtcp:boolean){assert.equal(kind,'audio');assert.equal(rtcp,true);seen.push(Buffer.from(bytes));},liveClockFailed(){assert.fail('coherent source report must not fail');},async close(){internal.branches.delete(observer);}};
 internal.branches.add(observer);const raw=later('audio',1,7),saved=Buffer.from(raw);media.pushAudioRtcp(raw);
 assert.deepEqual(raw,saved);assert.deepEqual(seen,[saved]);assert.equal(clock.stats().audio.reports,1);
 await media.close();assert.equal(media.proveClosed(),true);
});

test('RTP modulo arithmetic cannot admit an unrelated NTP era',()=>{
 const {clock}=fixture();const raw=later('audio',1,0);raw.writeBigUInt64BE(base+1000000n*scale,8);assert.throws(()=>clock.observe('audio',raw),/live-source-clock-discontinuity/);
});

test('PCMU 8 kHz projection preserves wrap and negative-time rounding without changing raw clock observations',()=>{
 const initial={audio:sr(1,0xfffffff0,base),video:sr(2,2000,base),epochUs:'1791011200000000'};const clock=new LiveSourceClock(initial,8000);
 const raw=sr(1,(0xfffffff0+8000+56)>>>0,base+scale),saved=Buffer.from(raw);clock.observe('audio',raw);
 assert.equal(clock.decoderReport('audio',raw).readUInt32BE(16),(0xfffffff0+8000)>>>0);assert.deepEqual(raw,saved);assert.equal(clock.stats().audio.latestResidualMs,7);
 const earlier=sr(1,(0xfffffff0-400+8)>>>0,base-scale/20n);clock.observe('audio',earlier);
 assert.equal(clock.decoderReport('audio',earlier).readUInt32BE(16),(0xfffffff0-400)>>>0);
});

// These report residuals are content-free observations from the failed 2026-11-19
// batch. They describe sender clock metadata, not picture/sound marker alignment.
// The terminal repeat extends the surviving prefix to reproduce the median gate;
// the exact final hardware report was not sampled and is not fabricated here.
test('the observed jittery sender-map prefix plus a continuing offset cannot abort continuous Live View',()=>{
 const {clock}=fixture();const video=[-18.088889,-13.988889,2.366667,-139.722222,-8.711111,-11.977778,-2.277778,-22.466667,-19.222222,-61.5,-230.555556,-61.5];
 for(const [i,residual] of video.entries())assert.doesNotThrow(()=>clock.observe('video',later('video',i+1,residual)));
 assert.equal(clock.stats().video.retainedReports,5);assert.ok(clock.stats().video.medianResidualWarnings>0);
 assert.equal(clock.stats().residualPolicy,'diagnostic-only');
 // The decoder still uses exactly the first admitted map. Raw map anomalies do
 // not change actual RTP timestamps, packet durations or the signed A/V anchor.
 const raw=later('video',12,-61.5);const decoder=clock.decoderReport('video',raw);assert.equal(decoder.readUInt32BE(16),2000+12*90000);
});

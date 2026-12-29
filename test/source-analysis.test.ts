import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { mkdtemp, writeFile, readFile, rm, chmod, stat, symlink, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseRtp, parseDump, opusSamples, opusOgg, reconstructAudio, reconstructVideo,
  pcmStatistics, comparePcm, analyzeSource } from '../scripts/analyze-source.ts';
import type { Packet } from '../scripts/analyze-source.ts';

const exec = promisify(execFile);
function rtp(payload:Buffer,sequence=0,timestamp=0,marker=true,kind:'audio'|'video'='audio') {
  const header=Buffer.alloc(12);header[0]=0x80;header[1]=(marker?128:0)|(kind==='audio'?111:96);
  header.writeUInt16BE(sequence,2);header.writeUInt32BE(timestamp,4);header.writeUInt32BE(7,8);
  return Buffer.concat([header,payload]);
}
function packet(payload:Buffer,sequence=0,timestamp=0,marker=true,kind:'audio'|'video'='audio',atMs=0):Packet {
  return {kind,atMs,...parseRtp(rtp(payload,sequence,timestamp,marker,kind))};
}
function dump(rows:Array<{kind:'audio'|'video';atMs:number;data:Buffer}>) {
  return Buffer.concat([Buffer.from('HALORTP1'),...rows.flatMap(row=>{
    const header=Buffer.alloc(13);header[0]=row.kind==='video'?1:2;header.writeDoubleBE(row.atMs,1);header.writeUInt32BE(row.data.length,9);
    return [header,row.data];
  })]);
}
function crc32(data:Buffer) {
  let value=0;for(const byte of data){value^=byte<<24;for(let bit=0;bit<8;bit++)value=value&0x80000000?(value<<1)^0x04c11db7:value<<1;}return value>>>0;
}
/** Independent Ogg reader verifies framing, CRC, sequence, packet payloads, and granules. */
function ogg(data:Buffer) {
  const packets:Buffer[]=[],granules:bigint[]=[];let offset=0,parts:Buffer[]=[],sequence=0;
  while(offset<data.length){assert.equal(data.subarray(offset,offset+4).toString(),'OggS');const count=data[offset+26],headerEnd=offset+27+count;
    assert.ok(headerEnd<=data.length);const laces=data.subarray(offset+27,headerEnd),size=[...laces].reduce((n,v)=>n+v,0),end=headerEnd+size;
    assert.ok(end<=data.length);const page=Buffer.from(data.subarray(offset,end)),checksum=page.readUInt32LE(22);page.writeUInt32LE(0,22);assert.equal(crc32(page),checksum);
    assert.equal(page.readUInt32LE(18),sequence++);granules.push(page.readBigInt64LE(6));let at=headerEnd;
    for(const lace of laces){parts.push(data.subarray(at,at+lace));at+=lace;if(lace<255){packets.push(Buffer.concat(parts));parts=[];}}
    offset=end;
  }
  assert.equal(parts.length,0);return{packets,granules};
}
async function generatedOpus(duration:string,rate='24000',frame='40') {
  const {stdout}=await exec('/usr/bin/ffmpeg',['-hide_banner','-v','error','-nostdin','-f','lavfi','-i',`sine=frequency=523:sample_rate=${rate}`,
    '-t',duration,'-ac','1','-c:a','libopus','-b:a','24k','-application','audio','-frame_duration',frame,'-f','opus','pipe:1'],
  {encoding:'buffer',timeout:10000,maxBuffer:1024*1024});
  return ogg(stdout as Buffer).packets.slice(2);
}
const sps=Buffer.from([0x67,0x42,0x00,0x1e,0x80]),pps=Buffer.from([0x68,0xc0]),idr=Buffer.from([0x65,0xb8,0x12,0x34]),pSlice=Buffer.from([0x41,0xe0,0x56]);
function stap(nals:Buffer[]) {return Buffer.concat([Buffer.from([0x78]),...nals.flatMap(nal=>{const size=Buffer.alloc(2);size.writeUInt16BE(nal.length);return[size,nal];})]);}
const prefix=Buffer.from([0,0,0,1]);
function h264Packets(data:Buffer) {
  const starts:Array<{at:number;payload:number}>=[];
  for(let i=0;i+3<data.length;i++)if(data[i]===0&&data[i+1]===0){const size=data[i+2]===1?3:data[i+2]===0&&data[i+3]===1?4:0;if(size){starts.push({at:i,payload:i+size});i+=size-1;}}
  const frames:Buffer[][]=[];
  for(let i=0;i<starts.length;i++){const nal=data.subarray(starts[i].payload,starts[i+1]?.at??data.length);
    if((nal[0]&31)===9)frames.push([]);else {assert.ok(frames.length);frames.at(-1)!.push(nal);}}
  let sequence=0;
  return frames.flatMap((nals,index)=>{
    const payloads:Buffer[]=[],parameters=nals.filter(n=>[7,8].includes(n[0]&31));if(parameters.length)payloads.push(stap(parameters));
    for(const nal of nals.filter(n=>![7,8].includes(n[0]&31))){
      if(nal.length<=800)payloads.push(nal);
      else for(let offset=1;offset<nal.length;offset+=700){const end=Math.min(offset+700,nal.length),header=(nal[0]&31)|(offset===1?128:0)|(end===nal.length?64:0);
        payloads.push(Buffer.concat([Buffer.from([(nal[0]&224)|28,header]),nal.subarray(offset,end)]));}}
    return payloads.map((payload,at)=>({kind:'video' as const,atMs:index*1000/15+at*.001,data:rtp(payload,sequence++,index*6000,at===payloads.length-1,'video')}));
  });
}

test('source dump parser validates bounded framing and complete RTP extensions and padding',()=>{
  const extension=Buffer.from([0x90,0xef,0,7,0,0,0,9,0,0,0,7,0xbe,0xde,0,1,0x10,0x44,0,0,0x98,0]);
  const result=parseRtp(extension);assert.equal(result.sequence,7);assert.deepEqual(result.payload,Buffer.from([0x98,0]));
  const padded=rtp(Buffer.from([0x98,0,0,2]));padded[0]|=32;assert.deepEqual(parseRtp(padded).payload,Buffer.from([0x98,0]));
  const data=dump([{kind:'audio',atMs:5,data:extension}]);assert.equal(parseDump(data)[0].atMs,5);assert.equal(parseDump(data)[0].kind,'audio');
  for(const bad of [Buffer.alloc(0),Buffer.from('HALORTP2'),data.subarray(0,data.length-1),Buffer.concat([data,Buffer.from([1])])])assert.throws(()=>parseDump(bad));
  const excessive=Buffer.from(data);excessive.writeDoubleBE(8000.001,9);assert.throws(()=>parseDump(excessive),/invalid-source-record/);
  const backwards=dump([{kind:'audio',atMs:2,data:rtp(Buffer.from([0x98]))},{kind:'audio',atMs:1,data:rtp(Buffer.from([0x98]))}]);assert.throws(()=>parseDump(backwards));
  const truncated=Buffer.from(extension);truncated.writeUInt16BE(2,14);assert.throws(()=>parseRtp(truncated),/invalid-rtp-payload/);
  padded[padded.length-1]=0;assert.throws(()=>parseRtp(padded),/invalid-rtp-payload/);
});

test('Opus TOC duration supports SILK, hybrid, CELT and variable VBR/CBR frame counts',()=>{
  for(const [payload,samples] of [[Buffer.from([0x00,1]),480],[Buffer.from([0x08,1]),960],[Buffer.from([0x18,1]),2880],
    [Buffer.from([0x60,1]),480],[Buffer.from([0x68,1]),960],[Buffer.from([0x80,1]),120],[Buffer.from([0x98,1]),960],
    [Buffer.from([0x99,1,2]),1920],[Buffer.from([0x9a,1,1,2]),1920],[Buffer.from([0x9b,0x82,1,1,2]),1920],
    [Buffer.from([0x9b,0x42,1,1,2,0]),1920]] as const)assert.equal(opusSamples(payload),samples);
  for(const payload of [Buffer.alloc(0),Buffer.from([0x99,1]),Buffer.from([0x9a]),Buffer.from([0x9b,0]),Buffer.from([0x9b,7]),
    Buffer.from([0x9b,0x82,5,1]),Buffer.from([0x9b,0x41,10,1])])assert.throws(()=>opusSamples(payload));
});

test('Ogg reconstruction preserves every original Opus payload and variable granule duration',()=>{
  const payloads=[Buffer.from([0x80,1]),Buffer.from([0x08,2]),Buffer.from([0x99,3,4])];
  const result=ogg(opusOgg(payloads,2));assert.equal(result.packets[0].toString('ascii',0,8),'OpusHead');assert.equal(result.packets[0][9],2);
  assert.deepEqual(result.packets.slice(2),payloads);assert.deepEqual(result.granules,[0n,0n,120n,1080n,3000n]);
  // A large legal multi-frame packet needs many lacing entries; no payload can disappear.
  const large=Buffer.concat([Buffer.from([0x83,48]),Buffer.alloc(48*1275,7)]);
  assert.equal(opusSamples(large),5760);const long=ogg(opusOgg([large],1));assert.deepEqual(long.packets[2],large);assert.equal(long.granules.at(-1),5760n);
});

test('explicit classic HomeKit Opus clocks preserve payload samples, rollover and real gaps',()=>{
  const payload=Buffer.from([0x98,0]);assert.equal(opusSamples(payload),960);
  for(const clock of [16000,24000]){
    const step=clock/50,origin=0xfffffff0;
    const packets=[packet(payload,65535,origin),packet(payload,0,(origin+step)>>>0,true,'audio',20)];
    const result=reconstructAudio(packets,'opus',1,clock);
    assert.equal(result.statistics.rate,48000);assert.equal(result.statistics.rtpClockRate,clock);
    assert.equal(result.statistics.missingSamples,0);assert.equal(result.statistics.overlapSamples,0);
    assert.equal(result.statistics.decodedPayloadSamples,1920);assert.equal(result.segments.length,1);
    assert.deepEqual(ogg(result.segments[0].data).packets.slice(2),[payload,payload]);
    const gap=reconstructAudio([packets[0],packet(payload,0,(origin+step*2)>>>0,true,'audio',40)],'opus',1,clock);
    assert.equal(gap.statistics.missingSamples,960);assert.equal(gap.statistics.decodedPayloadSamples,1920);
    assert.equal(gap.segments.length,2,'genuine missing intervals are not filled');
    const defaultRfc=reconstructAudio(packets,'opus',1);
    assert.equal(defaultRfc.statistics.rtpClockRate,48000);
    assert.equal(defaultRfc.statistics.overlapSamples,960-step,'the source default never guesses a legacy clock');
  }
  for(const clock of [0,-1,8000,44100,NaN,Infinity])assert.throws(()=>reconstructAudio([],'opus',1,clock),/explicit-audio-rtp-clock/);
  assert.throws(()=>reconstructAudio([],'pcmu',1,24000),/explicit-audio-rtp-clock/);
});

test('audio reconstruction reorders, deduplicates, wraps clocks, and splits missing spans without padding',()=>{
  const payload=Buffer.from([0x00,1]);const packets=[packet(payload,65535,0xfffffff0),packet(payload,1,944,true,'audio',20),packet(payload,0,464,true,'audio',30),
    packet(payload,1,944,true,'audio',31),packet(payload,3,1904,true,'audio',50)];
  const result=reconstructAudio(packets,'opus',1);assert.equal(result.statistics.duplicates,1);assert.equal(result.statistics.reordered,1);
  assert.equal(result.statistics.sequenceMissing,1);assert.equal(result.statistics.missingSamples,480);assert.equal(result.segments.length,2);
  assert.deepEqual(result.segments.map(s=>s.samples),[1440,480]);assert.deepEqual(ogg(result.segments[0].data).packets.slice(2),[payload,payload,payload]);
  assert.equal(result.statistics.decodedPayloadSamples,1920);
  const overlap=reconstructAudio([packet(payload,0,0),packet(payload,1,240)],'opus',1);assert.equal(overlap.statistics.overlapSamples,240);assert.equal(overlap.segments.length,2);
  assert.throws(()=>reconstructAudio([packet(payload,0,0),packet(Buffer.from([0x00,2]),0,0)],'opus',1),/conflicting-duplicate/);
  assert.throws(()=>reconstructAudio([packet(payload,0,1000),packet(payload,1,999)],'opus',1),/backwards-audio/);
  assert.throws(()=>reconstructAudio([packet(payload),{...packet(payload,1,480),ssrc:9}],'opus',1),/multiple-rtp-sources/);
});

test('PCMU output is byte-identical, uses the 8 kHz clock, and cannot imply stereo',()=>{
  const a=Buffer.from([0x00,0x7f,0x80,0xff]),b=Buffer.from([0x11,0x22]);const result=reconstructAudio([packet(a,1,0),packet(b,2,4)],'pcmu',1);
  assert.deepEqual(result.segments[0].data,Buffer.concat([a,b]));assert.equal(result.statistics.rate,8000);assert.equal(result.statistics.decodedPayloadSamples,6);
  assert.throws(()=>reconstructAudio([],'pcmu',2),/explicit-audio-contract/);
});

test('H264 reconstruction handles STAP-A, single NAL, FU-A and known IDR recovery',()=>{
  const rows=[packet(stap([sps,pps]),100,0,false,'video'),packet(Buffer.from([0x7c,0x85,0xb8]),101,0,false,'video'),
    packet(Buffer.from([0x7c,0x45,0x12,0x34]),102,0,true,'video'),packet(pSlice,103,3000,true,'video')];
  const video=reconstructVideo(rows);assert.equal(video.statistics.frames,2);assert.equal(video.statistics.idrs,1);assert.equal(video.statistics.rtpMeanFps,30);
  assert.equal(video.statistics.requiresNextIdr,false);assert.deepEqual(video.data,Buffer.concat([prefix,sps,prefix,pps,prefix,idr,prefix,pSlice]));
  const gap=reconstructVideo([...rows,packet(pSlice,105,6000,true,'video'),packet(pSlice,106,9000,true,'video'),packet(idr,107,12000,true,'video')]);
  assert.equal(gap.statistics.sequenceMissing,1);assert.equal(gap.statistics.frames,3);assert.equal(gap.statistics.idrs,2);assert.equal(gap.statistics.discardedAccessUnits,2);
  const unconfigured=reconstructVideo([packet(idr,0,0,true,'video')]);assert.equal(unconfigured.data.length,0);assert.equal(unconfigured.statistics.discardedAccessUnits,1);
  assert.throws(()=>reconstructVideo([packet(stap([sps,pps,idr,pSlice]),0,0,true,'video')]),/mixed-h264-idr/);
});

test('H264 malformed packetization never emits incomplete fragment or unconfirmed recovery',()=>{
  for(const payload of [Buffer.from([0x78,0,5,1]),Buffer.from([0x7c,0xc5,0]),Buffer.from([0x7c,0xa5,0]),Buffer.from([0x79,1]),Buffer.from([0xe5,1])]){
    assert.throws(()=>reconstructVideo([packet(payload,0,0,true,'video')]));
  }
  const result=reconstructVideo([packet(stap([sps,pps]),0,0,false,'video'),packet(Buffer.from([0x7c,0x85,0xb8]),1,0,false,'video')]);
  assert.equal(result.data.length,0);assert.equal(result.statistics.requiresNextIdr,true);assert.equal(result.statistics.discardedAccessUnits,1);
});

test('PCM measurements identify clipping, preserve channel counts and report content delay separately',()=>{
  const raw=Buffer.alloc(4*4);[0,.5,-1,1.2].forEach((v,i)=>raw.writeFloatLE(v,i*4));const stats=pcmStatistics(raw,2);
  assert.equal(stats.samples,4);assert.equal(stats.frames,2);assert.equal(stats.nearFullScaleSamples,2);assert.ok(stats.peak>1.19);
  assert.throws(()=>pcmStatistics(raw,0));assert.throws(()=>pcmStatistics(raw,1,0));
  const bad=Buffer.from(raw);bad.writeFloatLE(NaN,0);assert.throws(()=>pcmStatistics(bad,1));
  const reference=Buffer.alloc(4*9600);let seed=19;for(let i=0;i<9600;i++){seed=(Math.imul(seed,1664525)+1013904223)>>>0;reference.writeFloatLE((seed/0xffffffff-.5)*.2,i*4);}
  const candidate=Buffer.concat([Buffer.alloc(4*241),reference]);const comparison=comparePcm(reference,candidate,1);
  assert.equal(comparison.available,true);if(comparison.available){assert.equal(comparison.estimatedCandidateLagSamples,241);assert.ok(comparison.normalizedCorrelation!>.999);}
  assert.equal(comparePcm(Buffer.alloc(4*9600),Buffer.alloc(4*9600),1).available,false);
  assert.throws(()=>comparePcm(Buffer.alloc(4*30*48000+4),Buffer.alloc(4*2400),1),/duration-budget/);
  assert.throws(()=>comparePcm(Buffer.alloc(7),Buffer.alloc(8),1),/invalid-comparison-pcm/);
  assert.throws(()=>comparePcm(bad,bad,1),/nonfinite-comparison-pcm/);
});

test('generated original Opus packets decode with explicit reference decoder and exact sample coverage', {timeout:20000},async()=>{
  const dir=await mkdtemp(join(tmpdir(),'halo-source-reference-'));
  try{
    const payloads=await generatedOpus('0.15');const reconstructed=reconstructAudio(payloads.map((p,i)=>packet(p,i,i*1920)),'opus',1);
    assert.equal(reconstructed.segments.length,1);const path=join(dir,'source.ogg');await writeFile(path,reconstructed.segments[0].data);
    const {stdout}=await exec('/usr/bin/ffmpeg',['-v','error','-nostdin','-c:a','libopus','-i',path,'-f','f32le','-c:a','pcm_f32le','-ar','48000','-ac','1','pipe:1'],
      {encoding:'buffer',timeout:10000,maxBuffer:1024*1024});
    assert.equal((stdout as Buffer).length/4,reconstructed.statistics.decodedPayloadSamples);assert.equal(pcmStatistics(stdout as Buffer,1).nearFullScaleSamples,0);
    assert.deepEqual(ogg(reconstructed.segments[0].data).packets.slice(2),payloads);
  }finally{await rm(dir,{recursive:true,force:true});}
});

test('actual generated H264 RTP is reconstructed, probed at its source size and decoded without errors', {timeout:20000},async()=>{
  const directory=await mkdtemp(join(tmpdir(),'halo-video-source-'));
  try{
    const {stdout}=await exec('/usr/bin/ffmpeg',['-hide_banner','-v','error','-nostdin','-f','lavfi','-i','testsrc2=size=320x180:rate=15',
      '-frames:v','5','-c:v','libx264','-threads','1','-profile:v','baseline','-level:v','3.1','-preset','ultrafast','-tune','zerolatency',
      '-g','2','-x264-params','aud=1:repeat-headers=1','-f','h264','pipe:1'],{encoding:'buffer',timeout:10000,maxBuffer:1024*1024});
    const path=join(directory,'source.rtp');await writeFile(path,dump(h264Packets(stdout as Buffer)),{mode:0o600});
    const result=await analyzeSource(path,{codec:'opus',channels:1});assert.equal(result.report.video.reconstruction.frames,5);assert.equal(result.report.video.reconstruction.idrs,3);
    const probe=result.report.video.probe as {available:boolean;streams:Array<{width:number;height:number;codec_name:string}>};
    assert.equal(probe.available,true);assert.equal(probe.streams[0].width,320);assert.equal(probe.streams[0].height,180);assert.equal(probe.streams[0].codec_name,'h264');
    const videoPath=join(result.directory,'video.h264');const decoded=await exec('/usr/bin/ffmpeg',['-v','error','-nostdin','-i',videoPath,'-f','null','-'],{timeout:10000});
    assert.equal(decoded.stderr,'');assert.equal(result.report.video.reconstruction.rtpMeanFps,15);assert.equal(result.report.audio.segments.length,0);
  }finally{await rm(directory,{recursive:true,force:true});}
});

test('private analyzer and actual CLI produce bounded artifacts without changing the source', {timeout:30000},async()=>{
  const directory=await mkdtemp(join(tmpdir(),'halo-private-source-'));
  try{
    const payloads=await generatedOpus('0.15');const rows=payloads.map((p,i)=>({kind:'audio' as const,atMs:i*40,data:rtp(p,i,i*1920)}));
    const input=dump(rows),path=join(directory,'fixture.rtp');await writeFile(path,input,{mode:0o600});
    const comparisonPath=join(directory,'original.ogg');await writeFile(comparisonPath,opusOgg(payloads,1),{mode:0o600});
    const result=await analyzeSource(path,{codec:'opus',channels:1,compare:comparisonPath});assert.deepEqual(await readFile(path),input);
    assert.equal(result.report.format,'HALORTP1');assert.equal(result.report.audio.segments.length,1);
    const segment=result.report.audio.segments[0] as {sourceSamples:number;reference:{available:boolean;statistics:{frames:number};sampleCoverage:number}};
    assert.equal(segment.reference.available,true);assert.equal(segment.reference.statistics.frames,segment.sourceSamples);
    assert.equal(segment.reference.sampleCoverage,1);
    const comparison=result.report.comparison as {alignment:{available:boolean;normalizedCorrelation:number}};assert.equal(comparison.alignment.available,true);assert.ok(comparison.alignment.normalizedCorrelation>.99);
    assert.equal((await stat(result.directory)).mode&0o777,0o700);assert.equal((await stat(join(result.directory,'report.json'))).mode&0o777,0o600);
    const script=fileURLToPath(new URL('../scripts/analyze-source.ts',import.meta.url));
    const {stdout,stderr}=await exec(process.execPath,[script,path,'--codec','opus','--channels','1'],{timeout:20000,env:{}});
    assert.match(stdout,/Offline analysis saved:/,JSON.stringify({script,execPath:process.execPath,stdout,stderr}));assert.equal(stderr,'');
    await assert.rejects(()=>exec(process.execPath,[script,path,'--codec','opus'],{timeout:10000,env:{}}));
    await chmod(path,0o644);await assert.rejects(()=>analyzeSource(path,{codec:'opus',channels:1}),/private-input-file/);await chmod(path,0o600);
    await symlink(path,join(directory,'link.rtp'));await assert.rejects(()=>analyzeSource(join(directory,'link.rtp'),{codec:'opus',channels:1}));
    const publicDirectory=join(directory,'public');await mkdir(publicDirectory,{mode:0o755});
    await chmod(publicDirectory,0o755);
    await writeFile(join(publicDirectory,'source.rtp'),input,{mode:0o600});
    await assert.rejects(()=>analyzeSource(join(publicDirectory,'source.rtp'),{codec:'opus',channels:1}),/private-input-directory/);
    const linkedDirectory=join(directory,'linked');await mkdir(linkedDirectory,{mode:0o700});await writeFile(join(linkedDirectory,'source.rtp'),input,{mode:0o600});
    await symlink(result.directory,join(linkedDirectory,'.analysis'));await assert.rejects(()=>analyzeSource(join(linkedDirectory,'source.rtp'),{codec:'opus',channels:1}),/private-analysis-directory/);
  }finally{await rm(directory,{recursive:true,force:true});}
});

test('actual private CLI decodes classic HomeKit clock units without changing Opus payload duration', {timeout:20000},async()=>{
  const directory=await mkdtemp(join(tmpdir(),'halo-legacy-audio-analysis-'));
  try{
    const payloads=await generatedOpus('0.15');
    const original=dump(payloads.map((p,i)=>({kind:'audio' as const,atMs:i*40,data:rtp(p,i,i*960)})));
    const path=join(directory,'legacy.rtp');await writeFile(path,original,{mode:0o600});
    const script=fileURLToPath(new URL('../scripts/analyze-source.ts',import.meta.url));
    const {stdout,stderr}=await exec(process.execPath,[script,path,'--codec','opus','--channels','1','--audio-rtp-clock','24000'],{timeout:15000,env:{}});
    assert.equal(stderr,'');const reportPath=stdout.trim().replace('Offline analysis saved: ','');
    const report=JSON.parse(await readFile(reportPath,'utf8'));
    assert.equal(report.audioRtpClockRate,24000);assert.equal(report.audio.reconstruction.rate,48000);
    assert.equal(report.audio.reconstruction.missingSamples,0);assert.equal(report.audio.reconstruction.overlapSamples,0);
    assert.equal(report.audio.segments.length,1);
    const segment=report.audio.segments[0];assert.equal(segment.reference.statistics.frames,payloads.reduce((n,p)=>n+opusSamples(p),0));
    assert.equal(segment.reference.sampleCoverage,1);assert.deepEqual(await readFile(path),original);
  }finally{await rm(directory,{recursive:true,force:true});}
});

test('actual private CLI finds the exact non-millisecond chirp delay using a fixed comparison window', {timeout:20000},async(t)=>{
  const directory=await mkdtemp(join(tmpdir(),'halo-chirp-alignment-'));
  try{
    // A slow chirp with quieter unrelated tones has nearby periodic maxima. A
    // one-millisecond coarse grid can select the wrong cycle before refinement.
    const generated=await exec('/usr/bin/ffmpeg',['-hide_banner','-v','error','-nostdin','-f','lavfi','-i',
      'aevalsrc=0.12*sin(2*PI*(220*t+8*t*t))+0.035*sin(2*PI*1103*t)+0.006*sin(2*PI*83*t):s=48000',
      '-t','2.5','-ac','1','-c:a','libopus','-b:a','48k','-application','audio','-frame_duration','20','-f','opus','pipe:1'],
    {encoding:'buffer',timeout:10000,maxBuffer:1024*1024});
    const payloads=ogg(generated.stdout as Buffer).packets.slice(2);let timestamp=0;
    const rows=payloads.map((value,sequence)=>{const row={kind:'audio' as const,atMs:timestamp/48,data:rtp(value,sequence,timestamp)};timestamp+=opusSamples(value);return row;});
    const input=dump(rows),sourcePath=join(directory,'source.rtp'),oggPath=join(directory,'original.ogg');
    await writeFile(sourcePath,input,{mode:0o600});await writeFile(oggPath,opusOgg(payloads,1),{mode:0o600});
    const reference=await exec('/usr/bin/ffmpeg',['-hide_banner','-v','error','-nostdin','-c:a','libopus','-i',oggPath,
      '-ac','1','-ar','48000','-f','f32le','-c:a','pcm_f32le','pipe:1'],{encoding:'buffer',timeout:10000,maxBuffer:1024*1024});
    const knownLag=-648,shiftedPath=join(directory,'shifted.f32le'),candidatePath=join(directory,'delivered.wav');
    await writeFile(shiftedPath,(reference.stdout as Buffer).subarray(-knownLag*4),{mode:0o600});
    await exec('/usr/bin/ffmpeg',['-hide_banner','-v','error','-nostdin','-f','f32le','-ar','48000','-ac','1','-i',shiftedPath,
      '-c:a','pcm_f32le',candidatePath],{timeout:10000});await chmod(candidatePath,0o600);
    const script=fileURLToPath(new URL('../scripts/analyze-source.ts',import.meta.url));
    const executed=await exec(process.execPath,[script,sourcePath,'--codec','opus','--channels','1','--compare',candidatePath],{timeout:15000,env:{}});
    assert.equal(executed.stderr,'');assert.match(executed.stdout,/^Offline analysis saved: /);
    const reportPath=executed.stdout.trim().slice('Offline analysis saved: '.length);
    const report=JSON.parse(await readFile(reportPath,'utf8'));
    const measured=report.comparison.alignment;
    assert.equal(measured.available,true);assert.equal(measured.estimatedCandidateLagSamples,knownLag);
    assert.equal(measured.estimatedCandidateLagMs,-13.5);assert.ok(measured.normalizedCorrelation>.999999);
    assert.equal(measured.maximumSearchLagSamples,48000);assert.equal(measured.comparisonWindowSamples,24000);
    assert.match(measured.note,/not network or HomeKit latency/);assert.match(measured.note,/ambiguous/);
    t.diagnostic(`Generated CLI alignment: lag ${measured.estimatedCandidateLagSamples} samples (${measured.estimatedCandidateLagMs} ms), correlation ${measured.normalizedCorrelation}, fixed window ${measured.comparisonWindowSamples} samples.`);
    assert.deepEqual(await readFile(sourcePath),input);
  }finally{await rm(directory,{recursive:true,force:true});}
});

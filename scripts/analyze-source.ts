import { constants } from 'node:fs';
import { open, lstat, realpath, mkdir, mkdtemp, writeFile } from 'node:fs/promises';
import { dirname, basename, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

// Offline only. Framing: RFC 3550, RFC 6184; Opus: RFC 6716 §3,
// RFC 7587 §4 and RFC 7845 §4.1. Never invent missing source samples.
const run = promisify(execFile);
const MAX_DUMP = 16 * 1024 * 1024 + 8;
export interface Packet { kind: 'video'|'audio'; atMs:number; sequence:number; timestamp:number; ssrc:number; payloadType:number; marker:boolean; payload:Buffer; bytes:number }
function invalid(code:string):never {throw new Error(code);}
export function parseRtp(data:Buffer):Omit<Packet,'kind'|'atMs'> {
  if(data.length<12||data.length>65507||data[0]>>6!==2)invalid('invalid-rtp-header');
  let offset=12+(data[0]&15)*4;
  if(offset>data.length)invalid('truncated-rtp-csrc');
  if(data[0]&16){if(offset+4>data.length)invalid('truncated-rtp-extension');offset+=4+data.readUInt16BE(offset+2)*4;}
  const padding=data[0]&32?data[data.length-1]:0;
  if((data[0]&32&&!padding)||offset+padding>=data.length)invalid('invalid-rtp-payload');
  return{sequence:data.readUInt16BE(2),timestamp:data.readUInt32BE(4),ssrc:data.readUInt32BE(8),payloadType:data[1]&127,
    marker:!!(data[1]&128),payload:Buffer.from(data.subarray(offset,data.length-padding)),bytes:data.length};
}
export function parseDump(data:Buffer):Packet[] {
  if(data.length<8||data.length>MAX_DUMP||data.subarray(0,8).toString()!=='HALORTP1')invalid('invalid-source-dump');
  const packets:Packet[]=[];let previous=-1;
  for(let offset=8;offset<data.length;){
    if(offset+13>data.length)invalid('truncated-source-record');
    const kind=data[offset],atMs=data.readDoubleBE(offset+1),size=data.readUInt32BE(offset+9);offset+=13;
    if(![1,2].includes(kind)||!Number.isFinite(atMs)||atMs<previous||atMs<0||atMs>8000||size<12||size>65507)invalid('invalid-source-record');
    if(offset+size>data.length)invalid('truncated-source-packet');
    if(packets.length>=100000)invalid('source-packet-budget');
    packets.push({kind:kind===1?'video':'audio',atMs,...parseRtp(data.subarray(offset,offset+size))});previous=atMs;offset+=size;
  }
  return packets;
}
const delta32=(next:number,previous:number)=>(next-previous+0x100000000)%0x100000000;
function ordered(packets:Packet[]):{packets:Packet[];duplicates:number;reordered:number;sequenceMissing:number} {
  if(!packets.length)return{packets:[],duplicates:0,reordered:0,sequenceMissing:0};
  const source=packets[0],rows=new Map<number,Packet>();let high=source.sequence,duplicates=0,reordered=0;
  for(const p of packets){
    if(p.ssrc!==source.ssrc||p.payloadType!==source.payloadType)invalid('multiple-rtp-sources-require-separate-analysis');
    const difference=((p.sequence-(high&65535)+32768)&65535)-32768,index=high+difference;
    if(index<high)reordered++;else high=index;
    const previous=rows.get(index);
    if(previous){if(previous.timestamp!==p.timestamp||previous.marker!==p.marker||!previous.payload.equals(p.payload))invalid('conflicting-duplicate-rtp');duplicates++;continue;}
    rows.set(index,p);
  }
  const entries=[...rows].sort((a,b)=>a[0]-b[0]);let missing=0;
  for(let i=1;i<entries.length;i++)missing+=entries[i][0]-entries[i-1][0]-1;
  return{packets:entries.map(([,p])=>p),duplicates,reordered,sequenceMissing:missing};
}
export function opusSamples(packet:Buffer):number {
  if(packet.length<1)invalid('empty-opus-packet');
  const config=packet[0]>>3,code=packet[0]&3;
  const frameSamples=config<12?[480,960,1920,2880][config&3]:config<16?[480,960][config&1]:120*(1<<(config&3));
  let count=code===0?1:2,at=1,end=packet.length;
  const length=()=>{if(at>=end)invalid('truncated-opus-size');const value=packet[at++];if(value<252)return value;if(at>=end)invalid('truncated-opus-size');return value+4*packet[at++];};
  const sizes:number[]=[];
  if(code===0)sizes.push(end-at);
  else if(code===1){if((end-at)%2)invalid('invalid-opus-cbr');sizes.push((end-at)/2,(end-at)/2);}
  else if(code===2){const first=length();sizes.push(first,end-at-first);}
  else {
    if(at>=end)invalid('truncated-opus-count');const header=packet[at++];count=header&63;
    if(!count||count>48||count*frameSamples>5760)invalid('invalid-opus-duration');
    if(header&64){let padding=0;for(;;){if(at>=end)invalid('truncated-opus-padding');const n=packet[at++];padding+=n===255?254:n;if(n!==255)break;}end-=padding;if(end<at)invalid('invalid-opus-padding');}
    if(header&128){let sum=0;for(let i=0;i<count-1;i++){const n=length();sizes.push(n);sum+=n;}sizes.push(end-at-sum);}
    else{if((end-at)%count)invalid('invalid-opus-cbr');for(let i=0;i<count;i++)sizes.push((end-at)/count);}
  }
  if(count*frameSamples>5760||sizes.some(n=>n<0||n>1275))invalid('invalid-opus-frame-size');
  return count*frameSamples;
}
const crcTable=Array.from({length:256},(_,value)=>{let crc=value<<24;for(let n=0;n<8;n++)crc=crc&0x80000000?(crc<<1)^0x04c11db7:crc<<1;return crc>>>0;});
function crc32(data:Buffer){let crc=0;for(const byte of data)crc=((crc<<8)^crcTable[((crc>>>24)^byte)&255])>>>0;return crc;}
export function opusOgg(payloads:Buffer[],channels:1|2):Buffer {
  if(![1,2].includes(channels)||!payloads.length)invalid('invalid-opus-ogg-input');
  let sequence=0,granule=0n;const result:Buffer[]=[];
  function packet(data:Buffer,flags:number,samples:bigint){
    const laces=Array(Math.floor(data.length/255)).fill(255);laces.push(data.length%255);let offset=0;
    for(let start=0;start<laces.length;start+=255){const part=laces.slice(start,start+255),final=start+255>=laces.length,length=part.reduce((a,b)=>a+b,0);
      const header=Buffer.alloc(27+part.length);header.write('OggS');header[5]=(start?1:flags&2)|(final?flags&4:0);
      header.writeBigInt64LE(final?samples:-1n,6);header.writeUInt32LE(7,14);header.writeUInt32LE(sequence++,18);header[26]=part.length;Buffer.from(part).copy(header,27);
      const page=Buffer.concat([header,data.subarray(offset,offset+length)]);page.writeUInt32LE(crc32(page),22);result.push(page);offset+=length;
    }
  }
  const head=Buffer.alloc(19);head.write('OpusHead');head[8]=1;head[9]=channels;head.writeUInt32LE(48000,12);
  const tags=Buffer.alloc(16);tags.write('OpusTags');packet(head,2,0n);packet(tags,0,0n);
  payloads.forEach((payload,index)=>{granule+=BigInt(opusSamples(payload));packet(payload,index===payloads.length-1?4:0,granule);});
  return Buffer.concat(result);
}
export function reconstructAudio(packets:Packet[],codec:'opus'|'pcmu',channels:1|2,rtpClockRate=codec==='opus'?48000:8000) {
  if(!['opus','pcmu'].includes(codec)||![1,2].includes(channels)||codec==='pcmu'&&channels!==1)invalid('explicit-audio-contract-required');
  if(codec==='opus'?![16000,24000,48000].includes(rtpClockRate):rtpClockRate!==8000)invalid('explicit-audio-rtp-clock-required');
  const order=ordered(packets);const segments:Array<{packets:Packet[];samples:number;startTimestamp:number;startAtMs:number}>=[];
  let previous:Packet|undefined,previousSamples=0,missingSamples=0,overlapSamples=0,totalSamples=0;
  const durations:Record<string,number>={};const rate=codec==='opus'?48000:8000;
  for(const packet of order.packets){
    const samples=codec==='opus'?opusSamples(packet.payload):packet.payload.length;
    totalSamples+=samples;if(totalSamples>30*rate)invalid('audio-media-duration-budget');
    const duration=String(samples*1000/rate);durations[duration]=(durations[duration]??0)+1;
    const delta=previous?delta32(packet.timestamp,previous.timestamp):0;
    if(previous&&delta>=0x80000000)invalid('backwards-audio-timestamp');
    const decodedDelta=delta*rate/rtpClockRate;
    const continuous=previous&&decodedDelta===previousSamples&&((packet.sequence-previous.sequence)&65535)===1;
    if(!continuous){
      if(segments.length>=64)invalid('audio-segment-budget');
      segments.push({packets:[],samples:0,startTimestamp:packet.timestamp,startAtMs:packet.atMs});
      if(previous){missingSamples+=Math.max(0,decodedDelta-previousSamples);overlapSamples+=Math.max(0,previousSamples-decodedDelta);}
    }
    const segment=segments.at(-1)!;segment.packets.push(packet);segment.samples+=samples;
    if(segment.samples/rate>30)invalid('audio-media-duration-budget');
    previous=packet;previousSamples=samples;
  }
  return{segments:segments.map(s=>({...s,payloadBytes:s.packets.reduce((n,p)=>n+p.payload.length,0),
    data:codec==='opus'?opusOgg(s.packets.map(p=>p.payload),channels):Buffer.concat(s.packets.map(p=>p.payload))})),
    statistics:{rate,rtpClockRate,channels,packets:order.packets.length,duplicates:order.duplicates,reordered:order.reordered,sequenceMissing:order.sequenceMissing,
      missingSamples,overlapSamples,packetDurationMs:durations,decodedPayloadSamples:segments.reduce((n,s)=>n+s.samples,0),
      note:'Each file is one continuous received RTP span. No missing packets, PLC, gain, filtering or timestamp padding are synthesized. Opus pre-skip is unknown for this midstream capture and is zero.'}};
}
function rbsp(data:Buffer):Buffer {
  const out:number[]=[];let zeros=0;
  for(let i=0;i<data.length;i++){const b=data[i];if(zeros>=2&&b===3){if(i+1>=data.length||data[i+1]>3)invalid('invalid-h264-escape');zeros=0;continue;}out.push(b);zeros=b===0?zeros+1:0;}
  return Buffer.from(out);
}
function reader(data:Buffer) {
  let bit=0;return{skip(n:number){bit+=n;if(bit>data.length*8)invalid('truncated-h264-header');},ue(){let zero=0;
    while(true){if(bit>=data.length*8||zero>31)invalid('invalid-h264-exp-golomb');const value=(data[bit>>3]>>(7-(bit&7)))&1;bit++;if(value)break;zero++;}
    let result=0;for(let i=0;i<zero;i++){if(bit>=data.length*8)invalid('truncated-h264-header');result=result*2+((data[bit>>3]>>(7-(bit&7)))&1);bit++;}return 2**zero-1+result;}};
}
const prefix=Buffer.from([0,0,0,1]);
export function reconstructVideo(packets:Packet[]) {
  const order=ordered(packets),sps=new Map<number,Buffer>(),pps=new Map<number,{sps:number;nal:Buffer}>();const output:Buffer[]=[];
  let previous:Packet|undefined,timestamp:number|undefined,units:Buffer[]=[],broken=false,needIdr=true;
  let fragment:{header:number;parts:Buffer[];bytes:number}|undefined;
  let discarded=0,frames=0,idrs=0,configChanges=0,nalBytes=0;const frameTimestamps:number[]=[];
  const reset=()=>{units=[];fragment=undefined;broken=false;};
  const nal=(data:Buffer)=>{if(!data.length||data[0]&128||(data[0]&31)<1||(data[0]&31)>23)invalid('invalid-h264-nal');units.push(Buffer.from(data));nalBytes+=data.length;if(nalBytes>MAX_DUMP)invalid('h264-output-budget');};
  const flush=()=>{
    if(broken||fragment){discarded++;needIdr=true;reset();return;}
    const slices:Array<{nal:Buffer;pps:number}>=[];
    for(const data of units){const type=data[0]&31;
      if(type===7){const r=reader(rbsp(data.subarray(1)));r.skip(24);const id=r.ue();if(id>31)invalid('invalid-h264-sps-id');
        const old=sps.get(id);if(old&&!old.equals(data)){needIdr=true;configChanges++;}sps.set(id,data);
      }else if(type===8){const r=reader(rbsp(data.subarray(1))),id=r.ue(),source=r.ue();if(id>255||source>31)invalid('invalid-h264-pps-id');
        const old=pps.get(id);if(old&&!old.nal.equals(data)){needIdr=true;configChanges++;}pps.set(id,{sps:source,nal:data});
      }else if(type===1||type===5){const r=reader(rbsp(data.subarray(1)));r.ue();if(r.ue()>9)invalid('invalid-h264-slice-type');const id=r.ue();if(id>255)invalid('invalid-h264-slice-pps');slices.push({nal:data,pps:id});}
    }
    if(!slices.length){reset();return;}
    const idr=slices.every(s=>(s.nal[0]&31)===5);
    if(!idr&&slices.some(s=>(s.nal[0]&31)===5))invalid('mixed-h264-idr-access-unit');
    const valid=slices.every(s=>{const p=pps.get(s.pps);return p&&sps.has(p.sps);});
    if(!valid||needIdr&&!idr){discarded++;needIdr=true;reset();return;}
    if(idr){for(const id of new Set(slices.map(s=>s.pps))){const p=pps.get(id)!;output.push(prefix,sps.get(p.sps)!,prefix,p.nal);}needIdr=false;idrs++;}
    for(const data of units)if(![7,8].includes(data[0]&31))output.push(prefix,data);
    frames++;frameTimestamps.push(timestamp!);reset();
  };
  for(const packet of order.packets){
    if(timestamp!==undefined&&packet.timestamp!==timestamp){if(units.length||fragment){discarded++;needIdr=true;}reset();}
    timestamp=packet.timestamp;
    if(previous&&((packet.sequence-previous.sequence)&65535)!==1){broken=true;fragment=undefined;needIdr=true;}
    const data=packet.payload,type=data[0]&31;
    if(data[0]&128)invalid('invalid-h264-forbidden-bit');
    if(type>=1&&type<=23){if(fragment)broken=true;fragment=undefined;nal(data);}
    else if(type===24){if(fragment)broken=true;fragment=undefined;let offset=1,count=0;
      while(offset<data.length){if(offset+2>data.length)invalid('truncated-h264-stap');const size=data.readUInt16BE(offset);offset+=2;if(!size||offset+size>data.length||++count>256)invalid('invalid-h264-stap');nal(data.subarray(offset,offset+size));offset+=size;}
      if(count===0)invalid('empty-h264-stap');
    }else if(type===28){if(data.length<3||data[1]&32||(data[1]&31)<1||(data[1]&31)>23||(data[1]&192)===192)invalid('invalid-h264-fu');
      const header=(data[0]&224)|(data[1]&31),start=!!(data[1]&128),end=!!(data[1]&64);
      if(start){if(fragment)broken=true;fragment={header,parts:[Buffer.from([header]),data.subarray(2)],bytes:data.length-1};}
      else if(!fragment||fragment.header!==header){broken=true;fragment=undefined;}
      else{fragment.parts.push(data.subarray(2));fragment.bytes+=data.length-2;if(fragment.bytes>4*1024*1024)invalid('h264-nal-budget');if(end){nal(Buffer.concat(fragment.parts));fragment=undefined;}}
    }else invalid('unsupported-h264-packetization');
    if(packet.marker)flush();previous=packet;
  }
  if(units.length||fragment){discarded++;needIdr=true;}
  const deltas=frameTimestamps.slice(1).map((value,i)=>delta32(value,frameTimestamps[i])).filter(n=>n>0&&n<0x80000000);
  const span=deltas.reduce((n,d)=>n+d,0);
  return{data:Buffer.concat(output),statistics:{frames,idrs,discardedAccessUnits:discarded,configChanges,sequenceMissing:order.sequenceMissing,
    duplicates:order.duplicates,reordered:order.reordered,rtpMeanFps:span?deltas.length*90000/span:null,
    rtpFrameIntervalsMs:summary(deltas.map(n=>n/90)),requiresNextIdr:needIdr,
    note:'Only complete access units with known SPS/PPS and an IDR recovery point are reconstructed. Annex B has no RTP timing; use RTP cadence rather than ffprobe raw-stream frame-rate defaults.'}};
}
function summary(values:number[]){if(!values.length)return null;const ordered=[...values].sort((a,b)=>a-b);return{count:values.length,min:ordered[0],median:ordered[Math.floor((ordered.length-1)/2)],p95:ordered[Math.ceil(ordered.length*.95)-1],max:ordered.at(-1),mean:values.reduce((a,b)=>a+b,0)/values.length};}
export function arrivalStatistics(packets:Packet[],rate:number){const ordered=packets;const duration=ordered.length>1?ordered.at(-1)!.atMs-ordered[0].atMs:0;
  const bytes=packets.reduce((n,p)=>n+p.bytes,0),payloadBytes=packets.reduce((n,p)=>n+p.payload.length,0);
  const mediaSpan=packets.length>1?delta32(packets.at(-1)!.timestamp,packets[0].timestamp)/rate:0;
  return{packets:packets.length,bytes,payloadBytes,arrivalSpanMs:duration,arrivalGapsMs:summary(ordered.slice(1).map((p,i)=>p.atMs-ordered[i].atMs)),
    observedRtpKbps:duration?bytes*8/duration:null,observedPayloadKbps:duration?payloadBytes*8/duration:null,rtpSpanSeconds:mediaSpan<3600?mediaSpan:null};}
export function pcmStatistics(data:Buffer,channels:number,rate=48000){if(![1,2].includes(channels)||!Number.isFinite(rate)||rate<=0||data.length%4||data.length/4%channels)invalid('invalid-decoded-pcm');let energy=0,peak=0,clipped=0,dc=0;
  for(let i=0;i<data.length;i+=4){const v=data.readFloatLE(i);if(!Number.isFinite(v))invalid('nonfinite-decoded-pcm');energy+=v*v;dc+=v;peak=Math.max(peak,Math.abs(v));if(Math.abs(v)>=32767/32768)clipped++;}
  const count=data.length/4;return{samples:count,frames:count/channels,seconds:count/channels/rate,rms:count?Math.sqrt(energy/count):0,peak,dc:count?dc/count:0,nearFullScaleSamples:clipped,nearFullScaleFraction:count?clipped/count:0};}
function mono(data:Buffer,channels:number){
  if(![1,2].includes(channels)||data.length%(4*channels))invalid('invalid-comparison-pcm');
  if(data.length/(4*channels)>30*48000)invalid('comparison-pcm-duration-budget');
  const values=new Float64Array(data.length/4/channels);
  for(let i=0;i<values.length;i++){let sum=0;for(let ch=0;ch<channels;ch++){
    const value=data.readFloatLE((i*channels+ch)*4);if(!Number.isFinite(value))invalid('nonfinite-comparison-pcm');sum+=value;
  }values[i]=sum/channels;}return values;
}
export function comparePcm(reference:Buffer,candidate:Buffer,channels:1|2){
  const a=mono(reference,channels),b=mono(candidate,channels),shortest=Math.min(a.length,b.length);
  if(shortest<2400)return{available:false,reason:'insufficient-overlap'};
  // Every lag scores exactly the same source samples. Changing the overlap with
  // the lag, or skipping whole milliseconds of a chirp, biases the chosen phase.
  // Short inputs use a smaller explicitly reported search range to retain 50 ms.
  const maximumLag=Math.min(48000,Math.floor((shortest-2400)/2));
  const count=Math.min(24000,shortest-maximumLag*2),lastStart=shortest-maximumLag-count;
  let first=maximumLag,energy=-1;
  const windowEnergy=(start:number)=>{let total=0;for(let at=start;at<start+count;at++)total+=a[at]*a[at];return total;};
  // Prefer an energetic fixed window rather than treating a silent introduction
  // as evidence that the entire bounded capture has no correlatable audio.
  const windowStep=Math.max(1,Math.floor(count/4));
  for(let start=maximumLag;start<=lastStart;start+=windowStep){const value=windowEnergy(start);if(value>energy){energy=value;first=start;}}
  if(lastStart!==first){const value=windowEnergy(lastStart);if(value>energy){energy=value;first=lastStart;}}
  if(energy<=1e-18)return{available:false,reason:'no-correlated-nonsilent-overlap'};
  const score=(lag:number,stride:number)=>{let ab=0,aa=0,bb=0;
    for(let at=first;at<first+count;at+=stride){const x=a[at],y=b[at+lag];ab+=x*y;aa+=x*x;bb+=y*y;}
    return aa*bb>1e-18?ab/Math.sqrt(aa*bb):-1;
  };
  // Scan every integer lag using decimated scoring. A multi-sample lag grid can
  // entirely miss the correct phase of broadband audio, even before refinement.
  let best=-Infinity,lag=0;
  for(let n=-maximumLag;n<=maximumLag;n++){const value=score(n,8);if(value>best){best=value;lag=n;}}
  const coarse=lag;best=-Infinity;
  // Compare refinement scores at full sample resolution, never against a score
  // computed on the coarse decimated sample set.
  for(let n=Math.max(-maximumLag,coarse-4);n<=Math.min(maximumLag,coarse+4);n++){
    const value=score(n,1);if(value>best){best=value;lag=n;}
  }
  if(best<0)return{available:false,reason:'no-correlated-nonsilent-overlap'};
  const overlap=Math.max(0,Math.min(a.length,b.length-lag)-Math.max(0,-lag));
  return{available:true,normalizedCorrelation:Math.min(1,best),estimatedCandidateLagSamples:lag,estimatedCandidateLagMs:lag/48,overlapSamples:overlap,
    referenceCoverage:overlap/a.length,candidateCoverage:overlap/b.length,
    comparisonWindowStartSample:first,comparisonWindowSamples:count,maximumSearchLagSamples:maximumLag,
    note:'Content alignment within the reported range (at most ±1 second), not network or HomeKit latency. Correlation uses one fixed nonsilent window of at most 0.5 seconds; it does not establish whole-recording fidelity. Repetitive audio, silence, changed gain or discontinuities can make the estimate ambiguous.'};}
async function privateInput(path:string,maxBytes:number):Promise<{data:Buffer;path:string}> {
  const resolved=resolve(path),parent=await realpath(dirname(resolved));const parentStat=await lstat(parent);
  if(!parentStat.isDirectory()||parentStat.uid!==process.getuid?.()||parentStat.mode&0o077)invalid('private-input-directory-required');
  const file=await open(join(parent,basename(resolved)),constants.O_RDONLY|constants.O_NOFOLLOW);
  try{const stat=await file.stat();if(!stat.isFile()||stat.uid!==process.getuid?.()||stat.mode&0o077||stat.size<1||stat.size>maxBytes)invalid('private-input-file-required');
    const data=Buffer.alloc(maxBytes+1);let size=0;while(size<data.length){const read=await file.read(data,size,data.length-size,null);if(!read.bytesRead)break;size+=read.bytesRead;}
    if(size<1||size>maxBytes)invalid('input-grew-beyond-budget');return{data:data.subarray(0,size),path:join(parent,basename(resolved))};}
  finally{await file.close();}
}
async function probe(path:string,kind:'video'|'audio') {
  try{const result=await run('/usr/bin/ffprobe',['-v','error','-protocol_whitelist','file,pipe','-select_streams',kind==='video'?'v:0':'a:0',
    '-show_entries','stream=codec_name,profile,level,width,height,pix_fmt,sample_rate,channels,r_frame_rate,avg_frame_rate','-of','json',path],{encoding:'utf8',timeout:10000,maxBuffer:128*1024,killSignal:'SIGKILL'});return{available:true,...JSON.parse(result.stdout)};}
  catch{return{available:false,reason:'ffprobe-failed'};}
}
async function decode(path:string,codec:'libopus'|'opus'|'pcmu'|'auto',channels:1|2) {
  try{const args=['-hide_banner','-loglevel','error','-nostdin','-protocol_whitelist','file,pipe',
    ...(codec==='pcmu'?['-f','mulaw','-ar','8000','-ac','1']:codec==='auto'?[]:['-c:a',codec]),'-i',path,'-map','0:a:0','-vn','-t','10','-ac',String(channels),'-ar','48000','-c:a','pcm_f32le','-f','f32le','pipe:1'];
    const result=await run('/usr/bin/ffmpeg',args,{encoding:'buffer',timeout:15000,maxBuffer:5*1024*1024,killSignal:'SIGKILL'});
    const pcm=result.stdout as Buffer;return{available:true as const,pcm,statistics:pcmStatistics(pcm,channels),decodeLimitSeconds:10};
  }catch{return{available:false as const,reason:'decoder-failed'};}
}
export async function analyzeSource(path:string,options:{codec:'opus'|'pcmu';channels:1|2;compare?:string;audioRtpClockRate?:number}) {
  if(!['opus','pcmu'].includes(options.codec)||![1,2].includes(options.channels)||options.codec==='pcmu'&&options.channels!==1)invalid('explicit-audio-contract-required');
  const input=await privateInput(path,MAX_DUMP),packets=parseDump(input.data),video=packets.filter(p=>p.kind==='video'),audio=packets.filter(p=>p.kind==='audio');
  const audioRtpClockRate=options.audioRtpClockRate??(options.codec==='opus'?48000:8000);
  const reconstructedAudio=reconstructAudio(audio,options.codec,options.channels,audioRtpClockRate),reconstructedVideo=reconstructVideo(video);
  const base=join(dirname(input.path),'.analysis');await mkdir(base,{mode:0o700}).catch((error:NodeJS.ErrnoException)=>{if(error.code!=='EEXIST')throw error;});
  const stat=await lstat(base);if(!stat.isDirectory()||stat.isSymbolicLink()||stat.uid!==process.getuid?.()||stat.mode&0o077)invalid('private-analysis-directory-required');
  const directory=await mkdtemp(join(base,'capture-'));
  const save=async(name:string,data:Buffer|string)=>{const path=join(directory,name);await writeFile(path,data,{mode:0o600,flag:'wx'});return path;};
  const audioReports:object[]=[];let reference:Buffer|undefined,referenceSegment=-1;
  for(let i=0;i<reconstructedAudio.segments.length;i++){
    const segment=reconstructedAudio.segments[i],name=`audio-${String(i).padStart(2,'0')}`;
    const expectedFramesAt48000Hz=segment.samples*48000/reconstructedAudio.statistics.rate;
    const original=await save(name+(options.codec==='opus'?'.ogg':'.mulaw'),segment.data);
    const ref=await decode(original,options.codec==='opus'?'libopus':'pcmu',options.channels);
    const native=options.codec==='opus'?await decode(original,'opus',options.channels):undefined;
    if(ref.available){await save(`${name}-reference.f32le`,ref.pcm);if(!reference||ref.pcm.length>reference.length){reference=ref.pcm;referenceSegment=i;}}
    if(native?.available)await save(`${name}-native.f32le`,native.pcm);
    audioReports.push({index:i,startAtMs:segment.startAtMs,startTimestamp:segment.startTimestamp,packets:segment.packets.length,payloadBytes:segment.payloadBytes,sourceSamples:segment.samples,expectedFramesAt48000Hz,
      reference:ref.available?{available:true,statistics:ref.statistics,decodeLimitSeconds:ref.decodeLimitSeconds,sampleCoverage:ref.statistics.frames/expectedFramesAt48000Hz}:ref,
      native:native?.available?{available:true,statistics:native.statistics,sampleCoverage:native.statistics.frames/expectedFramesAt48000Hz,comparison:ref.available?comparePcm(ref.pcm,native.pcm,options.channels):undefined}:native});
  }
  let videoProbe:unknown={available:false,reason:'no-decodable-video'};
  if(reconstructedVideo.data.length){const raw=await save('video.h264',reconstructedVideo.data);videoProbe=await probe(raw,'video');}
  let comparison:unknown;
  if(options.compare){const source=await privateInput(options.compare,64*1024*1024),local=await save('comparison-media',source.data);const metadata=await probe(local,'audio');
    const codec=(metadata as {streams?:Array<{codec_name?:string}>}).streams?.[0]?.codec_name;
    const decoded=await decode(local,codec==='opus'?'libopus':'auto',options.channels);
    if(decoded.available)await save('comparison.f32le',decoded.pcm);
    comparison={probe:metadata,referenceSegment,decoded:decoded.available?{available:true,statistics:decoded.statistics}:decoded,
      alignment:decoded.available&&reference?comparePcm(reference,decoded.pcm,options.channels):{available:false,reason:'reference-or-comparison-unavailable'}};
  }
  const report={format:'HALORTP1',captureBytes:input.data.length,capturedArrivalMs:packets.at(-1)?.atMs??0,codec:options.codec,channels:options.channels,audioRtpClockRate,
    video:{arrival:arrivalStatistics(video,90000),reconstruction:reconstructedVideo.statistics,probe:videoProbe},
    audio:{arrival:arrivalStatistics(audio,audioRtpClockRate),reconstruction:reconstructedAudio.statistics,segments:audioReports},comparison,
    limitations:['Offline reconstruction from a bounded camera-source capture, not Apple playback proof.','RTP packet gaps and arrival stalls are separate observations.','No original camera DSP can be reversed or inferred.','A native decoder result is a comparison, not assumed correct.','Original RTP file is unchanged; reconstruction skips incomplete video dependencies and splits audio timeline gaps.']};
  await save('report.json',JSON.stringify(report,null,2)+'\n');return{directory,report};
}
const help=`Offline analysis of an explicitly captured private HALORTP1 file. No Ring calls.\nUsage: node scripts/analyze-source.ts PRIVATE.rtp --codec opus|pcmu --channels 1|2 [--compare PRIVATE_OUTPUT_MEDIA] [--audio-rtp-clock HZ]\nRing WebRTC Opus uses a 48 kHz RTP clock; use the negotiated channel count (normally 2), not a guess. PCMU requires channels 1.\nFor classic HomeKit-delivered Opus only, explicitly supply --audio-rtp-clock 16000 or 24000 from the negotiated receiver selection. Source and encoder Opus default to RFC 7587 48000; the tool never guesses a wire clock. PCM sample counts and Ogg granules remain based on decoded samples, independent of RTP clock units.\nInput file must be owner-only inside an owner-only directory. Results are created below that directory's .analysis/ with mode 0700; files use 0600.\nThe reference is original payload audio decoded with libopus; native FFmpeg decoding is separately labeled. Each missing RTP interval creates a separate audio file. No noise filtering, gain, missing audio or preroll is added.\nFloat PCM outputs are 48 kHz, little-endian float32, with the selected channels. Comparison alignment is a content estimate, not playback latency.\nReferences: https://www.rfc-editor.org/rfc/rfc6716 https://www.rfc-editor.org/rfc/rfc7587 https://www.rfc-editor.org/rfc/rfc7845 https://www.rfc-editor.org/rfc/rfc6184\n`;
async function main(){const args=process.argv.slice(2);if(args.length===1&&args[0]==='--help'){console.log(help);return;}const path=args.shift();const opts=new Map<string,string>();
  while(args.length){const key=args.shift()!,value=args.shift();if(!['--codec','--channels','--compare','--audio-rtp-clock'].includes(key)||!value||opts.has(key))invalid('invalid-analysis-arguments');opts.set(key,value);}
  if(!path||!['opus','pcmu'].includes(opts.get('--codec')??'')||!['1','2'].includes(opts.get('--channels')??''))invalid('explicit-codec-and-channels-required');
  const result=await analyzeSource(path,{codec:opts.get('--codec') as 'opus'|'pcmu',channels:Number(opts.get('--channels')) as 1|2,compare:opts.get('--compare'),
    audioRtpClockRate:opts.has('--audio-rtp-clock')?Number(opts.get('--audio-rtp-clock')):undefined});
  console.log(`Offline analysis saved: ${join(result.directory,'report.json')}`);
}
if(process.argv[1]&&resolve(process.argv[1])===fileURLToPath(import.meta.url))void main().catch(()=>{console.error('Offline analysis failed: invalid private input, malformed capture, or unavailable local tooling. No account access occurred.');process.exitCode=1;});

import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import {randomBytes} from 'node:crypto';
import {mkdtemp,writeFile,readFile,rm,mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {SrtpSession,ProtectionProfileAes128CmHmacSha1_80,RtpPacket} from 'werift-rtp';
import {SafetyGate} from '../src/safety.ts';
import {SessionDirector} from '../src/sessions.ts';
import {SyntheticLiveDelegate,assertPrivateLoopback} from '../src/live-prototype.ts';
import {distribution} from '../src/metrics.ts';
import type {PrepareStreamRequest,StartStreamRequest} from '@homebridge/hap-nodejs';
const exec=promisify(execFile);
function crc32(bytes:Buffer) {let crc=0;for(const byte of bytes){crc^=byte<<24;for(let j=0;j<8;j++)crc=(crc&0x80000000)?(crc<<1)^0x04c11db7:crc<<1;}return crc>>>0;}
function ogg(packets:Buffer[]) {
  let sequence=0;
  const page=(packet:Buffer,flags:number,granule:number)=>{
    const laces=Array(Math.floor(packet.length/255)).fill(255);laces.push(packet.length%255);
    const h=Buffer.alloc(27+laces.length);h.write('OggS');h[5]=flags;h.writeBigUInt64LE(BigInt(granule),6);h.writeUInt32LE(7,14);h.writeUInt32LE(sequence++,18);h[26]=laces.length;Buffer.from(laces).copy(h,27);
    const result=Buffer.concat([h,packet]);result.writeUInt32LE(crc32(result),22);return result;
  };
  const head=Buffer.alloc(19);head.write('OpusHead');head[8]=1;head[9]=1;head.writeUInt32LE(24000,12);
  const tags=Buffer.alloc(16);tags.write('OpusTags');
  return Buffer.concat([page(head,2,0),page(tags,0,0),...packets.map((p,i)=>page(p,i===packets.length-1?4:0,(i+1)*960))]);
}
function annexB(packets:RtpPacket[]) {
  const result:Buffer[]=[];let fragment:Buffer[]|undefined;
  const prefix=Buffer.from([0,0,0,1]);
  for(const {payload:p} of packets){const type=p[0]&31;
    if(type>=1&&type<=23)result.push(prefix,p);
    else if(type===24){for(let at=1;at+2<=p.length;){const size=p.readUInt16BE(at);at+=2;assert.ok(size>0&&at+size<=p.length);result.push(prefix,p.subarray(at,at+size));at+=size;}}
    else if(type===28){if(p[1]&128)fragment=[Buffer.from([(p[0]&224)|(p[1]&31)])];if(fragment)fragment.push(p.subarray(2));if(p[1]&64&&fragment){result.push(prefix,Buffer.concat(fragment));fragment=undefined;}}
  }
  return Buffer.concat(result);
}

async function capture(run: number) {
  assertPrivateLoopback();
  const sockets=[createSocket('udp4'),createSocket('udp4')];
  await Promise.all(sockets.map(socket=>new Promise<void>((resolve,reject)=>{socket.once('error',reject);socket.bind(0,'127.0.0.1',resolve);} )));
  const request:PrepareStreamRequest={sessionID:`real-synthetic-srtp-${run}`,sourceAddress:'127.0.0.1',targetAddress:'127.0.0.1',addressVersion:'ipv4',
    video:{port:sockets[0].address().port,srtpCryptoSuite:0,srtp_key:randomBytes(16),srtp_salt:randomBytes(14)},
    audio:{port:sockets[1].address().port,srtpCryptoSuite:0,srtp_key:randomBytes(16),srtp_salt:randomBytes(14)}};
  const selected:StartStreamRequest={sessionID:request.sessionID,type:'start' as StartStreamRequest['type'],
    video:{codec:0,profile:0,level:0,packetizationMode:0,width:320,height:180,fps:15,pt:99,ssrc:1,max_bit_rate:256,rtcp_interval:0.5,mtu:1200},
    audio:{codec:'OPUS' as StartStreamRequest['audio']['codec'],channel:1,bit_rate:0,sample_rate:24,packet_time:20,pt:110,ssrc:2,max_bit_rate:24,rtcp_interval:0.5,comfort_pt:13,comfortNoiseEnabled:false}};
  let opens=0,closed=false;const now=performance.now();
  const gate=new SafetyGate({permit:{runId:'srtp-proof',cameraId:'synthetic',expiresAtMs:now+15000,hardMaxSessionMs:10000,maxOpens:1,totalCaptureMs:10000}});
  const director=new SessionDirector({gate,provider:{kind:'synthetic',async acquire(){opens++;return{async close(){closed=true;},proveClosed:()=>closed};},proveIdle:()=>closed}});
  const live=new SyntheticLiveDelegate({director,cameraId:'synthetic',maximumSessionMs:9000});
  const packets:RtpPacket[][]=[[],[]];let authenticationChecked=false;let packetError:unknown;
  const dir=await mkdtemp(join(tmpdir(),'halo-live-srtp-'));let timer:ReturnType<typeof setTimeout>|undefined;
  let requestedAt=0;const firstPacket:Array<number|undefined>=[undefined,undefined];let firstFrameMs:number|undefined;
  let firstDecode:Promise<number>|undefined;
  let finish!:()=>void;const enough=new Promise<void>(resolve=>{finish=resolve;});
  sockets.forEach((socket,index)=>{
    const source=index===0?request.video:request.audio;
    const makeDecrypt=()=>new SrtpSession({profile:ProtectionProfileAes128CmHmacSha1_80,keys:{localMasterKey:source.srtp_key,localMasterSalt:source.srtp_salt,remoteMasterKey:source.srtp_key,remoteMasterSalt:source.srtp_salt}});
    const decrypt=makeDecrypt();
    socket.on('message',bytes=>{if(bytes[1]>=192&&bytes[1]<=223)return;
      try{
        if(!authenticationChecked){const altered=Buffer.from(bytes);altered[altered.length-1]^=1;assert.throws(()=>makeDecrypt().decrypt(altered));authenticationChecked=true;}
        const packet=RtpPacket.deSerialize(decrypt.decrypt(bytes));assert.equal(packet.header.payloadType,index===0?99:110);packets[index].push(packet);
        firstPacket[index] ??= performance.now()-requestedAt;
        if(index===0 && packet.header.marker && firstFrameMs===undefined){
          firstFrameMs=performance.now()-requestedAt;
          const initialFrame=annexB(packets[0]);
          // Decode only the first complete received frame immediately. This includes
          // a separate decoder process/file launch; it is not an Apple display timestamp.
          firstDecode=(async()=>{
            await writeFile(join(dir,'first.h264'),initialFrame);
            await exec('/usr/bin/ffmpeg',['-hide_banner','-loglevel','error','-threads','1','-i',join(dir,'first.h264'),'-frames:v','1','-pix_fmt','yuv420p','-f','rawvideo',join(dir,'first.yuv')],{timeout:5000});
            assert.equal((await readFile(join(dir,'first.yuv'))).length,320*180*3/2);
            return performance.now()-requestedAt;
          })();void firstDecode.catch(error=>{packetError=error;finish();});
        }
        if(packets[0].filter(p=>p.header.marker).length>=30&&packets[1].length>=100)finish();
      }catch(error){packetError=error;finish();}
    });
  });
  try{
    await live.prepare(request);assert.equal(opens,0);requestedAt=performance.now();await live.start(selected);assert.equal(opens,1);
    await Promise.race([enough,new Promise((_,reject)=>{timer=setTimeout(()=>reject(new Error('SRTP media deadline')),8000);})]);
    if(packetError)throw packetError;
    const stopAt=performance.now();await live.stop(request.sessionID);const stopMs=performance.now()-stopAt;assert.equal(closed,true);assert.equal(gate.status().sourceOwned,false);
    assert.ok(authenticationChecked);assert.ok(packets[0].filter(p=>p.header.marker).length>=30);assert.ok(packets[1].length>=100);
    for(let i=1;i<packets[1].length;i++)assert.equal((packets[1][i].header.timestamp-packets[1][i-1].header.timestamp)>>>0,960);
    await writeFile(join(dir,'video.h264'),annexB(packets[0]));await writeFile(join(dir,'audio.ogg'),ogg(packets[1].map(p=>p.payload)));
    await exec('/usr/bin/ffmpeg',['-hide_banner','-loglevel','error','-threads','1','-i',join(dir,'video.h264'),'-frames:v','10','-pix_fmt','yuv420p','-f','rawvideo',join(dir,'video.yuv')],{timeout:5000});
    await exec('/usr/bin/ffmpeg',['-hide_banner','-loglevel','error','-c:a','libopus','-i',join(dir,'audio.ogg'),'-ac','1','-ar','24000','-f','s16le',join(dir,'audio.pcm')],{timeout:5000});
    const video=await readFile(join(dir,'video.yuv'));const audio=await readFile(join(dir,'audio.pcm'));
    assert.equal(video.length,10*320*180*3/2);assert.ok(audio.length>=24000*2);
    let sum=0,clipped=0;for(let i=0;i<audio.length;i+=2){const value=audio.readInt16LE(i);sum+=value**2;if(Math.abs(value)>=32767)clipped++;}
    const rms=Math.sqrt(sum/(audio.length/2));assert.ok(rms>500);assert.equal(clipped,0);
    assert.equal(live.status().sessions,0);
    const firstPictureMs=await firstDecode;assert.ok(firstPictureMs!==undefined);
    return {run,videoPackets:packets[0].length,audioPackets:packets[1].length,videoFramesReceived:packets[0].filter(p=>p.header.marker).length,
      framesDecoded:10,firstFrameDecoded:true,audioSamplesDecoded:audio.length/2,audioRms:rms,audioClippedSamples:clipped,
      requestToFirstAuthenticatedVideoMs:firstPacket[0]!,requestToFirstAuthenticatedAudioMs:firstPacket[1]!,
      requestToFirstCompleteVideoFrameMs:firstFrameMs!,requestToFirstDecodedPictureMs:firstPictureMs!,stopMs,
      sourceOpens:opens,sourceClosed:closed,sourceOwned:gate.status().sourceOwned,remainingLiveSessions:live.status().sessions};
  }finally{clearTimeout(timer);await live.close();await director.shutdown();await Promise.all(sockets.map(s=>new Promise<void>(resolve=>s.close(()=>resolve()))));await rm(dir,{recursive:true,force:true});}
}

test('ten synthetic live starts authenticate, decode picture/audio, and retire all ownership', {timeout:60000},async()=>{
  const runs=[];for(let run=1;run<=10;run++)runs.push(await capture(run));
  const timings={
    requestToFirstAuthenticatedVideoMs:distribution(runs.map(r=>r.requestToFirstAuthenticatedVideoMs)),
    requestToFirstAuthenticatedAudioMs:distribution(runs.map(r=>r.requestToFirstAuthenticatedAudioMs)),
    requestToFirstCompleteVideoFrameMs:distribution(runs.map(r=>r.requestToFirstCompleteVideoFrameMs)),
    requestToFirstDecodedPictureMs:distribution(runs.map(r=>r.requestToFirstDecodedPictureMs)),
    stopMs:distribution(runs.map(r=>r.stopMs)),
  };
  await mkdir(new URL('../evidence/',import.meta.url),{recursive:true});
  await writeFile(new URL('../evidence/live-srtp.json',import.meta.url),JSON.stringify({
    synthetic:true,network:'private-loopback-only',runs,timings,
    video:'H264 baseline 320x180 15fps synthetic testsrc2',audio:'Opus 24kHz mono 20ms synthetic sine; reference libopus decoder',
    firstPictureMethod:'First complete authenticated RTP frame is immediately reconstructed and decoded through a separate FFmpeg process and temporary file. Includes process/file overhead; not Apple render latency.',
    limitations:['No Ring media/account/camera calls','No Apple client, RTCP feedback, reconfiguration or talkback qualification','No hardware or real-network latency claim']
  },null,2)+'\n');
});

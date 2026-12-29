import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import {randomBytes} from 'node:crypto';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {mkdtemp,writeFile,readFile,rm,mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {SrtpSession,SrtcpSession,ProtectionProfileAes128CmHmacSha1_80,RtpPacket} from 'werift-rtp';
import {parseRingAnswer} from '../src/ring-peer.ts';
import {ReceivedMedia} from '../src/media/received-media.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {syntheticRtpSource,annexB,opusOgg,videoSlices} from './media-fixture.ts';
import type {PrepareStreamRequest,StartStreamRequest} from '@homebridge/hap-nodejs';
const exec=promisify(execFile);
async function udp(){const s=createSocket('udp4');await new Promise<void>((resolve,reject)=>{s.once('error',reject);s.bind(0,'127.0.0.1',resolve);});return s;}
async function queued(port:number){const table=await readFile('/proc/net/udp','utf8');return table.split('\n').slice(1).flatMap(line=>{
  const f=line.trim().split(/\s+/);if(Number.parseInt(f[1]?.split(':')[1],16)!==port)return[];return[Number.parseInt(f[4].split(':')[1],16)];
});}
for(const mode of ['copy', 'transcode', 'observed'])test(`received RTP -> authenticated live SRTP, SRTCP endpoint and cleanup (${mode})`,{timeout:25000},async()=>{
  const copy = mode !== 'transcode', observed = mode === 'observed';
  assertPrivateLoopback();const receiver=[await udp(),await udp()];const reservations=[await udp(),await udp()];
  const local={video:reservations[0].address().port,audio:reservations[1].address().port};
  await Promise.all(reservations.map(s=>new Promise<void>(r=>s.close(()=>r()))));
  const prepared:PrepareStreamRequest={sessionID:'received-live',sourceAddress:'127.0.0.1',targetAddress:'127.0.0.1',addressVersion:'ipv4',
    video:{port:receiver[0].address().port,srtpCryptoSuite:0,srtp_key:randomBytes(16),srtp_salt:randomBytes(14)},
    audio:{port:receiver[1].address().port,srtpCryptoSuite:0,srtp_key:randomBytes(16),srtp_salt:randomBytes(14)}};
  const selected:StartStreamRequest={sessionID:prepared.sessionID,type:'start' as StartStreamRequest['type'],
    video:{codec:0,profile:0,level:0,packetizationMode:0,width:320,height:180,fps:15,pt:99,ssrc:1,max_bit_rate:500,rtcp_interval:0.5,mtu:1200},
    audio:{codec:'OPUS' as StartStreamRequest['audio']['codec'],channel:1,bit_rate:0,sample_rate:24,packet_time:20,pt:110,ssrc:2,max_bit_rate:32,rtcp_interval:0.5,comfort_pt:13,comfortNoiseEnabled:false}};
  const description = parseRingAnswer('v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 opus/48000/1\r\n' +
    'm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\na=fmtp:96 packetization-mode=1\r\n');
  const media=new ReceivedMedia(observed ? {...description, requestKeyFrame(){}} : {video:{payloadType:96,...(copy?{source:{width:320,height:180,fps:15,profile:0,level:0,bitrateKbps:400,gopMs:1000}}:{})},
    audio:{codec:'opus',payloadType:111,channels:1},requestKeyFrame(){}});
  const packets:Buffer[][]=[[],[]];const rtcp:Buffer[][]=[[],[]];let failure:unknown;let done!:()=>void;
  const enough=new Promise<void>(resolve=>{done=resolve;});const startedAt=performance.now();let firstVideoMs:number|undefined;
  const crypto=receiver.map((socket,index)=>{
    const key=index===0?prepared.video:prepared.audio;const options={profile:ProtectionProfileAes128CmHmacSha1_80,
      keys:{localMasterKey:key.srtp_key,localMasterSalt:key.srtp_salt,remoteMasterKey:key.srtp_key,remoteMasterSalt:key.srtp_salt}};
    const rtp=new SrtpSession(options),control=new SrtcpSession(options);
    socket.on('message',bytes=>{try{
      if(bytes[1]>=192&&bytes[1]<=223){rtcp[index].push(control.decrypt(bytes));return;}
      const raw=rtp.decrypt(bytes);const p=RtpPacket.deSerialize(raw);assert.equal(p.header.payloadType,index===0?99:110);
      assert.equal(p.header.ssrc,index===0?12345:54321);packets[index].push(raw);
      if(index===0&&p.header.marker)firstVideoMs??=performance.now()-startedAt;
      if(packets[0].filter(raw=>RtpPacket.deSerialize(raw).header.marker).length>=30&&packets[1].length>=100)done();
    }catch(error){failure=error;done();}});return {control,options};
  });
  const dir=await mkdtemp(join(tmpdir(),'halo-received-live-'));let producer:Awaited<ReturnType<typeof syntheticRtpSource>>|undefined;
  let timer:ReturnType<typeof setTimeout>|undefined;
  try{
    producer=await syntheticRtpSource(media, 'opus', false, false, false, 'baseline', false, observed);
    if (observed) {
      assert.equal(media.options.video.source, undefined);
      const end = performance.now() + 3000;
      while (producer.packets[0].filter(p => p[1] & 128).length < 31) {
        assert.ok(performance.now() < end); await new Promise(resolve => setTimeout(resolve, 5));
      }
    }
    const metadataDeadline=performance.now()+1000;
    while(!producer.packets[0].some(raw=>RtpPacket.deSerialize(raw).header.marker)&&performance.now()<metadataDeadline)await new Promise(resolve=>setTimeout(resolve,10));
    assert.ok(producer.packets[0].some(raw=>RtpPacket.deSerialize(raw).header.marker),'copy admission has actual incoming codec parameters and a complete source access unit');
    if (observed) assert.deepEqual(media.observedVideoBounds, {width:320,height:180,profile:0,level:0,fps:15,bitrateKbps:300,gopMs:1000});
    const branch=await media.live({prepared,selected,local,ssrc:{video:12345,audio:54321},maximumDurationMs:18000},new AbortController().signal);
    assert.equal(branch.stats().videoMode,copy?'copy':'transcode','initial encoder mode is verified, not inferred from the test name');
    await Promise.race([enough,new Promise((_,reject)=>{timer=setTimeout(()=>reject(new Error('received-live-deadline')),7000);})]);
    if(failure)throw failure;
    if (!copy) assert.equal(branch.stats().videoReason, 'unproven-source-limits');
    if (observed) {
      assert.equal(branch.stats().videoReason, 'observed-bounds');
      const incoming = videoSlices(annexB(producer.packets[0]));
      const outgoing = videoSlices(annexB(packets[0]));
      assert.ok(outgoing.length >= 30);
      const at = incoming.findIndex(slice => slice.equals(outgoing[0]));
      assert.ok(at >= 0);
      for (let i = 0; i < outgoing.length; i++) assert.ok(incoming[at+i]?.equals(outgoing[i]), 'copy VCL matches exact compressed bytes');
    }
    assert.ok(rtcp[0].some(bytes=>bytes[1]===200));assert.ok(rtcp[1].some(bytes=>bytes[1]===200));
    // The stable relay consumes authenticated receiver feedback at exactly the advertised endpoint.
    const rr=Buffer.alloc(8);rr[0]=0x80;rr[1]=201;rr.writeUInt16BE(1,2);rr.writeUInt32BE(77,4);
    const beforeReports=branch.stats().relay!.receiverReports;
    const sealed=crypto[0].control.encrypt(rr);await new Promise<void>((resolve,reject)=>receiver[0].send(sealed,local.video,'127.0.0.1',e=>e?reject(e):resolve()));
    const until=async(check:()=>boolean)=>{const deadline=performance.now()+3000;while(!check()&&performance.now()<deadline)await new Promise(resolve=>setTimeout(resolve,10));assert.ok(check());};
    await until(()=>branch.stats().relay!.receiverReports>beforeReports);
    const transitions=[];
    for(const video of [{width:160,height:90,fps:10,max_bit_rate:100,rtcp_interval:0.5},{width:320,height:180,fps:15,max_bit_rate:500,rtcp_interval:0.5}]){
      const before=packets[0].filter(raw=>RtpPacket.deSerialize(raw).header.marker).length;
      const at=performance.now();
      await branch.reconfigure({sessionID:selected.sessionID,type:'reconfigure' as import('@homebridge/hap-nodejs').ReconfigureStreamRequest['type'],video}).catch(error=>{
        throw new Error(`${error instanceof Error?error.message:'live-reconfigure-failed'}:${JSON.stringify(branch.stats())}`);
      });
      if (observed) assert.equal(branch.stats().videoReason, video.width === 160 ? 'resize' : 'observed-bounds');
      transitions.push({reason:branch.stats().videoReason,width:video.width,height:video.height,completionMs:performance.now()-at});
      await until(()=>packets[0].filter(raw=>RtpPacket.deSerialize(raw).header.marker).length>=before+15);
    }
    assert.equal(branch.stats().relay!.generationSwitches,3);
    const liveStats=branch.stats();
    await branch.close();assert.equal(branch.proveClosed(),true);
    await new Promise(resolve=>setTimeout(resolve,30));const count=packets.map(p=>p.length);await new Promise(resolve=>setTimeout(resolve,100));assert.deepEqual(packets.map(p=>p.length),count);
    assert.deepEqual(await queued(local.video),[]);assert.deepEqual(await queued(local.audio),[]);
    for(const lane of packets)for(let at=1;at<lane.length;at++){const previous=RtpPacket.deSerialize(lane[at-1]),next=RtpPacket.deSerialize(lane[at]);
      assert.equal((next.header.sequenceNumber-previous.header.sequenceNumber)&65535,1,'single stable sequence across handover');}
    await writeFile(join(dir,'video.h264'),annexB(packets[0]));await writeFile(join(dir,'audio.ogg'),opusOgg(packets[1].map(p=>RtpPacket.deSerialize(p).payload)));
    await exec('/usr/bin/ffmpeg',['-v','error','-threads','1','-i',join(dir,'video.h264'),'-frames:v','10','-pix_fmt','yuv420p','-f','rawvideo',join(dir,'video.yuv')],{timeout:5000});
    await exec('/usr/bin/ffmpeg',['-v','error','-c:a','libopus','-i',join(dir,'audio.ogg'),'-ac','1','-ar','24000','-f','s16le',join(dir,'audio.pcm')],{timeout:5000});
    assert.equal((await readFile(join(dir,'video.yuv'))).length,10*320*180*3/2);
    const probed=JSON.parse((await exec('/usr/bin/ffprobe',['-v','error','-select_streams','v:0','-show_frames','-show_entries','frame=width,height','-of','json',join(dir,'video.h264')],{timeout:5000})).stdout);
    assert.ok(probed.frames.filter((f:{width:number;height:number})=>f.width===160&&f.height===90).length>=8);
    assert.ok(probed.frames.filter((f:{width:number;height:number})=>f.width===320&&f.height===180).length>=30);
    await exec('/usr/bin/ffmpeg',['-v','error','-xerror','-threads','1','-i',join(dir,'video.h264'),'-f','null','-'],{timeout:5000});
    const raw=await readFile(join(dir,'audio.pcm'));let sum=0,clipped=0;for(let at=0;at<raw.length;at+=2){const value=raw.readInt16LE(at);sum+=value**2;if(Math.abs(value)===32767)clipped++;}
    const rms=Math.sqrt(sum/(raw.length/2));assert.ok(rms>500);assert.equal(clipped,0);
    const audioSteps=packets[1].slice(1).map((p,at)=>(RtpPacket.deSerialize(p).header.timestamp-RtpPacket.deSerialize(packets[1][at]).header.timestamp)>>>0);
    const maximumAudioWireStep=selected.audio.sample_rate*1000/10;
    assert.ok(audioSteps.every(step=>step>0&&step<=maximumAudioWireStep),`audio timeline must stay positive and bounded to the same 100 ms through handovers: ${JSON.stringify({steps:audioSteps.filter(step=>step===0||step>maximumAudioWireStep),relay:liveStats.relay,transitions})}`);
    const videoTimes=packets[0].filter(p=>RtpPacket.deSerialize(p).header.marker).map(p=>RtpPacket.deSerialize(p).header.timestamp);
    const videoSteps=videoTimes.slice(1).map((t,at)=>(t-videoTimes[at])>>>0);assert.ok(videoSteps.every(step=>step>0&&step<=90000));
    await mkdir(new URL('../evidence/received-media/',import.meta.url),{recursive:true});
    await writeFile(new URL(`../evidence/received-media/live-${mode}.json`,import.meta.url),JSON.stringify({synthetic:true,mode:copy?'copy':'transcode',videoPackets:packets[0].length,
      audioPackets:packets[1].length,firstCompleteVideoFrameMs:firstVideoMs,audioRms:rms,audioClippedSamples:clipped,srtcpSenderReports:rtcp.map(p=>p.length),
      returnSrtcpDeliveredToAdvertisedPort:true,receiverReportInterpretation:true,stableReconfiguration:true,homeKitAudioWireClockHz:selected.audio.sample_rate*1000,transitions,liveStats,maxAudioStep:Math.max(...audioSteps),maxVideoStep:Math.max(...videoSteps),closed:branch.proveClosed()},null,2)+'\n');
  }finally{clearTimeout(timer);await media.close();await producer?.close();await Promise.all(receiver.map(s=>new Promise<void>(r=>s.close(()=>r()))));await rm(dir,{recursive:true,force:true});}
});

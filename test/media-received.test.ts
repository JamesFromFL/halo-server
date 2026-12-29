import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import {spawn,execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {mkdtemp,writeFile,readFile,rm,mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {ReceivedMedia,canCopyVideo} from '../src/media/received-media.ts';
import {FragmentedMp4Parser} from '../src/media/fmp4.ts';
import {H264ParameterCache} from '../src/media/h264-parameters.ts';
import type {CameraRecordingConfiguration} from '@homebridge/hap-nodejs';
import type {RecordingChunk} from '../src/homekit.ts';
import {syntheticRtpSource as source,annexB,videoSlices} from './media-fixture.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
const exec = promisify(execFile);
function configuration(): CameraRecordingConfiguration {
  return {prebufferLength: 4000, eventTriggerTypes: [1], mediaContainerConfiguration: {type: 0, fragmentLength: 1000},
    videoCodec: {type: 0, parameters: {profile: 0, level: 0, bitRate: 500, iFrameInterval: 1000}, resolution: [320,180,15]},
    audioCodec: {type: 0, audioChannels: 1, bitrateMode: 0, samplerate: 5, bitrate: 64}};
}


test('copy eligibility requires complete compatible source bounds',()=>{
  const target={width:1920,height:1080,fps:30,profile:0,level:2,bitrate:8000,gopMs:1000};
  assert.equal(canCopyVideo(undefined,target),false);
  const observed={width:1920,height:1080,fps:30,profile:0,level:1,bitrateKbps:7000,gopMs:1000};
  assert.equal(canCopyVideo(observed,target),true);
  assert.equal(canCopyVideo({...observed,bitrateKbps:9000},target),false);
  assert.equal(canCopyVideo({...observed,gopMs:2000},target),false);
});
test('a generated mid-FU snapshot or late P-frame cannot receive a guessed first copy timestamp', {timeout: 5000}, async () => {
  assertPrivateLoopback(); const headers = new H264ParameterCache(); let report: Buffer | undefined;
  const producer = await source({pushVideo(packet) {headers.pushRtp(packet);}, pushAudio() {}, pushVideoRtcp(packet) {report ??= Buffer.from(packet);}});
  await new Promise(resolve => setTimeout(resolve, 600)); await producer.close();
  assert.ok(report && headers.spropParameterSets);
  const packets = producer.packets[0], start = packets.findIndex(packet => (packet[12] & 31) === 28 && (packet[13] & 31) === 5 && !!(packet[13] & 128));
  assert.ok(start >= 0); const timestamp = packets[start].readUInt32BE(4);
  const partial = packets.slice(start + 1).filter(packet => packet.readUInt32BE(4) === timestamp);
  const pPacket = packets.find(packet => (packet[12] & 31) === 1 || (packet[12] & 31) === 28 && (packet[13] & 31) === 1); assert.ok(pPacket);
  const pFrame = packets.filter(packet => packet.readUInt32BE(4) === pPacket.readUInt32BE(4)); assert.ok(partial.length && pFrame.length);
  for (const input of [partial, pFrame]) {
    const media = new ReceivedMedia({video: {payloadType: 96, spropParameterSets: headers.spropParameterSets,
      source: {width: 320, height: 180, fps: 15, profile: 0, level: 0, bitrateKbps: 400, gopMs: 1000}},
      audio: {codec: 'opus', payloadType: 111, channels: 1}, requestKeyFrame() {}});
    try {
      media.pushVideoRtcp(report); for (const packet of input) media.pushVideo(packet);
      const branch = await media.recording({streamId: 1, configuration: configuration(), audioActive: false, signal: new AbortController().signal});
      assert.equal(branch.stats().videoMode, 'transcode', 'partial or non-IDR source must explicitly take the qualified encoder path');
      await branch.close(); assert.equal(branch.proveClosed(), true);
    } finally {await media.close();}
  }
});
test('bounded MP4 parser validates real audio and video-only fixtures across arbitrary chunks',async()=>{
  for(const audioActive of [true,false]){
    const parser=new FragmentedMp4Parser({audioActive});
    const data=await readFile(new URL(`../fixtures/media/${audioActive?'fragmented.mp4':'fragmented-video-only.mp4'}`,import.meta.url));
    const result=[];for(let at=0;at<data.length;at+=1999)result.push(...parser.feed(data.subarray(at,at+1999)));parser.end();
    assert.equal(result.length,5);assert.equal(result[0].kind,'init');
    for(const packet of result.slice(1)){assert.equal(packet.kind,'fragment');assert.equal(packet.tracks.length,audioActive?2:1);
      for(const track of packet.tracks)assert.ok('keyframe'in track&&track.keyframe);}
    assert.throws(()=>new FragmentedMp4Parser({audioActive:!audioActive}).feed(data.subarray(0,3000)),/invalid-fragmented-mp4/);
  }
});
test('parser rejects unbounded/truncated boxes and fabricated or empty final media',async()=>{
  for(const size of [0,7,0xffffffff]){const data=Buffer.alloc(8);data.writeUInt32BE(size);data.write('mdat',4);
    assert.throws(()=>new FragmentedMp4Parser({audioActive:false}).feed(data),/invalid-fragmented-mp4/);}
  const data=await readFile(new URL('../fixtures/media/fragmented-video-only.mp4',import.meta.url));
  const parser=new FragmentedMp4Parser({audioActive:false});parser.feed(data.subarray(0,data.length-1));assert.throws(()=>parser.end());
});
for(const variant of ['copy-opus','observed-hrd','unknown-headers','main-profile','high-profile','transcode-opus','video-only','pcmu','square-source','mono24k','stereo48k','long-gop-selection','fps-ceiling10','fps-ceiling30'] as const){
  test(`received RTP produces negotiated decodable real fragments: ${variant}`,{timeout:15000},async()=>{
    assertPrivateLoopback();const audioActive=variant!=='video-only'&&variant!=='unknown-headers';const codec=variant==='pcmu'?'pcmu':'opus';
    let keyframes=0;
    const sourceProfile=variant==='main-profile'?'main':variant==='high-profile'?'high':'baseline';
    const profileIndex=sourceProfile==='main'?1:sourceProfile==='high'?2:0;
    const media=new ReceivedMedia({video:{payloadType:96,...(['copy-opus','unknown-headers','main-profile','high-profile'].includes(variant)?{source:{width:320,height:180,fps:15,profile:profileIndex,level:0,bitrateKbps:400,gopMs:1000}}:{})},
      audio:{codec,payloadType:codec==='opus'?111:0,channels:1},requestKeyFrame(){keyframes++;}});
    const dir=await mkdtemp(join(tmpdir(),'halo-received-media-'));let producer:Awaited<ReturnType<typeof source>>|undefined;
    try{
      const selected = configuration();
      selected.videoCodec.parameters.profile=profileIndex;
      if(variant==='mono24k'){selected.audioCodec.samplerate=2;selected.audioCodec.bitrate=32;}
      if(variant==='stereo48k'){selected.audioCodec.audioChannels=2;selected.audioCodec.bitrate=96;}
      if(variant==='long-gop-selection')selected.videoCodec.parameters.iFrameInterval=4000;
      if(variant==='fps-ceiling10')selected.videoCodec.resolution[2]=10;
      if(variant==='fps-ceiling30')selected.videoCodec.resolution[2]=30;
      if(['copy-opus','main-profile','high-profile'].includes(variant)){
        producer=await source(media,codec,false,false,false,sourceProfile);
        const deadline=performance.now()+2000;
        while(!producer.packets[0].some(packet=>!!(packet[1]&128))){assert.ok(performance.now()<deadline);await new Promise(resolve=>setTimeout(resolve,5));}
      }
      if (variant === 'observed-hrd') {
        assert.equal(media.options.video.source, undefined);
        producer=await source(media,codec,false,false,false,'baseline',false,true);
        const deadline=performance.now()+3000;
        while(producer.packets[0].filter(packet=>packet[1]&128).length<31){assert.ok(performance.now()<deadline);await new Promise(resolve=>setTimeout(resolve,5));}
      }
      if(audioActive)producer??=await source(media,codec,variant==='square-source');
      const branch=await media.recording({streamId:1,configuration:selected,audioActive,signal:new AbortController().signal},8000);
      const chunks:RecordingChunk[]=[];const collecting=(async()=>{for await(const chunk of branch)chunks.push(chunk);})();void collecting.catch(()=>{});
      producer??=await source(media,codec,variant==='square-source');await new Promise(resolve=>setTimeout(resolve,3600));
      await branch.finish();await collecting;
      assert.equal(branch.proveClosed(),true);assert.equal(keyframes,1);assert.equal(chunks[0].kind,'init');
      assert.equal(chunks.filter(c=>c.isLast).length,1);assert.equal(chunks.at(-1)?.isLast,true);assert.ok(chunks.length>=3);
      assert.equal(branch.stats().videoMode,variant==='copy-opus'||variant==='observed-hrd'?'copy':'transcode');
      assert.equal(branch.stats().decoder,audioActive?codec==='opus'?'libopus':'pcm_mulaw':'disabled');
      const path=join(dir,'result.mp4');await writeFile(path,Buffer.concat(chunks.map(c=>c.data)));
      const {stdout}=await exec('/usr/bin/ffprobe',['-v','error','-count_frames','-show_streams','-of','json',path],{timeout:5000});
      const streams=JSON.parse(stdout).streams;assert.equal(streams.length,audioActive?2:1);
      const video=streams.find((s:any)=>s.codec_type==='video');assert.equal(video.width,320);assert.equal(video.height,180);assert.ok(Number(video.nb_read_frames)>=30);
      if(profileIndex)assert.equal(video.profile,profileIndex===1?'Main':'High');
      if(variant==='fps-ceiling30')assert.ok(Number(video.nb_read_frames)<=producer.packets[0].filter(packet=>!!(packet[1]&128)).length+1,
        'A higher receiver FPS ceiling must not manufacture duplicate source pictures.');
      if(variant==='fps-ceiling10')assert.ok(Number(video.nb_read_frames)<=producer.packets[0].filter(packet=>!!(packet[1]&128)).length*0.75,
        'A lower receiver FPS ceiling must drop enough source pictures to honor the negotiated rate.');
      if(audioActive){const audio=streams.find((s:any)=>s.codec_type==='audio');assert.equal(audio.codec_name,'aac');assert.equal(audio.profile,'LC');
        assert.equal(Number(audio.sample_rate),variant==='mono24k'?24000:48000);assert.equal(audio.channels,variant==='stereo48k'?2:1);}
      await exec('/usr/bin/ffmpeg',['-v','error','-threads','1','-i',path,'-f','null','-'],{timeout:5000});
      if(variant==='square-source'){
        const rawPath=join(dir,'aspect.yuv');await exec('/usr/bin/ffmpeg',['-v','error','-i',path,'-frames:v','1','-pix_fmt','yuv420p','-f','rawvideo',rawPath],{timeout:5000});
        const raw=await readFile(rawPath);for(let row=0;row<180;row++)for(const col of [0,30,65,255,290,319])assert.ok(Math.abs(raw[row*320+col]-16)<=2);
        assert.ok([...raw.subarray(90*320+100,90*320+220)].some(y=>y>32));
      }
      if(variant==='observed-hrd')assert.equal(branch.stats().videoReason,'observed-bounds');
      if(variant==='copy-opus'||variant==='observed-hrd'){
        const h264=join(dir,'copy.h264');await exec('/usr/bin/ffmpeg',['-v','error','-i',path,'-map','0:v','-c','copy','-bsf:v','h264_mp4toannexb','-f','h264',h264],{timeout:5000});
        const incoming=videoSlices(annexB(producer.packets[0])).map(n=>n.toString('hex'));const outgoing=videoSlices(await readFile(h264)).map(n=>n.toString('hex'));
        assert.ok(outgoing.length>=30);let position=0;for(const nal of outgoing){const found=incoming.indexOf(nal,position);assert.ok(found>=position,'copied VCL must be byte-identical and ordered');position=found+1;}
      }
      let audioRms:number|undefined;let audioToneSnrDb:number|undefined;
      if(audioActive){const pcm=join(dir,'audio.pcm');await exec('/usr/bin/ffmpeg',['-v','error','-i',path,'-vn','-ac','1','-ar','48000','-f','s16le',pcm],{timeout:5000});
        const raw=await readFile(pcm);let sum=0,clipped=0;for(let at=0;at<raw.length;at+=2){const value=raw.readInt16LE(at);sum+=value**2;if(Math.abs(value)===32767)clipped++;}
        audioRms=Math.sqrt(sum/(raw.length/2));assert.ok(audioRms>500);assert.equal(clipped,0);
        // Phase-fit known tone after trimming codec startup/tail. This measures tone distortion,
        // not environmental-audio fidelity or the unobservable source capture clock.
        const first=24000,last=raw.length/2-24000,n=last-first;let sine=0,cosine=0;
        for(let i=first;i<last;i++){const value=raw.readInt16LE(i*2),phase=2*Math.PI*523*i/48000;sine+=value*Math.sin(phase);cosine+=value*Math.cos(phase);}
        sine*=2/n;cosine*=2/n;let residual=0;for(let i=first;i<last;i++){const phase=2*Math.PI*523*i/48000;
          residual+=(raw.readInt16LE(i*2)-sine*Math.sin(phase)-cosine*Math.cos(phase))**2;}
        audioToneSnrDb=10*Math.log10((sine*sine+cosine*cosine)/2/(residual/n));assert.ok(audioToneSnrDb>25);}
      await mkdir(new URL('../evidence/received-media/',import.meta.url),{recursive:true});
      await writeFile(new URL(`../evidence/received-media/${variant}.json`,import.meta.url),JSON.stringify({synthetic:true,variant,stats:branch.stats(),chunks:chunks.length,
        frames:Number(video.nb_read_frames),sourceVideoFrames:producer.packets[0].filter(packet=>!!(packet[1]&128)).length,width:video.width,height:video.height,audioActive,audioRms,audioToneSnrDb,selectedRecordingConfiguration:selected,
        copiedVclBitExact:variant==='copy-opus'||variant==='observed-hrd',aspectRatioPreserved:variant==='square-source',sourceVideoPackets:producer.packets[0].length,sourceAudioPackets:producer.packets[1].length,closed:branch.proveClosed()},null,2)+'\n');
    }finally{await media.close();await producer?.close();await rm(dir,{recursive:true,force:true});}
  });
}

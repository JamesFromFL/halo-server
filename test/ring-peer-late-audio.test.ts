import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import type { CameraData } from 'ring-client-api';
import type { CameraRecordingConfiguration } from '@homebridge/hap-nodejs';
import { ReceivedMedia } from '../src/media/received-media.ts';
import { assertPrivateLoopback } from '../src/live-prototype.ts';
import { parseRingAnswer, waitForObservedAudio } from '../src/ring-peer.ts';
import { SafetyGate } from '../src/safety.ts';
import { launchCaptureProcess } from '../src/capture-process.ts';
import type { RecordingChunk } from '../src/homekit.ts';
import { syntheticRtpSource } from './media-fixture.ts';

const answer='v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111 0\r\na=rtpmap:111 opus/48000/2\r\na=rtpmap:0 PCMU/8000/1\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\na=fmtp:96 packetization-mode=1;profile-level-id=42e01f\r\n';
function configuration():CameraRecordingConfiguration{return{prebufferLength:4000,eventTriggerTypes:[1],mediaContainerConfiguration:{type:0,fragmentLength:1000},
  videoCodec:{type:0,parameters:{profile:0,level:0,bitRate:500,iFrameInterval:1000},resolution:[320,180,15]},
  audioCodec:{type:0,audioChannels:1,bitrateMode:0,samplerate:5,bitrate:64}};}

test('observed-audio gate is bounded, cancellable and cannot return a synthetic audio success',async()=>{
  await assert.rejects(waitForObservedAudio(new Promise(()=>{}),new AbortController().signal,15),/source-audio-unavailable/);
  const abort=new AbortController();const pending=waitForObservedAudio(new Promise(()=>{}),abort.signal);const rejected=assert.rejects(pending,/source-audio-cancelled/);
  abort.abort();await rejected;await waitForObservedAudio(Promise.resolve(),new AbortController().signal);
  await assert.rejects(waitForObservedAudio(Promise.resolve(),abort.signal),/source-audio-cancelled/);
});

test('video-first worker records without audio, then commits actual late PCMU instead of SDP-preferred Opus', {timeout:20000},async()=>{
  const directory=await mkdtemp(join(tmpdir(),'halo-late-source-audio-'));
  const gate=new SafetyGate({permit:{runId:'late_audio_fixture',cameraId:'123',expiresAtMs:performance.now()+18000,hardMaxSessionMs:15000,maxOpens:1,totalCaptureMs:15000}});
  const ticket=gate.beginOpen('123','diagnostic','synthetic');const abort=new AbortController();
  const child=launchCaptureProcess(gate,{runId:'late_audio_fixture',cameraId:'123',purpose:'diagnostic',ticket,signal:abort.signal},'synthetic');
  child.rpc.handle('stage',()=>{});
  let producer:Awaited<ReturnType<typeof syntheticRtpSource>>|undefined;
  const queue:Array<{kind:'video'|'audio'|'videoRtcp'|'audioRtcp';data:Buffer}>=[];let draining=false,closing=false,audioAllowed=false,latestAudio:Buffer|undefined,feedFailure=false;
  const feeds=new Set<Promise<void>>();
  const feed=(kind:'video'|'audio'|'videoRtcp'|'audioRtcp',data:Buffer)=>{
    if(closing)return;if(kind==='audio'&&!audioAllowed){latestAudio=Buffer.from(data);return;}
    if(queue.length>=256){feedFailure=true;return;}queue.push({kind,data:Buffer.from(data)});if(draining)return;draining=true;
    const task=(async()=>{while(queue.length&&!child.rpc.closed)await child.rpc.call('feed',queue.shift());})();feeds.add(task);
    void task.catch(()=>{if(!closing)feedFailure=true;}).finally(()=>{draining=false;feeds.delete(task);});
  };
  let phase='worker-open';
  try{
    await child.ready;
    const opened=await child.rpc.call<{audioReceived:boolean}>('open',{data:{id:123,kind:'stickup_cam',settings:{}} as unknown as CameraData,isDoorbot:false,syntheticAnswer:answer});
    assert.equal(opened.audioReceived,false);
    phase='video-only-open';await child.rpc.call('recordingOpen',{streamId:1,configuration:configuration(),audioActive:false});
    producer=await syntheticRtpSource({pushVideo:data=>feed('video',data),pushAudio:data=>feed('audio',data),
      pushVideoRtcp:data=>feed('videoRtcp',data),pushAudioRtcp:data=>feed('audioRtcp',data)},'pcmu');
    phase='video-only-receive';const first=await child.rpc.call<IteratorResult<RecordingChunk>>('recordingNext');assert.equal(first.value.kind,'init');
    const second=await child.rpc.call<IteratorResult<RecordingChunk>>('recordingNext');assert.equal(second.value.kind,'fragment');
    const silent=await child.rpc.call<any>('status');assert.equal(silent.source.audio.packets,0);assert.equal(silent.recording.decoder,'disabled');
    await child.rpc.call('recordingClose');
    phase='late-pcmu-open';let admitted=false;const audioRecording=child.rpc.call('recordingOpen',{streamId:2,configuration:configuration(),audioActive:true}).then(()=>{admitted=true;});
    await delay(30);assert.equal(admitted,false);assert.ok(latestAudio);
    audioAllowed=true;feed('audio',latestAudio!);await audioRecording;
    const selected=await child.rpc.call<any>('status');assert.equal(selected.sourceFormat.audio.codec,'pcmu');assert.equal(selected.sourceFormat.audio.payloadType,0);
    assert.equal(selected.recording.decoder,'pcm_mulaw');assert.ok(selected.source.audio.packets>0);
    phase='late-pcmu-receive';const chunks:RecordingChunk[]=[];
    for(let i=0;i<2;i++){const value=await child.rpc.call<IteratorResult<RecordingChunk>>('recordingNext');assert.equal(value.done,false);chunks.push(value.value);}
    phase='late-pcmu-finish';await child.rpc.call('fixtureFinishRecording',undefined,4000);
    while(!chunks.at(-1)?.isLast){const value=await child.rpc.call<IteratorResult<RecordingChunk>>('recordingNext');assert.equal(value.done,false);chunks.push(value.value);}
    const path=join(directory,'late-pcmu.mp4');await writeFile(path,Buffer.concat(chunks.map(c=>c.data)));
    const {stdout}=await promisify(execFile)('/usr/bin/ffprobe',['-v','error','-show_streams','-of','json',path],{timeout:5000});
    const streams=JSON.parse(stdout).streams;assert.equal(streams.length,2);assert.equal(streams[0].codec_name,'h264');assert.equal(streams[1].codec_name,'aac');
    await promisify(execFile)('/usr/bin/ffmpeg',['-v','error','-xerror','-threads','1','-i',path,'-f','null','-'],{timeout:5000});assert.equal(feedFailure,false);
  }catch(error){
    const status=await child.rpc.call('status').catch(()=>undefined);
    throw new Error(JSON.stringify({phase,status,error:error instanceof Error?error.message:'test-failed'}));
  }finally{
    closing=true;await producer?.close();await Promise.allSettled(feeds);await child.close();gate.finishOpen(ticket,true);await rm(directory,{recursive:true,force:true});
    assert.equal(child.proveClosed(),true);
  }
});


test('disabled microphone and no sender reports still deliver requested video-only media', {timeout: 10000}, async () => {
  assertPrivateLoopback();
  const description = parseRingAnswer(answer.replace('m=audio 9', 'm=audio 0'));
  const media = new ReceivedMedia({...description, requestKeyFrame() {}});
  const directory = await mkdtemp(join(tmpdir(), 'halo-disabled-mic-'));
  let producer: Awaited<ReturnType<typeof syntheticRtpSource>> | undefined;
  try {
    const request = {streamId: 1, configuration: configuration(), signal: new AbortController().signal};
    await assert.rejects(media.recording({...request, audioActive: true}), /source-audio-unavailable/);
    const video = await media.recording({...request, audioActive: false}, 6000);
    const packets: Buffer[] = [];
    const collect = (async () => {for await (const packet of video) packets.push(packet.data);})();
    void collect.catch(() => {});
    producer = await syntheticRtpSource({pushVideo: packet => media.pushVideo(packet), pushAudio() {}});
    await delay(2450);
    await video.finish(); await collect;
    assert.equal(video.stats().decoder, 'disabled'); assert.equal(video.stats().audioPackets, 0);
    assert.equal(video.stats().videoReason, 'missing-clock');
    assert.equal(video.proveClosed(), true);
    const path = join(directory, 'picture.mp4'); await writeFile(path, Buffer.concat(packets));
    const {stdout} = await promisify(execFile)('/usr/bin/ffprobe',
      ['-v', 'error', '-show_streams', '-count_frames', '-of', 'json', path], {timeout: 3000});
    const streams = JSON.parse(stdout).streams;
    assert.equal(streams.length, 1); assert.equal(streams[0].codec_name, 'h264');
    assert.ok(Number(streams[0].nb_read_frames) >= 20);
  } finally {
    await media.close(); await producer?.close(); await rm(directory, {recursive: true, force: true});
  }
});

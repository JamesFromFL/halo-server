import test from 'node:test';
import assert from 'node:assert/strict';
import {ReceivedMedia} from '../src/media/received-media.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import type {CameraRecordingConfiguration} from '@homebridge/hap-nodejs';
const config=():CameraRecordingConfiguration=>({prebufferLength:4000,eventTriggerTypes:[1],mediaContainerConfiguration:{type:0,fragmentLength:1000},
  videoCodec:{type:0,parameters:{profile:0,level:0,bitRate:1000,iFrameInterval:1000},resolution:[320,180,15]},
  audioCodec:{type:0,audioChannels:1,samplerate:5,bitrateMode:0,bitrate:64}});
function media(){return new ReceivedMedia({video:{payloadType:96},audio:{codec:'opus',payloadType:111,channels:1},maximumBranches:1,requestKeyFrame(){}});}
test('first observed audio format can be committed once before any audio consumer or packet', async () => {
  const m = media(), audio = {codec: 'pcmu' as const, payloadType: 0, channels: 1 as const};
  assert.throws(() => m.selectAudioFormat({...audio, channels: 2}), /invalid-source-audio-contract/);
  m.selectAudioFormat(audio); assert.deepEqual(m.options.audio, audio);
  assert.throws(() => m.selectAudioFormat(audio), /source-audio-format-locked/);
  const packet = Buffer.from([0x80, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0x55]); m.pushAudio(packet);
  await m.close(); assert.throws(() => m.selectAudioFormat(audio), /source-audio-format-locked/);
  const accepted = media(); packet[1] = 111; accepted.pushAudio(packet);
  assert.throws(() => accepted.selectAudioFormat(audio), /source-audio-format-locked/); await accepted.close();
});
test('late audio selection leaves an active video-only branch unchanged and is locked by audio setup', {timeout: 5000}, async () => {
  assertPrivateLoopback(); const m = media();
  const request = {streamId: 1, configuration: config(), signal: new AbortController().signal};
  const video = await m.recording({...request, audioActive: false});
  m.selectAudioFormat({codec: 'pcmu', payloadType: 0, channels: 1});
  assert.equal(video.stats().decoder, 'disabled'); await video.close(); await m.close();
  const audio = media(); const opening = audio.recording({...request, audioActive: true});
  assert.throws(() => audio.selectAudioFormat({codec: 'pcmu', payloadType: 0, channels: 1}), /source-audio-format-locked/);
  await assert.rejects(opening, /source-sender-clock-not-ready/); await audio.close(); assert.equal(audio.proveClosed(), true);
});
test('audio recordings reject absent/mismatched sender clocks and honor cancellation before any decoder starts', {timeout: 5000}, async () => {
  const m = media(), packet = Buffer.from([0x80, 96, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0x65]);
  m.pushVideo(packet); const audio = Buffer.from(packet); audio[1] = 111; audio.writeUInt32BE(3, 8); m.pushAudio(audio);
  const sr = Buffer.alloc(28); sr[0] = 0x80; sr[1] = 200; sr.writeUInt16BE(6, 2); sr.writeUInt32BE(999, 4);
  m.pushVideoRtcp(sr); m.pushAudioRtcp(sr);
  const before = performance.now();
  await assert.rejects(m.recording({streamId: 1, configuration: config(), audioActive: true, signal: new AbortController().signal}), /source-sender-clock-not-ready/);
  assert.ok(performance.now() - before < 1500);
  sr.writeUInt32BE(2, 4); m.pushVideoRtcp(sr); sr.writeUInt32BE(3, 4); m.pushAudioRtcp(sr);
  await assert.rejects(m.recording({streamId: 2, configuration: config(), audioActive: true, signal: new AbortController().signal}), /source-sender-clock-not-ready/,
    'matching SSRC with NTP0 is still not a usable source clock');
  const canceled = new AbortController(); const opening = m.recording({streamId: 2, configuration: config(), audioActive: true, signal: canceled.signal});
  canceled.abort(); await assert.rejects(opening, /media-branch-canceled/);
  await m.close(); assert.equal(m.proveClosed(), true);
});
test('pre-canceled recording and impossible H264 level are refused before branch creation',async()=>{
  const m=media();const abort=new AbortController();abort.abort();
  await assert.rejects(m.recording({streamId:1,configuration:config(),audioActive:false,signal:abort.signal}),/media-branch-denied/);
  const high=config();high.videoCodec.resolution=[1920,1080,30];
  await assert.rejects(m.recording({streamId:2,configuration:high,audioActive:false,signal:new AbortController().signal}),/selected-h264-level-exceeded/);
  await m.close();assert.equal(m.proveClosed(),true);
});
test('invalid RTP payload, padding, extension and packet size are rejected before fanout',async()=>{
  const m=media();const valid=Buffer.from([0x80,96,0,1,0,0,0,1,0,0,0,2,0x65]);
  m.pushVideo(valid);
  const type=Buffer.from(valid);type[1]=97;assert.throws(()=>m.pushVideo(type),/invalid-source-rtp/);
  const padding=Buffer.from(valid);padding[0]|=32;padding[12]=0;assert.throws(()=>m.pushVideo(padding),/invalid-source-rtp/);
  const extension=Buffer.from(valid);extension[0]|=16;assert.throws(()=>m.pushVideo(extension),/invalid-source-rtp/);
  assert.throws(()=>m.pushVideo(Buffer.alloc(65508)),/invalid-source-rtp/);await m.close();
});
test('source RTCP clock metadata accepts compound reports and rejects malformed boundaries', async () => {
  const m = media(), sr = Buffer.alloc(28), rr = Buffer.alloc(8);
  sr[0] = 0x80; sr[1] = 200; sr.writeUInt16BE(6, 2); sr.writeUInt32BE(7, 4);
  rr[0] = 0x80; rr[1] = 201; rr.writeUInt16BE(1, 2); rr.writeUInt32BE(9, 4);
  m.pushVideoRtcp(Buffer.concat([sr, rr])); m.pushAudioRtcp(sr);
  assert.throws(() => m.pushVideoRtcp(sr.subarray(0, 27)), /invalid-source-rtcp/);
  const short = Buffer.from(sr); short[0] |= 1; assert.throws(() => m.pushVideoRtcp(short), /invalid-source-rtcp/);
  const padding = Buffer.from(sr); padding[0] |= 32; padding[27] = 30;
  assert.throws(() => m.pushAudioRtcp(padding), /invalid-source-rtcp/);
  assert.throws(() => m.pushVideoRtcp(Buffer.alloc(65508)), /invalid-source-rtcp/);
  await m.close(); assert.equal(m.proveClosed(), true);
});
test('source SSRC swaps and large RTP clock jumps close existing branches instead of reusing stale clocks', {timeout: 5000}, async () => {
  assertPrivateLoopback();
  for (const change of ['ssrc', 'timestamp'] as const) {
    const m = media(), packet = Buffer.from([0x80, 96, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0x65]);
    const branch = await m.recording({streamId: 1, configuration: config(), audioActive: false, signal: new AbortController().signal});
    const rejected = assert.rejects(branch[Symbol.asyncIterator]().next(), /media-source-identity-changed/);
    m.pushVideo(packet);
    const changed = Buffer.from(packet); changed.writeUInt16BE(2, 2);
    if (change === 'ssrc') changed.writeUInt32BE(3, 8); else changed.writeUInt32BE(900002, 4);
    m.pushVideo(changed); await rejected; await branch.close();
    assert.equal(branch.proveClosed(), true); assert.equal(branch.stats().error, 'media-source-identity-changed');
    await m.close(); assert.equal(m.proveClosed(), true);
  }
});
test('abort reaps a waiting FFmpeg child and makes no final media', {timeout:5000},async()=>{
  assertPrivateLoopback();const m=media(),abort=new AbortController();
  const branch=await m.recording({streamId:1,configuration:config(),audioActive:false,signal:abort.signal});
  const iterator=branch[Symbol.asyncIterator](),next=iterator.next();
  abort.abort();await branch.close();assert.equal((await next).done,true);assert.equal(branch.proveClosed(),true);
  await m.close();assert.equal(m.proveClosed(),true);
});
test('normal end with no real input fails rather than inventing empty final media', {timeout:5000},async()=>{
  assertPrivateLoopback();const m=media();
  const branch=await m.recording({streamId:1,configuration:config(),audioActive:false,signal:new AbortController().signal});
  const next=branch[Symbol.asyncIterator]().next();const rejected=assert.rejects(next,/recording-/);
  await assert.rejects(branch.finish(),/recording-/);await rejected;assert.equal(branch.proveClosed(),true);await m.close();
});
test('branch capacity and single-consumer ownership remain bounded; iterator return closes source branch', {timeout:5000},async()=>{
  assertPrivateLoopback();const m=media();const request={streamId:1,configuration:config(),audioActive:false,signal:new AbortController().signal};
  const branch=await m.recording(request);await assert.rejects(m.recording({...request,streamId:2}),/media-branch-denied/);
  const iterator=branch[Symbol.asyncIterator]();assert.throws(()=>branch[Symbol.asyncIterator](),/recording-multiple-consumers/);
  await iterator.return?.();assert.equal(branch.proveClosed(),true);await m.close();assert.equal(m.proveClosed(),true);
});

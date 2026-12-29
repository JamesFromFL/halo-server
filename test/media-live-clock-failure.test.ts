import test from 'node:test';
import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import type {Socket} from 'node:dgram';
import {randomBytes} from 'node:crypto';
import {setTimeout as delay} from 'node:timers/promises';
import type {PrepareStreamRequest,StartStreamRequest} from '@homebridge/hap-nodejs';
import {ReceivedMedia} from '../src/media/received-media.ts';
import {assertPrivateLoopback} from '../src/live-prototype.ts';
import {syntheticRtpSource} from './media-fixture.ts';
async function udp():Promise<Socket>{const s=createSocket('udp4');await new Promise<void>((resolve,reject)=>{s.once('error',reject);s.bind(0,'127.0.0.1',resolve);});return s;}
async function close(s:Socket){await new Promise<void>(resolve=>{try{s.close(()=>resolve());}catch{resolve();}});}
async function until(check:()=>boolean,limit=5000){const end=performance.now()+limit;while(!check()){assert.ok(performance.now()<end,'bounded generated condition');await delay(5);}}
test('raw SR warnings do not close valid live output, but an actual RTP clock jump still retires that encoder without reopening',{timeout:15000},async()=>{
 assertPrivateLoopback();const receive={video:await udp(),audio:await udp()},reserve={video:await udp(),audio:await udp()};
 const local={video:reserve.video.address().port,audio:reserve.audio.address().port};await Promise.all(Object.values(reserve).map(close));
 const prepared:PrepareStreamRequest={sessionID:'actual-media-discontinuity',sourceAddress:'127.0.0.1',targetAddress:'127.0.0.1',addressVersion:'ipv4',
  video:{port:receive.video.address().port,srtpCryptoSuite:0,srtp_key:randomBytes(16),srtp_salt:randomBytes(14)},
  audio:{port:receive.audio.address().port,srtpCryptoSuite:0,srtp_key:randomBytes(16),srtp_salt:randomBytes(14)}};
 const selected:StartStreamRequest={sessionID:prepared.sessionID,type:'start' as StartStreamRequest['type'],
  video:{codec:0,profile:0,level:0,packetizationMode:0,width:320,height:180,fps:15,pt:99,ssrc:1,max_bit_rate:500,rtcp_interval:0.5,mtu:1200},
  audio:{codec:'OPUS' as StartStreamRequest['audio']['codec'],channel:1,bit_rate:0,sample_rate:24,packet_time:20,pt:110,ssrc:2,max_bit_rate:32,rtcp_interval:0.5,comfort_pt:13,comfortNoiseEnabled:false}};
 const media=new ReceivedMedia({video:{payloadType:96},audio:{codec:'opus',payloadType:111,channels:1},requestKeyFrame(){}});
 let producer:Awaited<ReturnType<typeof syntheticRtpSource>>|undefined,outputs=0,starts=0;
 const original=media.liveGeneration.bind(media);media.liveGeneration=(...args)=>{starts++;return original(...args);};
 receive.audio.on('message',()=>outputs++);receive.video.on('message',()=>outputs++);
 try{
  producer=await syntheticRtpSource(media);const live=await media.live({prepared,selected,local,ssrc:{video:12345,audio:54321},maximumDurationMs:10000},new AbortController().signal);
  await until(()=>outputs>=20);const before=outputs;
  const internal=media as unknown as {clocks:{audio:{data:Buffer}}};const report=Buffer.from(internal.clocks.audio.data);
  report.writeBigUInt64BE(report.readBigUInt64BE(8)-((251n*(1n<<32n))/1000n),8);
  // Reports arrive in separate event turns, as in the measured camera session.
  // A five-report synchronous burst would correctly exceed the independent
  // two-control-datagram input allowance; this test does not weaken that bound.
  for(let n=0;n<5;n++){media.pushAudioRtcp(report);await delay(20);}
  await until(()=>outputs>=before+10);assert.equal(live.stats().error,undefined);assert.ok(live.stats().liveSourceClock!.audio.largeResidualWarnings>0);
  const jump=Buffer.from(producer.packets[1].at(-1)!);jump.writeUInt32BE((jump.readUInt32BE(4)+11*48000)>>>0,4);media.pushAudio(jump);
  assert.equal(await live.failure,'media-source-identity-changed');await until(()=>live.proveClosed());
  await delay(20);const stopped=outputs;await delay(60);assert.equal(outputs,stopped);assert.equal(starts,1);
 }finally{await media.close();await producer?.close();await Promise.all(Object.values(receive).map(close));}
});

import assert from 'node:assert/strict';
import {createSocket} from 'node:dgram';
import {spawn} from 'node:child_process';
import type {ReceivedMedia} from '../src/media/received-media.ts';
import {RtpPacket} from 'werift-rtp';
import {opusOgg as originalOpusOgg} from '../scripts/analyze-source.ts';
export async function syntheticRtpSource(media: Pick<ReceivedMedia, 'pushVideo' | 'pushAudio'> & Partial<Pick<ReceivedMedia, 'pushVideoRtcp' | 'pushAudioRtcp'>>, audio: 'opus'|'pcmu' = 'opus', square = false, complexAudio = false, avMarkers = false, videoProfile: 'baseline'|'main'|'high' = 'baseline', nativeMarkers = false, signalHrd = false) {
  const sockets = [createSocket('udp4'),createSocket('udp4')]; const packets:Buffer[][]=[[],[]];
  await Promise.all(sockets.map(socket=>new Promise<void>((resolve,reject)=>{socket.once('error',reject);socket.bind(0,'127.0.0.1',resolve);} )));
  sockets.forEach((socket,index)=>socket.on('message',bytes=>{
    if(bytes[1]>=192&&bytes[1]<=223){if(index===0)media.pushVideoRtcp?.(bytes);else media.pushAudioRtcp?.(bytes);return;}
    packets[index].push(Buffer.from(bytes)); if(index===0)media.pushVideo(bytes);else media.pushAudio(bytes);
  }));
  // Keep the common picture/sound marker after the first IDR a late join may
  // receive. The transcoder is allowed to discard that first decoded picture.
  const markerWindow = 'between(t,3.4,3.52)';
  // Native 1080p motion and detail plus flashes and sound impulses throughout
  // the clip. A quiet (roughly -47 dBFS RMS) continuous tone exposes gating.
  const nativeWindow = 'between(mod(t,4),1,1.2)';
  const nativeVideo = 'testsrc2=s=1920x1080:r=15,drawbox=x=832:y=476:w=48:h=48:color=black:t=fill,' +
    `drawbox=x=832:y=476:w=48:h=48:color=white:t=fill:enable='${nativeWindow}'`;
  const nativeAudio = `aevalsrc='0.006*sin(2*PI*173*t)+if(${nativeWindow},0.35*sin(2*PI*997*t),0)':s=48000`;
  const child=spawn('/usr/bin/ffmpeg',['-hide_banner','-loglevel','error','-nostdin',
    '-re','-readrate_initial_burst',nativeMarkers?'0.001':'0','-f','lavfi','-i',nativeMarkers ? nativeVideo : avMarkers
      ? `color=c=black:s=320x180:r=15,drawbox=x=0:y=0:w=iw:h=ih:color=white:t=fill:enable='${markerWindow}'`
      : `testsrc2=size=${square?'320x320':'320x180'}:rate=15`,'-re','-readrate_initial_burst',nativeMarkers?'0.001':'0','-f','lavfi','-i',nativeMarkers ? nativeAudio : avMarkers
      ? `aevalsrc='if(${markerWindow},0.35*sin(2*PI*997*t),0)':s=48000`
      : complexAudio
      ? 'aevalsrc=0.12*sin(2*PI*(220*t+8*t*t))+0.035*sin(2*PI*1103*t)+0.006*sin(2*PI*83*t):s=48000'
      : `sine=frequency=523:sample_rate=${audio==='opus'?48000:8000}`,
    '-map','0:v','-c:v','libx264','-threads','1','-profile:v',videoProfile,'-level:v',nativeMarkers?'4.0':'3.1','-preset','ultrafast','-tune','zerolatency',
    ...(signalHrd ? ['-x264-params', 'nal-hrd=vbr'] : []),
    ...(videoProfile!=='baseline'?['-coder:v','1']:[]),...(videoProfile==='high'?['-8x8dct','1']:[]),
    '-pix_fmt','yuv420p','-bf','0','-g',nativeMarkers?'60':'15','-sc_threshold','0','-b:v',nativeMarkers?'2000k':'300k','-maxrate',nativeMarkers?'2000k':'300k','-bufsize',nativeMarkers?'4000k':'600k','-payload_type','96','-f','rtp',
    `rtp://127.0.0.1:${sockets[0].address().port}?rtcpport=${sockets[0].address().port}&localrtcpport=0&pkt_size=1100`,
    '-map','1:a','-c:a',audio==='opus'?'libopus':'pcm_mulaw','-ac','1','-ar',audio==='opus'?'48000':'8000',
    ...(audio==='opus'?['-application','audio','-frame_duration','20','-b:a','32k']:[]),'-payload_type',audio==='opus'?'111':'0','-f','rtp',
    `rtp://127.0.0.1:${sockets[1].address().port}?rtcpport=${sockets[1].address().port}&localrtcpport=0&pkt_size=1100`],{stdio:['ignore','ignore','pipe']});
  let stderr='';child.stderr.on('data',bytes=>{stderr+=bytes;});
  const exited=new Promise<void>(resolve=>child.once('close',()=>resolve()));
  await new Promise<void>((resolve,reject)=>{child.once('spawn',resolve);child.once('error',reject);});
  return {packets,async close(){child.kill('SIGKILL');await exited;await Promise.all(sockets.map(s=>new Promise<void>(r=>s.close(()=>r()))));assert.equal(stderr,'');}};
}
export function annexB(packets:Buffer[]):Buffer {
  const result:Buffer[]=[];let fragmented:Buffer[]|undefined;
  const prefix=Buffer.from([0,0,0,1]);
  for(const bytes of packets){const p=RtpPacket.deSerialize(bytes).payload;const type=p[0]&31;
    if(type>=1&&type<=23)result.push(prefix,p);
    else if(type===24){for(let at=1;at+2<=p.length;){const size=p.readUInt16BE(at);at+=2;assert.ok(size>0&&at+size<=p.length);result.push(prefix,p.subarray(at,at+size));at+=size;}}
    else if(type===28){if(p[1]&128)fragmented=[Buffer.from([(p[0]&224)|(p[1]&31)])];if(fragmented)fragmented.push(p.subarray(2));if(p[1]&64&&fragmented){result.push(prefix,Buffer.concat(fragmented));fragmented=undefined;}}
  }
  return Buffer.concat(result);
}
export function opusOgg(packets:Buffer[]) {
  // Share the tested source analyzer's TOC-aware packet duration and Ogg lacing.
  // Original RTP does not supply Opus pre-skip, so it remains explicitly zero;
  // no missing samples or encoded payloads are inserted by reconstruction.
  return originalOpusOgg(packets,1);
}

export function videoSlices(data:Buffer):Buffer[] {
  const positions:{start:number;payload:number}[]=[];
  for(let at=0;at<data.length-3;at++){
    if(data[at]!==0||data[at+1]!==0)continue;
    const prefix=data[at+2]===1?3:data[at+2]===0&&data[at+3]===1?4:0;
    if(prefix){positions.push({start:at,payload:at+prefix});at+=prefix-1;}
  }
  return positions.map((p,i)=>data.subarray(p.payload,positions[i+1]?.start??data.length)).filter(n=>[1,5].includes(n[0]&31));
}

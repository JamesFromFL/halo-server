import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {FragmentedMp4Parser} from '../src/media/fmp4.ts';
interface Box {start:number;payload:number;end:number;type:string}
function children(data:Buffer,start=0,end=data.length):Box[]{const result:Box[]=[];for(let at=start;at<end;){const n=data.readUInt32BE(at),header=n===1?16:8,size=n===1?Number(data.readBigUInt64BE(at+8)):n;assert.ok(size>=header&&at+size<=end);result.push({start:at,payload:at+header,end:at+size,type:data.toString('ascii',at+4,at+8)});at+=size;}return result;}
const child=(data:Buffer,parent:Box,type:string)=>children(data,parent.payload,parent.end).find(b=>b.type===type)!;
function parse(data:Buffer){const p=new FragmentedMp4Parser({audioActive:false});for(let at=0;at<data.length;at+=7777)p.feed(data.subarray(at,at+7777));p.end();}
async function fixture(){const data=await readFile(new URL('../fixtures/media/fragmented-video-only.mp4',import.meta.url));const root=children(data);return{data,root,fragments:root.filter(b=>b.type==='moof')};}
for(const mutation of ['sequence','time-backwards','sample-offset','sample-size','sample-duration','false-keyframe','missing-track','absolute-offset','duplicate-init'] as const){
  test(`fMP4 parser rejects ${mutation}`,async()=>{
    const f=await fixture(),data=Buffer.from(f.data),moof=f.fragments[mutation==='time-backwards'?1:0];
    const traf=child(data,moof,'traf'),tfhd=child(data,traf,'tfhd'),trun=child(data,traf,'trun');
    if(mutation==='sequence')data.writeUInt32BE(7,child(data,moof,'mfhd').payload+4);
    if(mutation==='time-backwards'){const tfdt=child(data,traf,'tfdt');data.fill(0,tfdt.payload+4,tfdt.end);}
    if(mutation==='sample-offset')data.writeInt32BE(0,trun.payload+8);
    if(mutation==='sample-size'){
      const flags=data.readUInt32BE(trun.payload)&0xffffff;assert.ok(flags&0x200);const at=trun.payload+8+(flags&1?4:0)+(flags&4?4:0)+(flags&0x100?4:0);data.writeUInt32BE(0xffffffff,at);
    }
    if(mutation==='sample-duration'){
      const flags=data.readUInt32BE(tfhd.payload)&0xffffff;assert.ok(flags&8);data.writeUInt32BE(0,tfhd.payload+8+(flags&2?4:0));
    }
    if(mutation==='false-keyframe'){
      const mdat=f.root.find(b=>b.type==='mdat')!;let at=mdat.payload;let changed=0;
      while(at<mdat.end){const size=data.readUInt32BE(at);at+=4;if((data[at]&31)===5){data[at]=(data[at]&224)|1;changed++;}at+=size;}assert.ok(changed>0);
    }
    if(mutation==='missing-track')data.writeUInt32BE(999,tfhd.payload+4);
    if(mutation==='absolute-offset')data.writeUInt32BE(data.readUInt32BE(tfhd.payload)|1,tfhd.payload);
    if(mutation==='duplicate-init'){const end=f.root.find(b=>b.type==='moov')!.end;assert.throws(()=>parse(Buffer.concat([data.subarray(0,end),data])),/invalid-fragmented-mp4/);return;}
    assert.throws(()=>parse(data),/invalid-fragmented-mp4/);
  });
}
test('valid track decode times and media durations are monotonic and positive',async()=>{
  const{data}=await fixture();const parser=new FragmentedMp4Parser({audioActive:false});const packets=parser.feed(data);parser.end();let end=0;
  for(const p of packets){if(p.kind==='init')continue;const video=p.tracks[0];assert.equal(video.kind,'video');assert.ok(video.keyframe);assert.ok(video.duration>0);assert.equal(video.decodeTime,end);end=video.decodeTime+video.duration;}
});
test('output is checked against the actual selected video and audio configuration', async () => {
  const data = await readFile(new URL('../fixtures/media/fragmented.mp4', import.meta.url));
  const expected = {video: {width: 1280, height: 720, profile: 0, level: 0, fps: 30, fragmentLengthMs: 1000},
    audio: {sampleRate: 48000, channels: 1}};
  const parser = new FragmentedMp4Parser({audioActive: true, expected});
  const packets = parser.feed(data); parser.end();
  const init = packets[0]; assert.equal(init.kind, 'init');
  if (init.kind !== 'init') throw new Error('missing-init');
  assert.equal(init.tracks.find(track => track.kind === 'audio')?.audioObjectType, 2);
  for (const change of [
    {video: {...expected.video, width: 640}}, {video: {...expected.video, profile: 1}},
    {video: {...expected.video, fps: 15}}, {video: {...expected.video, fragmentLengthMs: 500}},
    {audio: {sampleRate: 24000, channels: 1}}, {audio: {sampleRate: 48000, channels: 2}},
  ]) assert.throws(() => new FragmentedMp4Parser({audioActive: true, expected: {...expected, ...change}}).feed(data), /invalid-fragmented-mp4/);
});

test('combined init and fragment boxes fit a serialized recordingNext response', async () => {
  const {serialize} = await import('node:v8');
  const {MAX_FRAME} = await import('../src/worker-rpc.ts');
  const {MAX_RECORDING_CHUNK} = await import('../src/media/capabilities.ts');
  const response = {id: Number.MAX_SAFE_INTEGER, body: {done: false, value: {
    kind: 'fragment', isLast: false, data: Buffer.alloc(MAX_RECORDING_CHUNK)}}};
  assert.ok(serialize(response).length <= MAX_FRAME);
  const {data, root} = await fixture();
  for (const type of ['moov', 'mdat']) {
    const index = root.findIndex(box => box.type === type);
    const prefix = data.subarray(0, root[index].start);
    const header = Buffer.from(data.subarray(root[index].start, root[index].start + 8));
    for (const excess of [0, 1]) {
      const parser = new FragmentedMp4Parser({audioActive: false});
      parser.feed(prefix);
      header.writeUInt32BE(MAX_RECORDING_CHUNK - (root[index-1].end - root[index-1].start) + excess);
      if (excess) assert.throws(() => parser.feed(header), /chunk-budget/);
      else assert.deepEqual(parser.feed(header), []);
    }
  }
});

import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn, execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';
import { sampleOwnedProcessTree, parseResourceStat, parseResourceChildren } from '../src/process-resources.ts';

const exec = promisify(execFile);
function stat(comm: string, values: Partial<Record<number, string>> = {}) {
  const fields = Array.from({length: 22}, () => '0');
  Object.assign(fields, {0: 'R', 1: '12', 11: '1234', 12: '56', 19: '987654321', 21: '512'}, values);
  return `42 (${comm}) ${fields.join(' ')}\n`;
}

test('proc parser retains only stable identity and actual own-process counters', () => {
  const parsed = parseResourceStat(stat('private ) name ( not disclosed'));
  assert.deepEqual(parsed, {pid: 42, parentPid: 12, userTicks: '1234', systemTicks: '56', startTimeTicks: '987654321', rssPages: '512'});
  assert.doesNotMatch(JSON.stringify(parsed), /private|disclosed/);
  for (const data of ['', '42 no fields', stat('fixture', {11: '-1'}), stat('fixture', {19: 'abc'}), stat('fixture', {21: 'x'})])
    assert.throws(() => parseResourceStat(data), /invalid-proc-stat/);
});

test('child-list parsing detects bounded capacity and rejects malformed identities', () => {
  assert.deepEqual(parseResourceChildren(''), {pids: [], limited: false});
  assert.deepEqual(parseResourceChildren(' 1 2 2 3 '), {pids: [1, 2, 3], limited: false});
  const many = parseResourceChildren(Array.from({length: 100}, (_, index) => index + 1).join(' '));
  assert.equal(many.pids.length, 32); assert.equal(many.limited, true);
  for (const bad of ['0', '-2', '12 secret', 'NaN', '999999999999999999999']) assert.throws(() => parseResourceChildren(bad));
});

test('sampler reports process/depth limits, disappearing procfs and unavailable units as incomplete', {timeout: 10000}, async () => {
  const modulePath = fileURLToPath(new URL('../src/process-resources.ts', import.meta.url));
  // Each failure model is isolated in a generated subprocess. Production has no
  // dependency-injection or arbitrary-PID input; only this test replaces procfs.
  const code = `
    import fs from 'node:fs/promises';
    import cp from 'node:child_process';
    import {syncBuiltinESMExports} from 'node:module';
    const mode=process.argv[1],root=process.pid,originalOpen=fs.open,originalLink=fs.readlink;
    if(mode==='unsupported')Object.defineProperty(process,'platform',{value:'darwin'});
    if(mode==='units')cp.execFile=(...args)=>{queueMicrotask(()=>args.at(-1)(new Error('generated-unavailable')));return{};};
    fs.open=async(path,...args)=>{
      if(!String(path).startsWith('/proc/'))return originalOpen(path,...args);
      if(mode==='disappear')throw Object.assign(new Error('generated-disappearance'),{code:'ENOENT'});
      const pid=Number(String(path).split('/')[2]);let value='';
      if(String(path).endsWith('/children')){
        if(mode==='wide'&&pid===root)value=Array.from({length:40},(_,at)=>root+1000+at).join(' ');
        if(mode==='deep'&&pid<root+9)value=String(pid+1);
      }else{
        const fields=Array(22).fill('0');Object.assign(fields,{0:'R',1:String(pid===root?1:mode==='deep'?pid-1:root),11:'10',12:'5',19:String(pid+90000),21:'16'});
        value=String(pid)+' (generated-secret-comm) '+fields.join(' ');
      }
      const data=Buffer.from(value);let at=0;return{
        read:async(buffer,offset,length)=>{const bytesRead=Math.min(length,data.length-at);data.copy(buffer,offset,at,at+bytesRead);at+=bytesRead;return{bytesRead};},close:async()=>{}
      };
    };
    fs.readlink=async(path,...args)=>String(path).startsWith('/proc/')?'/usr/bin/node':originalLink(path,...args);
    syncBuiltinESMExports();
    const {sampleOwnedProcessTree}=await import(${JSON.stringify(modulePath)});
    process.stdout.write(JSON.stringify(await sampleOwnedProcessTree()));
  `;
  const reports: Record<string, Awaited<ReturnType<typeof sampleOwnedProcessTree>>> = {};
  for (const mode of ['wide', 'deep', 'disappear', 'units', 'unsupported']) {
    const output = await exec(process.execPath, ['--input-type=module', '-e', code, mode], {timeout: 3000, maxBuffer: 128 * 1024, env: {}});
    assert.equal(output.stderr, ''); reports[mode] = JSON.parse(output.stdout);
    assert.equal(reports[mode].complete, false); assert.doesNotMatch(output.stdout, /generated-secret-comm/);
  }
  assert.ok(reports.wide.incompleteReasons.includes('process-budget')); assert.equal(reports.wide.processes.length, 32);
  assert.ok(reports.deep.incompleteReasons.includes('depth-budget')); assert.equal(reports.deep.processes.length, 7);
  assert.ok(reports.disappear.incompleteReasons.includes('process-disappeared')); assert.equal(reports.disappear.totals, undefined);
  assert.equal(reports.units.clockTicksPerSecond, undefined); assert.equal(reports.units.pageSizeBytes, undefined);
  assert.ok(reports.units.incompleteReasons.includes('clock-tick-rate-unavailable'));
  assert.equal(reports.units.totals!.userSeconds, undefined); assert.equal(reports.units.totals!.summedRssBytes, undefined);
  assert.deepEqual(reports.unsupported.incompleteReasons, ['unsupported-platform']); assert.equal(reports.unsupported.totals, undefined);
});

test('fixed-root sampler includes generated Node CPU/RSS and FFmpeg grandchild without argument leakage', {timeout: 15000}, async t => {
  const sentinel = 'HALO_RESOURCE_PRIVATE_SENTINEL_91723';
  const code = `
    const {spawn}=await import('node:child_process');
    process.title='HALO_PRIVATE_COMM_SENTINEL';
    const engine=spawn('/usr/bin/ffmpeg',['-hide_banner','-loglevel','error','-nostats','-re','-f','lavfi','-i','testsrc2=size=160x90:rate=15','-f','null','-'],{stdio:['pipe','ignore','ignore'],env:{}});
    engine.stdin.on('error',()=>{});
    globalThis.memoryFixture=Buffer.alloc(24*1024*1024,0x5a);
    const before=process.cpuUsage();
    while(true){const used=process.cpuUsage(before);if(used.user+used.system>=150000)break;for(let at=0;at<10000;at++)Math.sqrt(at);}
    await new Promise(resolve=>setTimeout(resolve,150));
    process.stdout.write(JSON.stringify({ready:true,enginePid:engine.pid})+'\\n');
    process.stdin.resume();
    process.stdin.on('end',()=>{engine.stdin.end('q\\n');engine.once('close',()=>process.exit(0));setTimeout(()=>process.exit(2),2500);});
  `;
  const child = spawn(process.execPath, ['--input-type=module', '-e', code, sentinel],
    {stdio: ['pipe', 'pipe', 'ignore'], env: {HALO_RESOURCE_SENTINEL: sentinel}});
  const exited = once(child, 'close');
  try {
    let text = '';
    const ready = await new Promise<{ready: true; enginePid: number}>((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('generated-resource-child-not-ready')), 6000);
      child.once('error', reject);
      child.stdout.on('data', data => {
        text += data.toString();
        if (text.includes('\n')) { clearTimeout(timeout); try { resolve(JSON.parse(text.trim())); } catch { reject(new Error('invalid-generated-ready')); } }
      });
    });
    const [expectedTick, expectedPage] = await Promise.all(['CLK_TCK', 'PAGESIZE'].map(name =>
      exec('/usr/bin/getconf', [name], {timeout: 500, env: {}, maxBuffer: 64})));
    const sample = await sampleOwnedProcessTree();
    assert.equal(sample.rootPid, process.pid); assert.equal(sample.complete, true, JSON.stringify(sample.incompleteReasons));
    assert.equal(sample.clockTicksPerSecond, Number(expectedTick.stdout.trim()));
    assert.equal(sample.pageSizeBytes, Number(expectedPage.stdout.trim()));
    assert.equal(sample.maximumProcesses, 32); assert.equal(sample.maximumDepth, 6);
    const node = sample.processes.find(item => item.pid === child.pid), ffmpeg = sample.processes.find(item => item.pid === ready.enginePid);
    assert.ok(node); assert.equal(node.executable, 'node'); assert.equal(node.parentPid, process.pid);
    assert.ok(node.userSeconds! + node.systemSeconds! >= .1); assert.ok(node.rssBytes! >= 24 * 1024 * 1024);
    assert.equal(node.userSeconds, Number(node.userTicks) / sample.clockTicksPerSecond!);
    assert.equal(node.systemSeconds, Number(node.systemTicks) / sample.clockTicksPerSecond!);
    assert.ok(ffmpeg); assert.equal(ffmpeg.executable, 'ffmpeg'); assert.equal(ffmpeg.parentPid, child.pid);
    assert.ok(ffmpeg.rssBytes! > 0); assert.ok(ffmpeg.userSeconds! + ffmpeg.systemSeconds! > 0);
    assert.ok(sample.totals!.summedRssBytes! >= node.rssBytes! + ffmpeg.rssBytes!);
    assert.match(sample.interpretation, /shared pages repeatedly/); assert.match(sample.interpretation, /not instantaneous CPU percent/);
    const serialized = JSON.stringify(sample); assert.doesNotMatch(serialized, new RegExp(sentinel));
    assert.doesNotMatch(serialized, /HALO_PRIVATE_COMM|node-v24|testsrc2|memoryFixture/);
    assert.ok(sample.processes.every(item => ['node', 'ffmpeg', 'other'].includes(item.executable)));
    t.diagnostic(`Generated resource sample: ${sample.processes.length} processes, CLK_TCK=${sample.clockTicksPerSecond}, Node CPU=${(node.userSeconds! + node.systemSeconds!).toFixed(2)}s, Node RSS=${node.rssBytes}, FFmpeg RSS=${ffmpeg.rssBytes}. Summed RSS is not unique RAM.`);
  } finally {
    child.stdin.end();
    const outcome = await exited;
    assert.equal(outcome[0], 0, 'generated process tree closes through its own stdin lifecycle');
  }
});

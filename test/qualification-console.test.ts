import test from 'node:test';
import assert from 'node:assert/strict';
import { startQualificationConsole } from '../src/qualification-console.ts';

test('private operator console never arms on reads and rejects cross-origin, oversized and unknown writes', async () => {
  const calls: string[] = [];
  const ui = await startQualificationConsole({ cameraName: '<Private camera>', pairingPin: 'synthetic-pin',
    allowedPhases: ['live'], status: () => ({ armed: false }), command: async command => { calls.push(command); } });
  const url = new URL(ui.url);
  try {
    const page = await fetch(url); assert.equal(page.status, 200); assert.equal(page.headers.get('cache-control'), 'no-store');
    const body = await page.text(); assert.match(body, /&lt;Private camera&gt;/); assert.match(body, /synthetic-pin/); assert.deepEqual(calls, []);
    assert.match(body, /value="live"/);
    assert.doesNotMatch(body, /value="(?:motion|combined)"/);
    const write = (body: string, origin = url.origin) => fetch(url, { method: 'POST', redirect: 'manual', headers: { Origin: origin, 'Content-Type': 'application/x-www-form-urlencoded' }, body });
    assert.equal((await write('command=live', 'https://hostile.invalid')).status, 403);
    assert.equal((await write('command=live&command=motion')).status, 400);
    assert.equal((await write('command=unknown')).status, 400);
    assert.equal((await write('command=motion')).status, 403);
    assert.equal((await write('command=combined')).status, 403);
    assert.equal((await write(`command=${'x'.repeat(70)}`)).status, 413);
    assert.equal((await fetch(new URL('/qualification/incorrect/', url))).status, 404);
    assert.deepEqual(calls, []);
    assert.equal((await write('command=live')).status, 303); assert.deepEqual(calls, ['live']);
    assert.equal((await write('command=stop')).status, 303); assert.deepEqual(calls, ['live', 'stop']);
    await fetch(url); assert.deepEqual(calls, ['live', 'stop']);
  } finally { await ui.close(); }
});

test('denied arm redirects to inert status and keeps Stop available through a status failure',async()=>{
  const calls:string[]=[];
  const ui=await startQualificationConsole({cameraName:'fixture',pairingPin:'synthetic',allowedPhases:['motion'],
    status(){throw new Error('PRIVATE');},async command(value){
      calls.push(value);
      if(value!=='stop')throw new Error('PRIVATE');
    }});
  const url=new URL(ui.url);
  const post=(value:string)=>fetch(url,{method:'POST',redirect:'manual',
    headers:{Origin:url.origin,'Content-Type':'application/x-www-form-urlencoded'},body:'command='+value});
  try {
    const denied=await post('motion');
    assert.equal(denied.status,303);assert.equal(denied.headers.get('location'),url.pathname);
    for(let n=0;n<2;n++) {
      const html=await (await fetch(url)).text();
      assert.match(html,/Command denied/);assert.match(html,/Status unavailable/);
      assert.match(html,/value="stop">STOP ENTIRE TEST/);
      assert.doesNotMatch(html,/PRIVATE|value="live"|value="combined"/);
    }
    assert.deepEqual(calls,['motion']);
    assert.equal((await post('stop')).status,303);
    assert.deepEqual(calls,['motion','stop']);
  } finally { await ui.close(); }
});

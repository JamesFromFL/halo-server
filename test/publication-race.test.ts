import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import { HomeKitCamera } from '../src/homekit.ts';
import { accountExitEvidence, retireHomeKitPublication } from '../src/run-one-camera.ts';

function deferred<T>() {let resolve!: (value:T)=>void,reject!:(error:Error)=>void;const promise=new Promise<T>((yes,no)=>{resolve=yes;reject=no;});return{promise,resolve,reject};}

test('account closure evidence preserves the worker exit category without copying private guard data', () => {
  const exit = { reason: 'worker-exit', code: 21, signal: null, workerPid: 124,
    exitObserved: true, groupIdle: true, deadlineNs: '4000000000' };
  assert.deepEqual(accountExitEvidence(exit), {
    reason: 'worker-exit', code: 21, signal: null, exitObserved: true, groupIdle: true,
  });
  assert.deepEqual(accountExitEvidence({ ...exit, reason: 'unexpected detail', code: -1, signal: 'unexpected detail' }), {
    reason: 'unknown', code: null, signal: 'unknown', exitObserved: true, groupIdle: true,
  });
  assert.equal(accountExitEvidence(undefined), undefined);
});

test('shutdown closes camera immediately and waits for late publication retirement before closure proof', async()=>{
  const pending=deferred<{close():Promise<void>}>(),closing=deferred<void>();let cameraClosed=0,publicationClosed=0,finished=false;
  const stop=retireHomeKitPublication(pending.promise,{async close(){cameraClosed++;}},500).then(()=>{finished=true;});
  await delay(0);assert.equal(cameraClosed,1);assert.equal(finished,false);
  pending.resolve({async close(){publicationClosed++;await closing.promise;}});await delay(0);
  assert.equal(publicationClosed,1);assert.equal(finished,false);closing.resolve();await stop;assert.equal(finished,true);
});

test('failed publication still closes the unpublished camera and consumes the setup rejection', async()=>{
  let closed=0;await retireHomeKitPublication(Promise.reject(new Error('synthetic setup failure')),{async close(){closed++;}},100);
  assert.equal(closed,1);
});

test('stalled publication reports unproved closure within its bound and still retires a late result', async()=>{
  const pending=deferred<{close():Promise<void>}>();let cameraClosed=0,publicationClosed=0;
  await assert.rejects(retireHomeKitPublication(pending.promise,{async close(){cameraClosed++;}},15),/publication-closure-unproved/);
  assert.equal(cameraClosed,1);assert.equal(publicationClosed,0);
  pending.resolve({async close(){publicationClosed++;}});await delay(0);assert.equal(publicationClosed,1);
});

test('stubbed HAP publication rechecks policy after filesystem setup and after publication, without opening sockets', {timeout:15000},async()=>{
  // A separate Node process isolates HAPStorage's process-global path from other tests.
  // publish/unpublish are local stubs; neither HAP nor Ring network access is initiated.
  const moduleUrl=new URL('../src/homekit.ts',import.meta.url).href;
  const script=`
    import assert from 'node:assert/strict';
    import {mkdtemp,rm} from 'node:fs/promises';
    import {tmpdir} from 'node:os';
    import {join} from 'node:path';
    import {Characteristic} from '@homebridge/hap-nodejs';
    import {HomeKitCamera,publishHomeKitCamera,prototypeRecordingConfiguration} from ${JSON.stringify(moduleUrl)};
    const directory=await mkdtemp(join(tmpdir(),'halo-publication-race-'));
    function camera(allowed,source=async function*(){throw new Error('unexpected media');}){return new HomeKitCamera({mode:'physical',identity:{id:'123',name:'Offline Publication Fixture'},
      mediaAllowed:allowed,source,streamingDelegate:{
        prepareStream(_r,cb){cb(new Error('unused'));},handleStreamRequest(_r,cb){cb(new Error('unused'));},handleSnapshotRequest(_r,cb){cb(new Error('unused'));}},
      capabilities:{streaming:{supportedCryptoSuites:[0],video:{codec:{profiles:[0],levels:[0]},resolutions:[[1280,720,30]]}},
        recording:{prebufferLength:4000,mediaContainerConfiguration:{type:0,fragmentLength:1000},
          video:{type:0,parameters:{profiles:[0],levels:[0]},resolutions:[[1280,720,30]]},audio:{codecs:{type:0,audioChannels:1,samplerate:5}}}}});}
    const options={grant:{mode:'approved-lan',cameraId:'123',expiresAtMs:10000,maximumSessionMs:1000,
        localAddresses:['192.168.10.2'],controllerAddresses:['192.168.10.3']},stateDirectory:join(directory,'private'),
      bindAddress:'192.168.10.2',port:51876,username:'02:00:00:00:00:01',pincode:'123-45-678'};
    let publishes=0,unpublishes=0;
    try {
      let allowed=true,calls=0;const before=camera(()=>allowed);
      before.accessory.publish=async()=>{publishes++;};before.accessory.unpublish=async()=>{unpublishes++;};
      await assert.rejects(publishHomeKitCamera(before,{...options,now:()=>{if(++calls===2)allowed=false;return 0;}}),/policy ended/);
      assert.equal(publishes,0);await before.close();
      allowed=true;const during=camera(()=>allowed);
      during.accessory.publish=async()=>{publishes++;allowed=false;};during.accessory.unpublish=async()=>{unpublishes++;};
      const beforeClose=unpublishes;await assert.rejects(publishHomeKitCamera(during,{...options,now:()=>0}),/policy ended/);
      assert.equal(publishes,1);assert.ok(unpublishes>beforeClose);await during.close();
      let sources=0;const privacy=camera(()=>true,async function*(){sources++;yield{kind:'init',data:Buffer.from([1]),isLast:false};yield{kind:'fragment',data:Buffer.from([2]),isLast:true};});
      const recording=privacy.controller.recordingManagement.recordingManagementService;
      await recording.getCharacteristic(Characteristic.SelectedCameraRecordingConfiguration).handleSetRequest(prototypeRecordingConfiguration());
      await recording.getCharacteristic(Characteristic.Active).handleSetRequest(true);
      const saved=privacy.controller.serialize();saved.recordingManagement.homeKitCameraActive=false;
      privacy.accessory.publish=async()=>{publishes++;privacy.controller.deserialize(saved);
        privacy.accessory.emit('listening',51876,'192.168.10.2');privacy.accessory.emit('advertised');};privacy.accessory.unpublish=async()=>{unpublishes++;};
      const privacyPublication=await publishHomeKitCamera(privacy,{...options,now:()=>0});
      assert.equal(privacy.publicationEnabled,true);assert.equal(privacy.mediaEnabled,false);assert.equal(sources,0);
      await assert.rejects(async()=>{for await(const _packet of privacy.record(55)){};});assert.equal(sources,0);
      await privacy.controller.recordingManagement.operatingModeService.getCharacteristic(Characteristic.HomeKitCameraActive).handleSetRequest(true);
      assert.equal(privacy.mediaEnabled,true);for await(const _packet of privacy.record(56)){};assert.equal(sources,1);
      await privacyPublication.close();
      calls=0;const expired=camera(()=>true);expired.accessory.publish=async()=>{publishes++;};expired.accessory.unpublish=async()=>{unpublishes++;};
      await assert.rejects(publishHomeKitCamera(expired,{...options,now:()=>++calls===3?10001:0}),/homekit-grant-invalid/);
      assert.equal(publishes,3);await expired.close();
      console.log(JSON.stringify({beforePublicationRevocation:true,duringPublicationRevocation:true,privateOffPublished:true,afterPublicationExpiry:true,publishes,unpublishes}));
    } finally {await rm(directory,{recursive:true,force:true});}
  `;
  const {stdout,stderr}=await promisify(execFile)(process.execPath,['--input-type=module','-e',script],{env:{},timeout:10000,maxBuffer:128*1024});
  assert.equal(stderr,'');const result=JSON.parse(stdout);assert.equal(result.beforePublicationRevocation,true);
  assert.equal(result.duringPublicationRevocation,true);assert.equal(result.privateOffPublished,true);assert.equal(result.afterPublicationExpiry,true);assert.equal(result.publishes,3);
});

test('disarmed HAP listener and advertisement precede startup delivery and negotiation with zero source activity',
  {timeout: 14_000}, async () => {
    await promisify(execFile)(process.execPath, ['test/disarmed-publication.ts'],
      {env: {HALO_PROTOTYPE_OFFLINE: process.env.HALO_PROTOTYPE_OFFLINE}, timeout: 12_000, maxBuffer: 128 * 1024});
  });

test('listener alone cannot mark the accessory available and shutdown cancels the wait', async () => {
  const camera = new HomeKitCamera({source: async function* () { assert.fail('no source on publication'); }});
  try {
    camera.accessory.emit('listening', 51876, '127.0.0.1');
    await assert.rejects(camera.waitForPublication(20), /publication-readiness-timeout/);
    assert.ok(camera.recordingEvidence.listenerStarted);
    assert.equal(camera.recordingEvidence.advertisementCompleted, false);
    const waiting = assert.rejects(camera.waitForPublication(10_000), /policy ended/);
    await camera.close(); await waiting;
  } finally { await camera.close(); }
});

test('fixture shutdown drains the advertiser before removing services or identifiers', {timeout: 3000}, async () => {
  const camera = new HomeKitCamera({source: async function* () { assert.fail('no source on teardown'); }});
  const entered = deferred<void>(), retiring = deferred<void>();
  const order: string[] = [];
  const accessory = camera.accessory;
  const remove = accessory.removeController.bind(accessory);
  const destroy = accessory.destroy.bind(accessory);
  accessory.unpublish = async () => {
    entered.resolve();
    await retiring.promise;
    if (!order.includes('retired')) order.push('retired');
  };
  accessory.removeController = controller => { order.push('remove'); return remove(controller); };
  accessory.destroy = async () => { order.push('destroy'); await destroy(); };
  const closing = camera.close();
  await entered.promise;
  try {
    assert.deepEqual(order, []);
    assert.equal(camera.close(), closing);
  } finally {
    retiring.resolve();
    await closing;
  }
  assert.deepEqual(order, ['retired', 'remove', 'destroy']);
});

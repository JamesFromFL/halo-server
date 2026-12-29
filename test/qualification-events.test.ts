import test from 'node:test';
import assert from 'node:assert/strict';
import {QualificationEvents} from '../src/qualification-events.ts';
import {QualificationControl} from '../src/qualification-control.ts';
import type {CameraEvent} from '../src/ring-events.ts';

function motion(time: number): CameraEvent {
  return {id:String(time), cameraId:'101', kind:'motion', occurredAtMs:time, receivedAtMs:time, sourceAgeMs:0};
}
test('publication drains bounded fresh selected motion only once without opening media', () => {
  let wall = 100;
  const discarded: string[] = [], delivered: string[] = [];
  const queue = new QualificationEvents('101', reason => discarded.push(reason), () => wall);
  queue.accept({...motion(100), cameraId:'100'});
  for (let i = 0; i < 18; ++i) queue.accept(motion(i));
  wall = 30003;
  queue.published(event => delivered.push(event.id));
  assert.deepEqual(discarded, ['scope','startup-overflow','startup-overflow','stale']);
  assert.equal(delivered.length, 15);
  assert.equal(delivered[0], '3');
  queue.published(() => assert.fail('replayed'));
});
test('only genuine motion inside this arm can authorize media even across delayed IPC', () => {
  let wall = 100;
  const queue = new QualificationEvents('101', () => assert.fail(), () => wall);
  const control = new QualificationControl({clock:{now:()=>wall, setTimeout:()=>1, clearTimeout:()=>{}}});
  const eligible = (event: CameraEvent) => queue.permits(event, control);
  assert.equal(eligible(motion(100)), false);
  control.arm('motion', 5000);
  queue.armed(control);
  wall = 105;
  assert.equal(eligible({...motion(99), receivedAtMs:105}), false);
  assert.equal(eligible({...motion(105), receivedAtMs:99}), false);
  assert.equal(eligible(motion(106)), false);
  assert.equal(eligible({...motion(105), sourceAgeMs:-1}), false);
  assert.equal(eligible({...motion(105), cameraId:'102'}), false);
  assert.equal(eligible(motion(100)), true);
  assert.equal(eligible(motion(105)), true);
  control.disarm();
  wall = 120;
  control.arm('motion', 5000);
  assert.equal(eligible(motion(120)), false);
  queue.armed(control);
  assert.equal(eligible({...motion(105), receivedAtMs:121}), false);
  assert.equal(eligible(motion(120)), true);
  control.stop();
  assert.equal(eligible(motion(120)), false);
});

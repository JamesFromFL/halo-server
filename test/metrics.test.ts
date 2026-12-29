import { test } from 'node:test';
import assert from 'node:assert/strict';
import { RunMetrics, distribution } from '../src/metrics.ts';

test('latency reports sample count, median and nearest-rank p95', () => {
  assert.equal(distribution([]).p95, null);
  const d = distribution(Array.from({ length: 20 }, (_, i) => i + 1));
  assert.equal(d.count, 20); assert.equal(d.median, 10.5); assert.equal(d.p95, 19);
});
test('trace is bounded and rejects raw payload and arbitrary error fields', () => {
  const metrics = new RunMetrics(() => 1);
  assert.throws(() => metrics.emit('event', { payload: 'private' }));
  assert.throws(() => metrics.emit('event', { error: 'private' }));
  for (let i = 0; i < 8200; i++) metrics.emit('event.accepted', { count: i });
  assert.equal(metrics.rows.length, 8192); assert.equal(metrics.droppedRows, 8);
  assert.equal(metrics.counts.get('event.accepted'), 8200);
});
test('runtime metric values must be finite scalar metadata', () => {
  const metrics = new RunMetrics();
  for (const value of [{secret: 'no'}, ['no'], undefined, () => {}, Symbol('no'), NaN, Infinity]) {
    assert.throws(() => metrics.emit('event', {reason: value as never}), /invalid_metric_fields/);
  }
  metrics.emit('event', {reason: null, active: false, count: 0});
  assert.equal(metrics.rows.length, 1);
});
test('stage and measurement name cardinality and total samples are bounded', () => {
  const metrics = new RunMetrics();
  for (let i = 0; i < 256; i++) metrics.emit(`stage.${i}`);
  assert.throws(() => metrics.emit('another'), /stage_budget_exhausted/);
  metrics.emit('stage.0');
  assert.throws(() => metrics.observe('../raw payload', 1), /invalid_measurement_name/);
  for (let i = 0; i < 128; i++) metrics.observe(`latency.${i}`, 1);
  assert.throws(() => metrics.observe('another', 1), /measurement_name_budget_exhausted/);
  for (let i = 128; i < 10000; i++) metrics.observe('latency.0', 1);
  assert.throws(() => metrics.observe('latency.0', 1), /measurement_budget_exhausted/);
});

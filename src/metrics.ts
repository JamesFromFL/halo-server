import { performance } from 'node:perf_hooks';

export type TraceRow = { sequence: number; atMs: number; stage: string; fields: Record<string, string | number | boolean | null> };

/** Content-free, bounded run telemetry. Never accepts a raw notification/error. */
export class RunMetrics {
  readonly rows: TraceRow[] = [];
  readonly counts = new Map<string, number>();
  readonly samples = new Map<string, number[]>();
  droppedRows = 0;
  #clock: () => number;
  #sequence = 0;
  #sampleCount = 0;
  constructor(clock = () => performance.now()) { this.#clock = clock; }
  emit(stage: string, fields: TraceRow['fields'] = {}): void {
    if (!/^[a-z][a-z0-9_.-]{0,63}$/.test(stage)) throw new Error('invalid_stage');
    if (!fields || typeof fields !== 'object' || Array.isArray(fields)) throw new Error('invalid_metric_fields');
    const allowed = new Set(['id', 'kind', 'reason', 'durationMs', 'attempt', 'count', 'active', 'sourceEpoch', 'synthetic', 'bytes', 'sequence', 'audioActive']);
    const mediaNumbers = new Set(['videoWidth', 'videoHeight', 'videoFps', 'videoProfile', 'videoLevel', 'videoBitrateKbps',
      'videoMtu', 'videoRtcpIntervalMs', 'audioRateKhz', 'audioChannels', 'audioPacketMs', 'audioBitrateMode',
      'audioBitrateKbps', 'audioRtcpIntervalMs']);
    const audioCodecs = new Set(['opus', 'pcmu', 'pcma', 'aac-eld', 'msbc', 'amr', 'amr-wb', 'unsupported']);
    for (const [key, value] of Object.entries(fields)) {
      if (mediaNumbers.has(key)) {
        if (typeof value !== 'number' || !Number.isFinite(value)) throw new Error('invalid_metric_fields');
        continue;
      }
      if (key === 'audioCodec') {
        if (typeof value !== 'string' || !audioCodecs.has(value)) throw new Error('invalid_metric_fields');
        continue;
      }
      if (!allowed.has(key) || value !== null && !['string', 'number', 'boolean'].includes(typeof value) ||
          typeof value === 'string' && value.length > 128 ||
          typeof value === 'number' && !Number.isFinite(value)) throw new Error('invalid_metric_fields');
    }
    if (!this.counts.has(stage) && this.counts.size >= 256) throw new Error('stage_budget_exhausted');
    this.counts.set(stage, (this.counts.get(stage) ?? 0) + 1);
    const row = { sequence: ++this.#sequence, atMs: this.#clock(), stage, fields: { ...fields } };
    if (this.rows.length === 8192) { this.rows.shift(); this.droppedRows++; }
    this.rows.push(row);
  }
  observe(name: string, valueMs: number): void {
    if (!/^[a-z][a-z0-9_.-]{0,63}$/.test(name)) throw new Error('invalid_measurement_name');
    if (!Number.isFinite(valueMs) || valueMs < 0) throw new Error('invalid_measurement');
    if (!this.samples.has(name) && this.samples.size >= 128) throw new Error('measurement_name_budget_exhausted');
    const values = this.samples.get(name) ?? [];
    if (this.#sampleCount >= 10000) throw new Error('measurement_budget_exhausted');
    this.#sampleCount++;
    values.push(valueMs); this.samples.set(name, values);
  }
  report(): object {
    return { counters: Object.fromEntries(this.counts), distributions: Object.fromEntries(
      [...this.samples].map(([name, values]) => [name, distribution(values)])), droppedTraceRows: this.droppedRows };
  }
}

export function distribution(values: number[]) {
  if (values.some(x => !Number.isFinite(x) || x < 0)) throw new Error('invalid_measurement');
  const sorted = [...values].sort((a, b) => a - b);
  const n = sorted.length;
  return { count: n, median: n ? (sorted[Math.floor((n - 1) / 2)] + sorted[Math.floor(n / 2)]) / 2 : null,
    p95: n ? sorted[Math.ceil(n * 0.95) - 1] : null, min: n ? sorted[0] : null, max: n ? sorted[n - 1] : null,
    percentileMethod: 'nearest-rank', unit: 'ms' };
}

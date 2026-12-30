import { cameraDetailTarget } from './noncamera.ts';
import { authority, validState } from './model.ts';
import type { Page, PageInfo, Resource, StateEnvelope } from './types.ts';

type Reply = PageInfo & { resource: Resource; epoch: string; offset: number; rows: unknown[] };
type Read = (path: string, signal: AbortSignal) => Promise<Reply>;
const limits = { cameras: 256, activity: 256, noncamera: 1024, bridge: 2048 };
// Start refreshing before the hard 15-second freshness limit. A stream of
// identical summaries must never move the original rows' deadline.
const REUSE_MS = 10_000;
export type PageCache = Map<Resource, { key: string; rows: unknown[]; observedAt: number }>;

export function neededPages(input: StateEnvelope | null, page: Page, deviceId = '') {
  const pages = input?.state?.pages;
  if (!pages) return [];
  if (page === 'devices' && deviceId && !deviceId.startsWith('noncamera:')) {
    return !cameraDetailTarget(input, deviceId) && pages.cameras?.next != null
      ? ['cameras' as const]
      : [];
  }
  const sections: Resource[] =
    page === 'activity'
      ? ['activity', 'cameras', 'noncamera']
      : page === 'devices'
        ? ['cameras', 'noncamera', 'bridge']
        : page === 'integrations'
          ? ['noncamera', 'bridge']
          : [];
  return sections.filter((name) => pages[name]?.next != null);
}

// The summary stays shared and bounded. Assemble only the current screen,
// atomically, so failed reads cannot splice two account publications together.
export async function expandPages(
  input: StateEnvelope,
  sections: Resource[],
  read: Read,
  signal: AbortSignal,
  cache?: PageCache,
  began = performance.now(),
): Promise<StateEnvelope> {
  const state = input.state;
  if (!state?.pages) return input;
  const nextCache: PageCache = new Map();
  const age = input.web.observation_age_seconds;
  const observedAt = typeof age === 'number' && age >= 0 ? began - age * 1000 : -Infinity;
  const result = {
    ...state,
    activity: { ...state.activity },
    noncamera: state.noncamera && {
      ...state.noncamera,
      bridge: state.noncamera.bridge && { ...state.noncamera.bridge },
    },
  };
  for (const name of sections) {
    const { version, total, next } = state.pages[name];
    const rows =
      name === 'cameras'
        ? result.devices
        : name === 'activity'
          ? result.activity.entries
          : name === 'bridge'
            ? result.noncamera?.bridge?.devices
            : result.noncamera?.devices;
    if (
      !rows ||
      !/^[a-f0-9]{64}$/.test(version) ||
      !Number.isSafeInteger(total) ||
      total > limits[name] ||
      next !== rows.length ||
      !next ||
      total <= next
    )
      throw Error('Invalid owner page');
    // Activity history is immutable per epoch and cursor. Older camera
    // versions and mutable monitor revisions do not attest to live fields.
    const reusable = name === 'activity' || state.pages[name].content_versioned === true;
    const key = JSON.stringify([authority(input), version, next, total]);
    const saved = reusable ? cache?.get(name) : undefined;
    const hit = saved?.key === key && performance.now() - saved.observedAt < REUSE_MS;
    const all: unknown[] = hit ? saved.rows : [...rows];
    while (all.length < total) {
      signal.throwIfAborted();
      const value = await read('state/' + name + '/' + version + '/' + all.length, signal);
      signal.throwIfAborted();
      if (
        value?.version !== version ||
        value.resource !== name ||
        value.epoch !== state.epoch ||
        value.total !== total ||
        value.offset !== all.length ||
        !Array.isArray(value.rows) ||
        !value.rows.length ||
        value.rows.length > 128
      )
        throw Error('Owner data changed');
      if (name === 'activity') all.unshift(...value.rows);
      else all.push(...value.rows);
      if (all.length > total || value.next !== (all.length === total ? null : all.length))
        throw Error('Invalid owner continuation');
    }
    if (reusable) nextCache.set(name, hit ? saved : { key, rows: all, observedAt });
    if (name === 'cameras') result.devices = all as typeof result.devices;
    if (name === 'activity') result.activity.entries = all as typeof result.activity.entries;
    if (name === 'noncamera' && result.noncamera) {
      result.noncamera.devices = all as typeof result.noncamera.devices;
      const monitor = result.noncamera;
      monitor.truncated = false;
      const stale = monitor.devices.some((device) => device.stale);
      monitor.complete = monitor.source_complete === true && !stale;
      if (stale && monitor.state === 'ready') monitor.state = 'partial';
      monitor.safety = {
        ...monitor.safety,
        read_only: !monitor.devices.some(
          (d) => d.alarm?.enabled || d.keypad?.enabled || d.light?.enabled || d.chime?.enabled,
        ),
      };
    }
    if (name === 'bridge' && result.noncamera?.bridge) {
      result.noncamera.bridge.devices = all as typeof result.noncamera.bridge.devices;
      result.noncamera.bridge.truncated = false;
    }
  }
  const view = { ...input, state: result };
  if (
    !validState(view) ||
    new Set(result.devices.map((d) => d.id)).size !== result.devices.length ||
    result.activity.entries.some(
      (event, i, events) => i > 0 && events[i - 1].sequence >= event.sequence,
    )
  )
    throw Error('Invalid owner data');
  signal.throwIfAborted();
  if (cache) {
    cache.clear();
    for (const [name, entry] of nextCache) cache.set(name, entry);
  }
  return view;
}

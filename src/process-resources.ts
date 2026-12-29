import { constants } from 'node:fs';
import { open, readlink } from 'node:fs/promises';
import { basename } from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const exec = promisify(execFile), MAX_PROCESSES = 32, MAX_DEPTH = 6;
interface ProcStat {
  pid: number; parentPid: number; startTimeTicks: string; userTicks: string; systemTicks: string; rssPages: string;
}
export interface OwnedProcessResource {
  pid: number; parentPid: number; startTimeTicks: string; executable: 'node' | 'ffmpeg' | 'other';
  userTicks: string; systemTicks: string; userSeconds?: number; systemSeconds?: number; rssBytes?: number;
}
export interface ProcessTreeSample {
  rootPid: number; complete: boolean; incompleteReasons: string[];
  maximumProcesses: number; maximumDepth: number; clockTicksPerSecond?: number; pageSizeBytes?: number;
  startedAtMs: number; durationMs: number; processes: OwnedProcessResource[];
  totals?: {userTicks: string; systemTicks: string; userSeconds?: number; systemSeconds?: number; summedRssBytes?: number};
  interpretation: string;
}

/** Pure parser: Linux comm text is skipped and never returned or logged. */
export function parseResourceStat(value: string): ProcStat {
  const left = value.indexOf('('), right = value.lastIndexOf(')');
  if (left < 1 || right <= left || !/^\d+\s+$/.test(value.slice(0, left))) throw new Error('invalid-proc-stat');
  const fields = value.slice(right + 1).trim().split(/\s+/), pid = Number(value.slice(0, left).trim()), parentPid = Number(fields[1]);
  if (!Number.isSafeInteger(pid) || pid < 1 || !Number.isSafeInteger(parentPid) || parentPid < 0
      || fields.length < 22 || ![fields[11], fields[12], fields[19], fields[21]].every(field => /^\d{1,20}$/.test(field)))
    throw new Error('invalid-proc-stat');
  return {pid, parentPid, userTicks: BigInt(fields[11]).toString(), systemTicks: BigInt(fields[12]).toString(),
    startTimeTicks: BigInt(fields[19]).toString(), rssPages: BigInt(fields[21]).toString()};
}

/** Pure bounded child-list parser; it does not permit sampling arbitrary PIDs. */
export function parseResourceChildren(value: string): {pids: number[]; limited: boolean} {
  const fields = value.trim() ? value.trim().split(/\s+/) : [];
  if (fields.some(field => !/^\d{1,10}$/.test(field) || !Number.isSafeInteger(Number(field)) || Number(field) < 1))
    throw new Error('invalid-proc-children');
  const unique = [...new Set(fields.map(Number))];
  return {pids: unique.slice(0, MAX_PROCESSES), limited: unique.length > MAX_PROCESSES};
}

async function boundedText(path: string, maximum: number): Promise<string> {
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const data = Buffer.alloc(maximum + 1); let count = 0;
    while (count < data.length) {
      const read = await file.read(data, count, data.length - count, null);
      if (!read.bytesRead) break;
      count += read.bytesRead;
    }
    if (count > maximum) throw new Error('proc-read-budget');
    return data.subarray(0, count).toString();
  } finally { await file.close(); }
}
let units: Promise<{clockTicksPerSecond?: number; pageSizeBytes?: number}> | undefined;
function resourceUnits(): Promise<{clockTicksPerSecond?: number; pageSizeBytes?: number}> {
  return units ??= (async () => {
    const get = async (name: string) => {
      try {
        const result = await exec('/usr/bin/getconf', [name], {timeout: 500, maxBuffer: 64, env: {}, killSignal: 'SIGKILL'});
        if (!/^\d+\s*$/.test(result.stdout)) return;
        const value = Number(result.stdout.trim());
        return Number.isSafeInteger(value) && value > 0 && value <= 1_048_576 ? value : undefined;
      } catch { return; }
    };
    const [clockTicksPerSecond, pageSizeBytes] = await Promise.all([get('CLK_TCK'), get('PAGESIZE')]);
    return {clockTicksPerSecond, pageSizeBytes};
  })();
}

/**
 * Read-only, bounded main-task descendant sampling, fixed to this process.
 * No cmdline, environment, comm file, arbitrary PID, signal or camera access.
 */
export async function sampleOwnedProcessTree(): Promise<ProcessTreeSample> {
  const startedAtMs = performance.now(), reasons = new Set<string>(), processes: OwnedProcessResource[] = [];
  const sample: ProcessTreeSample = {rootPid: process.pid, complete: false, incompleteReasons: [], maximumProcesses: MAX_PROCESSES,
    maximumDepth: MAX_DEPTH, startedAtMs, durationMs: 0, processes,
    interpretation: 'Counters are cumulative own-process CPU, not instantaneous CPU percent. Only descendants visible through each process main-task children file are followed; this is a bounded non-atomic observation. Summed RSS includes shared pages repeatedly and is not unique RAM or peak usage. Missing, changed or unmeasurable processes make the sample incomplete; absent totals are unknown, not zero.'};
  if (process.platform !== 'linux') { sample.incompleteReasons = ['unsupported-platform']; sample.durationMs = performance.now() - startedAtMs; return sample; }
  const {clockTicksPerSecond, pageSizeBytes} = await resourceUnits();
  sample.clockTicksPerSecond = clockTicksPerSecond; sample.pageSizeBytes = pageSizeBytes;
  if (!clockTicksPerSecond) reasons.add('clock-tick-rate-unavailable');
  if (!pageSizeBytes) reasons.add('page-size-unavailable');
  const pending = [{pid: process.pid, depth: 0, parentPid: undefined as number | undefined}], admitted = new Set([process.pid]);
  while (pending.length) {
    const current = pending.shift()!;
    try {
      const before = parseResourceStat(await boundedText(`/proc/${current.pid}/stat`, 8192));
      if (before.pid !== current.pid || current.parentPid !== undefined && before.parentPid !== current.parentPid) {
        reasons.add('process-identity-changed'); continue;
      }
      const children = parseResourceChildren(await boundedText(`/proc/${current.pid}/task/${current.pid}/children`, 16384));
      let executable: OwnedProcessResource['executable'] = 'other';
      try {
        const name = basename((await readlink(`/proc/${current.pid}/exe`)).replace(/ \(deleted\)$/, ''));
        executable = name === 'node' ? 'node' : name === 'ffmpeg' ? 'ffmpeg' : 'other';
      } catch { reasons.add('executable-label-unavailable'); }
      const after = parseResourceStat(await boundedText(`/proc/${current.pid}/stat`, 8192));
      if (after.pid !== before.pid || after.startTimeTicks !== before.startTimeTicks || after.parentPid !== before.parentPid) {
        reasons.add('process-identity-changed'); continue;
      }
      const rss = pageSizeBytes ? BigInt(after.rssPages) * BigInt(pageSizeBytes) : undefined;
      if (rss !== undefined && rss > BigInt(Number.MAX_SAFE_INTEGER)) reasons.add('rss-conversion-unavailable');
      processes.push({pid: after.pid, parentPid: after.parentPid, startTimeTicks: after.startTimeTicks, executable,
        userTicks: after.userTicks, systemTicks: after.systemTicks,
        ...(clockTicksPerSecond ? {userSeconds: Number(after.userTicks) / clockTicksPerSecond, systemSeconds: Number(after.systemTicks) / clockTicksPerSecond} : {}),
        ...(rss !== undefined && rss <= BigInt(Number.MAX_SAFE_INTEGER) ? {rssBytes: Number(rss)} : {})});
      if (children.limited) reasons.add('process-budget');
      for (const pid of children.pids) {
        if (admitted.has(pid)) continue;
        if (current.depth >= MAX_DEPTH) { reasons.add('depth-budget'); continue; }
        if (admitted.size >= MAX_PROCESSES) { reasons.add('process-budget'); continue; }
        admitted.add(pid); pending.push({pid, depth: current.depth + 1, parentPid: current.pid});
      }
    } catch (failure) {
      const code = (failure as NodeJS.ErrnoException).code;
      reasons.add(code === 'ENOENT' || code === 'ESRCH' ? 'process-disappeared'
        : (failure as Error).message === 'proc-read-budget' ? 'proc-read-budget' : 'process-read-failed');
    }
  }
  if (processes.length) {
    const userTicks = processes.reduce((sum, item) => sum + BigInt(item.userTicks), 0n), systemTicks = processes.reduce((sum, item) => sum + BigInt(item.systemTicks), 0n);
    const summedRssBytes = processes.every(item => item.rssBytes !== undefined) ? processes.reduce((sum, item) => sum + item.rssBytes!, 0) : undefined;
    if (summedRssBytes !== undefined && !Number.isSafeInteger(summedRssBytes)) reasons.add('rss-conversion-unavailable');
    sample.totals = {userTicks: userTicks.toString(), systemTicks: systemTicks.toString(),
      ...(clockTicksPerSecond ? {userSeconds: Number(userTicks) / clockTicksPerSecond, systemSeconds: Number(systemTicks) / clockTicksPerSecond} : {}),
      ...(summedRssBytes !== undefined && Number.isSafeInteger(summedRssBytes) ? {summedRssBytes} : {})};
  }
  sample.complete = reasons.size === 0; sample.incompleteReasons = [...reasons]; sample.durationMs = performance.now() - startedAtMs;
  return sample;
}

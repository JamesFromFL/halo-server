import {SafetyError} from './safety.ts';
import type {CameraData} from 'ring-client-api';

export interface RawRingInventory {allCameras: unknown[]; doorbots: unknown[]; authorizedDoorbots: unknown[]}
export interface ExpectedCamera {name: string; kind: string}

function record(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

export function cameraInventory(value: unknown): RawRingInventory {
  const raw = record(value);
  if (!raw) throw new SafetyError('invalid-camera-inventory');
  let rows = 0, groups = 0;
  function group(key: string): unknown[] {
    const list = raw![key];
    if (list === undefined) return [];
    if (!Array.isArray(list) || (rows += list.length) > 10000) throw new SafetyError('invalid-camera-inventory');
    groups++;
    return list;
  }
  const doorbots = group('doorbots'), stickup = group('stickup_cams'), authorizedDoorbots = group('authorized_doorbots');
  if (!groups) throw new SafetyError('invalid-camera-inventory');
  return {allCameras: [...doorbots, ...stickup, ...authorizedDoorbots], doorbots, authorizedDoorbots};
}

// Compare canonical decimal strings or safe integer IDs only. Coercion of
// arrays, booleans or zero-padded data must never select a device.
export function selectedRow(inventory: RawRingInventory, cameraId: string) {
  if (!/^[1-9][0-9]{0,15}$/.test(cameraId) || !Number.isSafeInteger(Number(cameraId)) ||
      !Array.isArray(inventory.allCameras) || inventory.allCameras.length > 10000)
    throw new SafetyError('invalid-camera-inventory');
  const matchesId = (value: unknown) => {
    const id = record(value)?.id;
    return id === cameraId || id === Number(cameraId);
  };
  const matches = inventory.allCameras.filter(matchesId);
  if (matches.length !== 1) throw new SafetyError('selected-camera-missing-or-ambiguous');
  return {row: record(matches[0])!, inDoorbots: inventory.doorbots.some(matchesId) || inventory.authorizedDoorbots.some(matchesId)};
}

export function selectInventoryCamera(inventory: RawRingInventory, cameraId: string, expected?: ExpectedCamera) {
  const {row, inDoorbots} = selectedRow(inventory, cameraId);
  if (typeof row.kind !== 'string' || !row.kind || !record(row.settings)) throw new SafetyError('invalid-selected-camera');
  if (expected && (row.kind !== expected.kind || row.description !== expected.name))
    throw new SafetyError('account-camera-identity-changed');
  const data = structuredClone({...row, id: Number(cameraId)}) as unknown as CameraData;
  return {data, isDoorbot: inDoorbots || row.kind.startsWith('doorbell')};
}

import { lstatSync, readFileSync, realpathSync } from 'node:fs';
import { isIP } from 'node:net';
import { resolve, sep } from 'node:path';
import { qualificationPhases } from './qualification-control.ts';
import type { QualificationPhase } from './qualification-control.ts';

export interface DeviceAuthorization {
  version: 1;
  approved: true;
  cameraId: string;
  runId: string;
  expiresAt: string;
  localAddress: string;
  controllerAddresses: string[];
  runMs: number;
  maximumSessionMs: number;
  maximumOpens: number;
  totalCaptureMs: number;
  allowRecording: boolean;
  allowSourceDiagnostic: boolean;
  allowedPhases?: readonly QualificationPhase[];
  /** A separate identity leaves the previous Home pairing recoverable. */
  pairingProfile?: 'replacement';
  pairingOnly?: true;
}
const keys = new Set(['version', 'approved', 'cameraId', 'runId', 'expiresAt', 'localAddress', 'controllerAddresses',
  'runMs', 'maximumSessionMs', 'maximumOpens', 'totalCaptureMs', 'allowRecording', 'allowSourceDiagnostic', 'allowedPhases', 'pairingProfile', 'pairingOnly']);

export function authorizedPhases(grant: DeviceAuthorization): readonly QualificationPhase[] {
  if (grant.pairingOnly) return [];
  return grant.allowedPhases ?? (grant.allowRecording ? ['live', 'motion'] : ['live']);
}
function localV4(address: string): boolean {
  if (isIP(address) !== 4) return false;
  const octets = address.split('.').map(Number);
  return octets[0] === 10 || octets[0] === 192 && octets[1] === 168 || octets[0] === 172 && octets[1] >= 16 && octets[1] <= 31;
}
export function validateDeviceAuthorization(value: unknown, wallNow = Date.now()): Readonly<DeviceAuthorization> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('explicit-one-camera-authorization-required');
  const v = value as DeviceAuthorization;
  if (Object.keys(v).some(key => !keys.has(key)) || v.version !== 1 || v.approved !== true ||
      typeof v.cameraId !== 'string' || !/^[1-9]\d{0,15}$/.test(v.cameraId) || !Number.isSafeInteger(Number(v.cameraId)) ||
      typeof v.runId !== 'string' || !/^[a-zA-Z0-9_-]{8,80}$/.test(v.runId) ||
      typeof v.expiresAt !== 'string' || !Number.isFinite(Date.parse(v.expiresAt)) ||
      Date.parse(v.expiresAt) <= wallNow || Date.parse(v.expiresAt) > wallNow + 20 * 60_000 ||
      typeof v.localAddress !== 'string' || !localV4(v.localAddress) ||
      !Array.isArray(v.controllerAddresses) || v.controllerAddresses.length < 1 || v.controllerAddresses.length > 4 ||
      v.controllerAddresses.some(address => typeof address !== 'string' || !localV4(address)) ||
      new Set(v.controllerAddresses).size !== v.controllerAddresses.length ||
      !Number.isSafeInteger(v.runMs) || v.runMs < 1000 || v.runMs > 600_000 ||
      (v.pairingProfile !== undefined && v.pairingProfile !== 'replacement') ||
      (v.pairingOnly !== undefined && v.pairingOnly !== true))
    throw new Error('invalid-one-camera-authorization');
  if (v.pairingOnly) {
    if (v.pairingProfile !== 'replacement' || v.runMs > 300_000 || v.maximumOpens !== 0 ||
        v.totalCaptureMs !== 0 || v.maximumSessionMs !== 0 || v.allowRecording !== false ||
        v.allowSourceDiagnostic !== false || !Array.isArray(v.allowedPhases) || v.allowedPhases.length !== 0)
      throw new Error('invalid-pairing-only-grant');
  } else if (!Number.isSafeInteger(v.maximumSessionMs) || v.maximumSessionMs < 1000 || v.maximumSessionMs > 90_000 ||
      !Number.isSafeInteger(v.maximumOpens) || v.maximumOpens < 1 || v.maximumOpens > 3 ||
      !Number.isSafeInteger(v.totalCaptureMs) || v.totalCaptureMs < 1000 || v.totalCaptureMs > 180_000 ||
      typeof v.allowRecording !== 'boolean' || typeof v.allowSourceDiagnostic !== 'boolean' ||
      (v.allowedPhases !== undefined && (!Array.isArray(v.allowedPhases) ||
        v.allowedPhases.length < 1 || v.allowedPhases.length > qualificationPhases.length ||
        new Set(v.allowedPhases).size !== v.allowedPhases.length ||
        v.allowedPhases.some(phase => !qualificationPhases.includes(phase) || (phase !== 'live' && !v.allowRecording)))))
    throw new Error('invalid-one-camera-authorization');
  return Object.freeze({ ...v, controllerAddresses: Object.freeze([...v.controllerAddresses]) as unknown as string[],
    ...(v.allowedPhases ? { allowedPhases: Object.freeze([...v.allowedPhases]) } : {}) });
}
export function privateFile(path: string, privateDirectory: string): string {
  const originalDirectory = lstatSync(privateDirectory);
  if (originalDirectory.isSymbolicLink() || !originalDirectory.isDirectory()) throw new Error('private-prototype-directory-required');
  const base = realpathSync(privateDirectory);
  if (base !== resolve(privateDirectory)) throw new Error('private-prototype-directory-required');
  const absolute = resolve(path);
  const stat = lstatSync(absolute);
  if (stat.isSymbolicLink() || !stat.isFile() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) !== 0 ||
      stat.size < 1 || stat.size > 64_000 || !realpathSync(absolute).startsWith(base + sep))
    throw new Error('private-prototype-file-required');
  const directory = lstatSync(base);
  if (!directory.isDirectory() || directory.uid !== process.getuid?.() || (directory.mode & 0o077) !== 0)
    throw new Error('private-prototype-directory-required');
  return absolute;
}
export function readDeviceAuthorization(path: string, privateDirectory: string): Readonly<DeviceAuthorization> {
  return validateDeviceAuthorization(JSON.parse(readFileSync(privateFile(path, privateDirectory), 'utf8')));
}

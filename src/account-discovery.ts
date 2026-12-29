import {SafetyError} from './safety.ts';

// The disarmed event listener also needs subscriptions, a push handshake
// and Ring token registration. Neither budget extends the run lease.
export const discoveryLimitMs = 13_000;
export function startupLimits(monitorEvents: boolean) {
  return monitorEvents ? {workerMs: 30_000, rpcMs: 33_000} : {workerMs: discoveryLimitMs, rpcMs: 15_000};
}

const startupStages = ['camera-selection', 'event-subscriptions', 'push-connection', 'push-registration', 'credential-save'] as const;
export type StartupStage = typeof startupStages[number];
export type StartupFailure = `account-${StartupStage}-${'timeout'|'failed'}`;
export function isStartupFailure(value: unknown): value is StartupFailure {
  return startupStages.some(stage => value === `account-${stage}-timeout` || value === `account-${stage}-failed`);
}

// The SDK may include camera data, server responses or account details in
// exceptions. Only these literal outcomes may cross the worker boundary.
const reasons = [
  'account-camera-identity-changed', 'account-transport-setup-failed', 'account-camera-missing-or-ambiguous',
] as const;
const outcomes = ['unauthorized', 'forbidden', 'rate-limited', 'unavailable', 'dns', 'timeout', 'network', 'invalid', 'failed', 'not-found'] as const;
type Stage = 'refresh' | 'session' | 'inventory';
export type DiscoveryFailure = typeof reasons[number] | `account-${Stage}-${typeof outcomes[number]}`;

export function stageFailure(stage: Stage, error: unknown): DiscoveryFailure {
  const reason = discoveryFailure(error);
  if (stage === 'inventory') return reason;
  if (!reason.startsWith('account-inventory-')) return `account-${stage}-failed`;
  return reason.replace('inventory', stage) as DiscoveryFailure;
}

export function isDiscoveryFailure(value: unknown): value is DiscoveryFailure {
  return reasons.some(reason => value === reason) || outcomes.some(outcome =>
    value === `account-inventory-${outcome}` || value === `account-refresh-${outcome}` || value === `account-session-${outcome}`);
}

export function discoveryFailure(error: unknown): DiscoveryFailure {
  try {
    if (error instanceof SafetyError) {
      if (isDiscoveryFailure(error.code)) return error.code;
      if (error.code === 'selected-camera-missing-or-ambiguous') return 'account-camera-missing-or-ambiguous';
      if (error.code === 'invalid-camera-inventory' || error.code === 'invalid-selected-camera')
        return 'account-inventory-invalid';
      if (error.code === 'account-operation-timeout') return 'account-inventory-timeout';
    }
    const detail = error as {response?: {status?: unknown}; code?: unknown; cause?: {code?: unknown}};
    if (error instanceof Error && error.name === 'TimeoutError') return 'account-inventory-timeout';
    const status = detail?.response?.status;
    if (status === 400) return 'account-inventory-invalid';
    if (status === 401) return 'account-inventory-unauthorized';
    if (status === 403) return 'account-inventory-forbidden';
    if (status === 404) return 'account-inventory-not-found';
    if (status === 408) return 'account-inventory-timeout';
    if (status === 429) return 'account-inventory-rate-limited';
    if (typeof status === 'number' && status >= 500 && status < 600) return 'account-inventory-unavailable';
    switch (detail?.cause?.code ?? detail?.code) {
      case 'EAI_AGAIN': case 'ENOTFOUND': return 'account-inventory-dns';
      case 'ETIMEDOUT': case 'UND_ERR_CONNECT_TIMEOUT': return 'account-inventory-timeout';
      case 'ENETUNREACH': case 'ECONNRESET': case 'ECONNREFUSED': return 'account-inventory-network';
    }
    // ring-client-api 14.3 can discard the original refresh failure. This
    // identifies the stage only, never proof that a credential expired.
    if (error instanceof Error && error.message.startsWith('Refresh token is not valid.  Unable to authenticate with Ring servers.'))
      return 'account-refresh-failed';
  } catch { /* Unexpected SDK error shape. Preserve the shutdown path. */ }
  return 'account-inventory-failed';
}

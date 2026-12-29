/**
 * What the browser remembers between page loads when auth is open (local
 * development): the customer id, customer role and whether you asked for the operator
 * role. Cognito sessions are held by oidc-client-ts in sessionStorage
 * and are not touched here. "Acting as" is per tab, so two tabs can look
 * at two customers.
 */

import { CUSTOMER_ROLES, type CustomerRole, type Me } from '../api/types';

const DEV_KEY = 'auditflow.devSession';
const ACTING_KEY = 'auditflow.actingAs';
const ACTIVITY_KEY = 'auditflow.lastActivity';
const CUSTOMER_ID = /^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}$/;

/** Only return to a path in this console, including after an OIDC round trip. */
export function safeReturnTo(value: unknown): string {
  if (typeof value !== 'string' || !/^\/(?!\/)/.test(value) || /[\\\x00-\x1f\x7f]/.test(value)) return '/dashboard';
  const url = new URL(value, window.location.origin);
  return url.pathname.startsWith('//') ? '/dashboard' : url.pathname + url.search;
}

export interface DevSession {
  customerId: string;
  role: Lowercase<CustomerRole>;
  operator: boolean;
}

export interface ActingAs {
  customerId: string;
  reason: string;
  /** A saved support reason belongs to one verified signed home session. */
  homeScope?: string;
}

export function scopeKey(me: Me) {
  return JSON.stringify([me.subject, me.customerId, me.grantVersion, me.actingAs, [...me.roles].sort(), [...(me.permissions ?? [])].sort()]);
}

export function viewAs(customerId: string, reason: string): ActingAs {
  const text = reason.trim();
  if (!CUSTOMER_ID.test(customerId) || !text || text.length > 200 || /[\x00-\x1f\x7f]/.test(text)) {
    throw new Error('Provide a valid customer and a reason of up to 200 characters.');
  }
  return { customerId, reason: text };
}

function read<T>(storage: Storage | undefined, key: string): T | null {
  try {
    const raw = storage?.getItem(key);
    return raw ? (JSON.parse(raw) as T) : null;
  } catch {
    return null;
  }
}

function write(storage: Storage | undefined, key: string, value: unknown): void {
  try {
    if (value === null || value === undefined) storage?.removeItem(key);
    else storage?.setItem(key, JSON.stringify(value));
  } catch {
    // storage unavailable (private mode, blocked): the session is memory-only
  }
}

function local(): Storage | undefined {
  try {
    return window.localStorage;
  } catch {
    return undefined;
  }
}

function session(): Storage | undefined {
  try {
    return window.sessionStorage;
  } catch {
    return undefined;
  }
}

export function loadDevSession(): DevSession | null {
  const value = read<DevSession>(local(), DEV_KEY);
  if (!value || typeof value.customerId !== 'string' || !CUSTOMER_ID.test(value.customerId)
    || typeof value.operator !== 'boolean') return null;
  // Sessions saved before customer roles existed get read-only customer access.
  if (value.role === undefined) return { ...value, role: 'auditor' };
  return CUSTOMER_ROLES.some(role => role.toLowerCase() === value.role) ? value : null;
}

export function saveDevSession(value: DevSession | null): void {
  write(local(), DEV_KEY, value);
}

export function loadActingAs(): ActingAs | null {
  const value = read<ActingAs>(session(), ACTING_KEY);
  if (value === null) return null;
  try {
    if (typeof value.customerId === 'string' && typeof value.reason === 'string') {
      return { ...viewAs(value.customerId, value.reason), homeScope: value.homeScope };
    }
  } catch {
    // A legacy or broken value cannot authorize further operator reads.
  }
  saveActingAs(null);
  return null;
}

export function saveActingAs(value: ActingAs | null): void {
  write(session(), ACTING_KEY, value);
}

export function lastActivity(): number | null {
  const at = read<number>(session(), ACTIVITY_KEY);
  return typeof at === 'number' && at <= Date.now() ? at : null;
}

export function saveActivity(at: number | null): void {
  write(session(), ACTIVITY_KEY, at);
}

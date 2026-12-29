import { demoBase, isSharedDemo } from '../auth/demo';
import type {
  AccessLogEntry,
  AlertDetail,
  AlertFilter,
  AlertRow,
  AlertRule,
  AlertRuleRequest,
  AuditLogDetail,
  AuditLogFilter,
  AuditLogRow,
  ConsoleConfig,
  DryRun,
  Me,
  OperatorCustomer,
  PageFilter,
  PlatformStats,
  ReportFramework,
  ReportSummary,
  RuleDraft,
  RuleValidation,
  Stats,
} from './types';

/**
 * Thin fetch wrapper for the gateway's JSON API. Three things every call
 * needs handled once: the auth headers (a Cognito ID token as bearer, or
 * the dev headers when auth is open; the AuthContext supplies them
 * through {@link setAuthHeaders}), the one error shape the gateway
 * answers with ({@code {"error","message","fields"?}}, thrown as
 * ApiError; 401 as UnauthorizedError so the router can send the user to
 * sign in), and the rate limiter (a 429 is waited out for Retry-After
 * and retried once; the remaining budget is reported for the settings
 * page).
 */

export class ApiError extends Error {
  constructor(
    public readonly status: number,
    /** the gateway's machine-readable code, e.g. "validation" */
    public readonly code: string,
    message: string,
    public readonly fields: Record<string, string> = {},
  ) {
    super(message);
  }
}

export class UnauthorizedError extends ApiError {
  constructor() {
    super(401, 'unauthenticated', 'Your session has ended. Sign in again.');
  }
}

type HeaderProvider = (signal: AbortSignal) => Promise<Record<string, string>>;

const signedOut: HeaderProvider = async () => { throw new UnauthorizedError(); };
let authHeaders = signedOut;
let scope = new AbortController();
let onUnauthorized: () => void = () => {};

/** The AuthContext installs the provider; tests install their own. */
export function setAuthHeaders(provider: HeaderProvider = signedOut): void {
  // A retry, a slow token refresh or a report download must never outlive
  // the customer whose request it was.
  scope.abort();
  scope = new AbortController();
  authHeaders = provider;
  if (provider === signedOut) rateLimitRemaining = null;
}

/**
 * Called on every 401 before the error is thrown, whoever made the
 * request - a page load, a toggle, a download. The AuthContext installs
 * `sessionEnded` here, so the session ends the same way from every call
 * site rather than only from the ones that remembered to check.
 */
export function setUnauthorizedHandler(handler: () => void): void {
  onUnauthorized = handler;
}

let rateLimitRemaining: number | null = null;
const rateLimitListeners = new Set<(remaining: number | null) => void>();

export function getRateLimitRemaining(): number | null {
  return rateLimitRemaining;
}

export function onRateLimit(listener: (remaining: number | null) => void): () => void {
  rateLimitListeners.add(listener);
  return () => rateLimitListeners.delete(listener);
}

function noteRateLimit(response: Response): void {
  const header = response.headers.get('X-RateLimit-Remaining');
  if (header !== null) {
    rateLimitRemaining = Number(header);
    rateLimitListeners.forEach((l) => l(rateLimitRemaining));
  }
}

/** The longest a 429 is waited out before giving up on the retry. */
const MAX_RETRY_WAIT_MS = 5000;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Turns a failed response into the matching error; never returns. */
async function fail(response: Response, signal: AbortSignal, enforced: boolean): Promise<never> {
  if (response.status === 401) {
    onUnauthorized();
    throw new UnauthorizedError();
  }
  let code = 'request_failed';
  let message = `Request failed (${response.status}).`;
  let fields: Record<string, string> = {};
  try {
    const body = await response.json();
    if (body && typeof body.error === 'string') code = body.error;
    if (body && typeof body.message === 'string') message = body.message;
    if (body && body.fields && typeof body.fields === 'object') fields = body.fields;
  } catch {
    // non-JSON error body (a proxy, say) - keep the generic message
  }
  signal.throwIfAborted();
  // A denied grant can arrive without token renewal, e.g. after revocation.
  // A failed request to switch synthetic views leaves the local fixture intact.
  if (enforced && (response.status === 403 || code === 'authority_unavailable')) onUnauthorized();
  throw new ApiError(response.status, code, message, fields);
}

const privacy: RequestInit = {
  cache: 'no-store',
  // Only the isolated demo uses browser-managed HTTP authentication.
  get credentials(): RequestCredentials { return isSharedDemo() ? 'same-origin' : 'omit'; },
  redirect: 'error',
  mode: 'same-origin',
  referrerPolicy: 'no-referrer',
};

async function send(path: string, init: RequestInit, accept: string, provide = authHeaders) {
  const { signal } = scope;
  const url = demoBase() + path;
  async function authorize() {
    signal.throwIfAborted();
    try {
      return await provide(signal);
    } catch (error) {
      if (!signal.aborted && error instanceof UnauthorizedError) onUnauthorized();
      throw error;
    }
  }
  async function attempt() {
    // A silent renewal can change identity during Retry-After without
    // replacing the provider. Authorize each attempt in the original scope.
    const credentials = await authorize();
    signal.throwIfAborted();
    const headers: Record<string, string> = { Accept: accept, ...credentials };
    if (init.body) headers['Content-Type'] = 'application/json';
    const response = await fetch(url, { ...privacy, ...init, headers, signal });
    signal.throwIfAborted();
    noteRateLimit(response);
    return { response, enforced: !!credentials.Authorization };
  }
  let result = await attempt();
  if (result.response.status === 429) {
    const retryAfter = Number(result.response.headers.get('Retry-After') ?? '1');
    const wait = Math.min(Number.isFinite(retryAfter) ? retryAfter * 1000 : 1000, MAX_RETRY_WAIT_MS);
    await sleep(wait);
    result = await attempt();
  }
  signal.throwIfAborted();
  const { response, enforced } = result;
  if (!response.ok) await fail(response, signal, enforced);
  // A body can finish after silent renewal, before the next poll. Ask the
  // installed provider to verify any replacement token in the original view.
  // A candidate /me has its own token checks in AuthContext.verifyView.
  async function confirmScope() {
    signal.throwIfAborted();
    if (enforced && provide === authHeaders) await authorize();
    signal.throwIfAborted();
  }
  return { response, confirmScope };
}

async function request<T>(path: string, init: RequestInit = {}, provide?: HeaderProvider): Promise<T> {
  const { response, confirmScope } = await send(path, init, 'application/json', provide);
  const body = response.status === 204 ? undefined : await response.json();
  await confirmScope();
  return body as T;
}

function json(method: 'POST' | 'PUT', body: unknown): RequestInit {
  return { method, body: JSON.stringify(body) };
}

/** Builds "?a=1&b=2", dropping undefined/empty values so the URL stays clean. */
export function query(params: Record<string, string | number | boolean | undefined | null>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === '') continue;
    search.set(key, String(value));
  }
  const s = search.toString();
  return s ? `?${s}` : '';
}

// --- bootstrap ----------------------------------------------------------

/** Public; read before anyone is signed in, so no auth headers. */
export async function fetchConfig(): Promise<ConsoleConfig> {
  const response = await fetch('/config.json', { ...privacy, headers: { Accept: 'application/json' } });
  const config = response.ok ? await response.json() : null;
  if (typeof config?.authEnabled !== 'boolean') {
    throw new ApiError(response.status, 'config', 'The console configuration could not be loaded.');
  }
  return config;
}

/** Check a proposed sign-in or scope before installing it for all calls. */
export function fetchMe(provide?: HeaderProvider): Promise<Me> {
  return request('/api/v1/me', {}, provide);
}

// --- dashboard ----------------------------------------------------------

export function fetchStats(from: string, to: string): Promise<Stats> {
  return request(`/api/v1/stats${query({ from, to })}`);
}

// --- audit logs ---------------------------------------------------------

export function fetchAuditLogs(filter: AuditLogFilter = {}): Promise<AuditLogRow[]> {
  return request(`/api/v1/audit-logs${query({ ...filter })}`);
}

export function fetchAuditLog(eventId: string): Promise<AuditLogDetail> {
  return request(`/api/v1/audit-logs/${encodeURIComponent(eventId)}`);
}

export function fetchAccessLog(filter: PageFilter = {}): Promise<AccessLogEntry[]> {
  return request(`/api/v1/access-log${query({ ...filter })}`);
}

// --- alerts -------------------------------------------------------------

export function fetchAlerts(filter: AlertFilter = {}): Promise<AlertRow[]> {
  return request(`/api/v1/alerts${query({ ...filter })}`);
}

export function fetchAlert(alertId: string): Promise<AlertDetail> {
  return request(`/api/v1/alerts/${encodeURIComponent(alertId)}`);
}

// --- rules --------------------------------------------------------------

export function fetchRules(): Promise<AlertRule[]> {
  return request('/api/v1/alert-rules');
}

export function fetchRule(ruleId: string): Promise<AlertRule> {
  return request(`/api/v1/alert-rules/${encodeURIComponent(ruleId)}`);
}

export function createRule(body: AlertRuleRequest): Promise<AlertRule> {
  return request('/api/v1/alert-rules', json('POST', body));
}

export function updateRule(ruleId: string, body: AlertRuleRequest): Promise<AlertRule> {
  return request(`/api/v1/alert-rules/${encodeURIComponent(ruleId)}`, json('PUT', body));
}

export function deleteRule(ruleId: string): Promise<void> {
  return request(`/api/v1/alert-rules/${encodeURIComponent(ruleId)}`, { method: 'DELETE' });
}

export function validateRule(draft: RuleDraft): Promise<RuleValidation> {
  return request('/api/v1/alert-rules/validate', json('POST', draft));
}

export function dryRunRule(draft: RuleDraft, from: string, to: string): Promise<DryRun> {
  return request(`/api/v1/alert-rules/dry-run${query({ from, to })}`, json('POST', draft));
}

// --- reports ------------------------------------------------------------

export function fetchFrameworks(): Promise<ReportFramework[]> {
  return request('/api/v1/reports');
}

export function fetchReportSummary(framework: string, from: string, to: string): Promise<ReportSummary> {
  return request(`/api/v1/reports/${encodeURIComponent(framework)}/summary${query({ from, to })}`);
}

/** Use a browser-managed Blob instead of duplicating every event as a JS string. */
export async function downloadReport(framework: string, from: string, to: string, format: 'csv' | 'text' = 'text'): Promise<void> {
  const path = `/api/v1/reports/${encodeURIComponent(framework)}${query({ from, to, format })}`;
  const type = format === 'csv' ? 'text/csv' : 'text/plain';
  const { response, confirmScope } = await send(path, {}, `${type}, application/json`);
  if (response.headers.get('Content-Type')?.split(';')[0].trim().toLowerCase() !== type) {
    throw new ApiError(response.status, 'report', 'The gateway returned an unexpected report format.');
  }
  const blob = await response.blob();
  await confirmScope();
  const disposition = response.headers.get('Content-Disposition') ?? '';
  const filename = disposition.match(/filename="?([\w.-]+\.(?:txt|csv))"?(?:;|$)/i)?.[1];
  const ext = format === 'csv' ? '.csv' : '.txt';
  const link = document.createElement('a');
  const revoke = URL.revokeObjectURL.bind(URL);
  link.download = filename?.endsWith(ext) ? filename : `auditflow-report${ext}`;
  link.href = URL.createObjectURL(blob);
  try {
    link.click();
  } finally {
    setTimeout(() => revoke(link.href), 1000);
  }
}

// --- operator -----------------------------------------------------------

export function fetchOperatorCustomers(): Promise<OperatorCustomer[]> {
  return request('/api/v1/operator/customers');
}

export function fetchPlatformStats(from: string, to: string): Promise<PlatformStats> {
  return request(`/api/v1/operator/stats${query({ from, to })}`);
}

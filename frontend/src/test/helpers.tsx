import { render } from '@testing-library/react';
import { BrowserRouter, MemoryRouter } from 'react-router-dom';
import { vi } from 'vitest';
import App from '../App';
import { setAuthHeaders } from '../api/client';
import type { AlertRow, ConsoleConfig, Me, ReportCoverage, Stats } from '../api/types';
import { AuthProvider } from '../auth/AuthContext';
import { customerAccess } from '../auth/access';
import { demoBase } from '../auth/demo';
import { saveActingAs, saveDevSession, scopeKey, type DevSession } from '../auth/session';

export const DEV_CONFIG: ConsoleConfig = { authEnabled: false };
export const COGNITO_CONFIG: ConsoleConfig = {
  authEnabled: true,
  issuerUri: 'https://cognito-idp.us-east-1.amazonaws.com/us-east-1_TEST',
  clientId: 'client-1',
  hostedUiDomain: 'https://auditflow-test.auth.us-east-1.amazoncognito.com',
};

export const RESISTANCE: Me = {
  customerId: 'resistance', customerName: 'Resistance', subject: null,
  roles: ['USER', 'ADMIN'], permissions: ['PREVIEW_RULES', 'EXPORT_REPORTS', 'MANAGE_RULES'],
};
export const ANALYST: Me = { ...RESISTANCE, roles: ['USER', 'ANALYST'], permissions: ['PREVIEW_RULES', 'EXPORT_REPORTS'] };
export const AUDITOR: Me = { ...RESISTANCE, roles: ['USER', 'AUDITOR'], permissions: [] };
export const OPERATOR: Me = { ...AUDITOR, customerId: 'platform', customerName: 'AuditFlow', roles: ['USER', 'AUDITOR', 'OPERATOR'] };

const days = ['2026-09-01', '2026-09-02', '2026-09-03', '2026-09-04', '2026-09-05', '2026-09-06', '2026-09-07'];

export const STATS: Stats = {
  window: { from: '2026-09-01T00:00:00Z', to: '2026-09-08T00:00:00Z' },
  totals: { events: 1284, alerts: 12, undelivered: 1, critical: 3, anomalous: 7, users: 41 },
  previous: { events: 1100, alerts: 20, undelivered: 2, critical: 0, anomalous: 7, users: 38 },
  perDay: days.map((day, i) => ({
    day,
    events: 100 + i * 10,
    alerts: i === 3 ? 5 : 1,
    anomalous: 1,
    byRisk: { LOW: 60 + i * 10, MEDIUM: 30, HIGH: 9, CRITICAL: i === 3 ? 3 : 0 },
  })),
  perHour: [],
  byHourOfWeek: days.map((_, day) => Array.from({ length: 24 }, (_, hour) => day * 24 + hour < 108 ? 8 : 7)),
  byType: { AUTH_EVENT: 900, DATABASE_QUERY: 300, DATA_EXPORT: 84 },
  byRisk: { LOW: 900, MEDIUM: 300, HIGH: 81, CRITICAL: 3 },
  byControl: { 'SOC2:AC-2': 900, 'SOC2:IA-2': 850, 'GDPR:Art-30': 84 },
  topUsers: [
    { name: 'boris@example.com', count: 402 },
    { name: 'dana', count: 120 },
  ],
  topResources: [{ name: 'login', count: 900 }],
};

export const EMPTY_STATS: Stats = {
  ...STATS,
  totals: { events: 0, alerts: 0, undelivered: 0, critical: 0, anomalous: 0, users: 0 },
  previous: { events: 0, alerts: 0, undelivered: 0, critical: 0, anomalous: 0, users: 0 },
  perDay: days.map((day) => ({ day, events: 0, alerts: 0, anomalous: 0, byRisk: { LOW: 0, MEDIUM: 0, HIGH: 0, CRITICAL: 0 } })),
  byHourOfWeek: days.map(() => Array(24).fill(0)),
  byType: {},
  byRisk: { LOW: 0, MEDIUM: 0, HIGH: 0, CRITICAL: 0 },
  byControl: {},
  topUsers: [],
  topResources: [],
};

export const COVERED: ReportCoverage = {
  status: 'COMPLETE', confirmedThrough: '2026-09-08T00:00:00Z', expiredBefore: null,
  pendingCount: 0, lostCount: 0, setAside: 0, setAsideUndated: 0, conflictCount: 0, conflictsUndated: 0,
  interruptions: [], interruptionCount: 0, gapCount: 0, sourceCount: 1,
  sources: [{ sourceId: 'orders-db', kind: 'mysql', status: 'COMPLETE', gaps: [], gapCount: 0,
    coveredFrom: '2026-09-01T00:00:00Z', coveredThrough: '2026-09-08T00:00:00Z' }],
};

export const ALERTS: AlertRow[] = [
  {
    alertId: 'al-1',
    ruleId: 'r-1',
    ruleName: 'Failed login attempt',
    eventId: 'evt-9',
    evidenceVerified: true,
    evidenceKey: 'customer_id=resistance/login.jsonl',
    evidenceSha256: 'a'.repeat(64),
    triggeredAt: '2026-09-04T10:00:05Z',
    notifiedChannels: 'slack',
    ruleChannels: 'slack,email',
    delivery: 'PARTIAL',
    deliveredAt: '2026-09-04T10:00:06Z',
    event: { eventId: 'evt-9', userId: 'boris', sessionId: null, occurredAt: '2026-09-04T10:00:00Z', eventType: 'AUTH_EVENT', resource: 'login', action: 'LOGIN_FAILURE', riskLevel: 'MEDIUM', anomalous: false, controls: 'SOC2:AC-2' },
  },
  { alertId: 'al-2', ruleId: null, ruleName: null, eventId: 'evt-8', triggeredAt: '2026-09-03T10:00:05Z', notifiedChannels: null, ruleChannels: null, delivery: 'SUPPRESSED', deliveredAt: null, event: null,
    evidenceVerified: false, evidenceKey: null, evidenceSha256: null },
];

export function jsonResponse(body: unknown, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json', ...headers } });
}

export function noContent(): Response {
  return new Response(null, { status: 204 });
}

export type Handler = (url: URL, init?: RequestInit) => Response | Promise<Response>;

/**
 * Stubs fetch with a per-endpoint table keyed "METHOD /path" (the query
 * string is stripped for matching and handed to the handler as a URL so
 * a test can assert on it) and renders the app at the given route. A
 * dev session for `me` is stored first, the way a returning visitor
 * would have one; pass `me: null` to arrive anonymous. Anything not in
 * the table answers 404 in the gateway's error shape.
 */
export function renderApp(
  path: string,
  routes: Record<string, Handler> = {},
  options: { me?: Me | null; config?: ConsoleConfig; operator?: boolean; actingAs?: string | null; actingHome?: Me; browser?: boolean } = {},
) {
  const { me = RESISTANCE, config = DEV_CONFIG, operator = false, actingAs = null } = options;
  saveDevSession(me ? {
    customerId: me.customerId, role: (customerAccess(me).role ?? 'AUDITOR').toLowerCase() as DevSession['role'],
    operator: operator || me.roles.includes('OPERATOR'),
  } : null);
  saveActingAs(actingAs ? {
    customerId: actingAs, reason: 'Support ticket 123',
    homeScope: options.actingHome ? scopeKey(options.actingHome) : undefined,
  } : null);
  setAuthHeaders(async () => ({}));
  const table: Record<string, Handler> = {
    'GET /config.json': () => jsonResponse(config),
    'GET /api/v1/reports': () => jsonResponse([
      { id: 'SOC2', title: 'SOC 2', source: 'AICPA Trust Services Criteria', controls: [{ id: 'AC-2', title: 'Access' }, { id: 'IA-2', title: 'Identification' }] },
      { id: 'GDPR', title: 'GDPR', source: 'Regulation (EU) 2016/679', controls: [{ id: 'Art-30', title: 'Records' }] },
    ]),
    ...(me ? { 'GET /api/v1/me': () => jsonResponse(me) } : {}),
    ...routes,
  };
  const fetchMock = vi.fn(async (input: unknown, init?: RequestInit) => {
    const url = new URL(String(input), 'http://localhost');
    const key = `${init?.method ?? 'GET'} ${url.pathname}`;
    const handler = table[key];
    return handler ? handler(url, init) : jsonResponse({ error: 'not_found', message: `no stub for ${key}` }, 404);
  });
  vi.stubGlobal('fetch', fetchMock);

  // The guest proxy chooses a role using the browser path, independently of React Router.
  if (options.browser) window.history.replaceState(null, '', path);
  const app = <AuthProvider><App /></AuthProvider>;
  const view = render(options.browser
    ? <BrowserRouter basename={demoBase() || '/'}>{app}</BrowserRouter>
    : <MemoryRouter initialEntries={[path]}>{app}</MemoryRouter>);
  return { view, fetchMock };
}

/** The JSON body a stubbed handler was called with. */
export function bodyOf(init?: RequestInit): unknown {
  return init?.body ? JSON.parse(String(init.body)) : undefined;
}

/** The headers a stubbed handler was called with, lower-cased. */
export function headersOf(init?: RequestInit): Record<string, string> {
  const out: Record<string, string> = {};
  const headers = init?.headers as Record<string, string> | undefined;
  for (const [k, v] of Object.entries(headers ?? {})) out[k.toLowerCase()] = v;
  return out;
}

/** The URLs fetch was called with for a given method + path, in order. */
export function callsTo(fetchMock: ReturnType<typeof vi.fn>, method: string, pathname: string): URL[] {
  return fetchMock.mock.calls
    .map(([input, init]) => ({ url: new URL(String(input), 'http://localhost'), init: init as RequestInit | undefined }))
    .filter(({ url, init }) => (init?.method ?? 'GET') === method && url.pathname === pathname)
    .map(({ url }) => url);
}

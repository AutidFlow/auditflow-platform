import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { User, UserManager } from 'oidc-client-ts';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { downloadReport, fetchRules, updateRule, UnauthorizedError } from '../api/client';
import type { Me } from '../api/types';
import { PAGE_SIZE } from '../pages/AuditLogPage';
import { AUDITOR, COGNITO_CONFIG, OPERATOR, RESISTANCE, STATS, callsTo, headersOf, jsonResponse, renderApp } from './helpers';

const admin: Me = { ...RESISTANCE, subject: 'person-1' };

function identity(idToken: string) {
  return new User({
    id_token: idToken, access_token: 'synthetic', token_type: 'Bearer',
    profile: { iss: 'test', aud: 'test', exp: 4102444800, iat: 0, sub: 'person-1' },
  });
}

async function renewAs(next: Me | null) {
  const current = vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(identity('first'));
  const { fetchMock } = renderApp('/rules', {
    'GET /api/v1/me': (_, init) => headersOf(init).authorization === 'Bearer first'
      ? jsonResponse(admin) : next ? jsonResponse(next) : jsonResponse({ error: 'forbidden' }, 403),
    'GET /api/v1/alert-rules': () => jsonResponse([]),
    'GET /api/v1/alerts': () => jsonResponse([]),
  }, { config: COGNITO_CONFIG, me: null });
  await screen.findByText('No rules yet');
  current.mockResolvedValue(identity('second'));
  fetchMock.mockClear();
  return fetchMock;
}

describe('silent ID token renewal', () => {
  afterEach(() => { vi.restoreAllMocks(); });

  it.each([
    ['CSV', 'same'], ['CSV', 'changed'], ['CSV', 'denied'],
    ['JSON', 'same'], ['JSON', 'changed'], ['JSON', 'denied'],
  ])('checks the renewed grant before releasing a delayed %s body (%s)', async (format, grant) => {
    const current = vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(identity('first'));
    const save = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});
    const create = vi.fn(() => 'blob:report');
    vi.stubGlobal('URL', class extends URL {
      static createObjectURL = create;
      static revokeObjectURL = vi.fn();
    });
    const csv = format === 'CSV';
    let finish!: () => void;
    const rows = [{ eventId: 'evt-1', eventType: 'AUTH_EVENT', riskLevel: 'LOW', occurredAt: '2026-09-02T10:00:00Z',
      action: 'LOGIN', resource: 'pending-record', anomalous: false, controls: '' }];
    const held = new Response(new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(csv ? 'pending-record' : JSON.stringify(rows)));
        finish = () => controller.close();
      },
    }), { headers: { 'Content-Type': csv ? 'text/csv' : 'application/json' } });
    const { fetchMock } = renderApp(csv ? '/rules' : '/audit-log', {
      'GET /api/v1/me': (_, init) => {
        if (headersOf(init).authorization === 'Bearer first' || grant === 'same') return jsonResponse(admin);
        return grant === 'denied' ? jsonResponse({ error: 'forbidden' }, 403) : jsonResponse({ ...admin, grantVersion: '2' });
      },
      'GET /api/v1/alert-rules': () => jsonResponse([]),
      'GET /api/v1/alerts': () => jsonResponse([]),
      'GET /api/v1/audit-logs': () => held,
      'GET /api/v1/reports/SOC2': () => held,
    }, { config: COGNITO_CONFIG, me: null });
    if (csv) await screen.findByText('No rules yet');
    const download = csv ? downloadReport('SOC2', 'a', 'b', 'csv') : null;
    await waitFor(() => expect(held.bodyUsed).toBe(true));
    current.mockResolvedValue(identity('second'));
    await act(async () => {
      finish();
      if (download && grant !== 'same') await expect(download).rejects.toBeInstanceOf(UnauthorizedError);
      else await download;
    });
    if (grant !== 'same') {
      await screen.findByRole('button', { name: 'Sign in with Cognito' });
      expect(screen.queryByText('pending-record')).toBeNull();
    } else if (!csv) {
      await screen.findByText('pending-record');
    }
    expect(save).toHaveBeenCalledTimes(csv && grant === 'same' ? 1 : 0);
    expect(create).toHaveBeenCalledTimes(csv && grant === 'same' ? 1 : 0);
    expect(callsTo(fetchMock, 'GET', '/api/v1/me')).toHaveLength(2);
  });

  it.each([true, false])('rechecks a token replaced during a rate-limited edit (same scope %s)', async same => {
    const current = vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(identity('first'));
    const writes: string[] = [];
    const { fetchMock } = renderApp('/rules', {
      'GET /api/v1/me': (_, init) => jsonResponse(same || headersOf(init).authorization === 'Bearer first'
        ? admin : { ...admin, subject: 'person-2' }),
      'GET /api/v1/alert-rules': () => jsonResponse([]),
      'GET /api/v1/alerts': () => jsonResponse([]),
      'PUT /api/v1/alert-rules/r-1': (_, init) => {
        writes.push(headersOf(init).authorization);
        current.mockResolvedValue(identity('second'));
        return writes.length === 1 ? jsonResponse({}, 429, { 'Retry-After': '0' }) : jsonResponse({ ruleId: 'r-1' });
      },
    }, { config: COGNITO_CONFIG, me: null });
    await screen.findByText('No rules yet');
    fetchMock.mockClear();
    await act(async () => {
      const edit = updateRule('r-1', { name: 'pending edit' });
      if (same) await expect(edit).resolves.toMatchObject({ ruleId: 'r-1' });
      else await expect(edit).rejects.toBeInstanceOf(UnauthorizedError);
    });
    expect(writes).toEqual(same ? ['Bearer first', 'Bearer second'] : ['Bearer first']);
    expect(callsTo(fetchMock, 'GET', '/api/v1/me')).toHaveLength(1);
    if (!same) await screen.findByRole('button', { name: 'Sign in with Cognito' });
  });

  it.each([
    { ...admin, grantVersion: '2' },
    { ...admin, customerId: 'other' },
    { ...admin, subject: 'person-2' },
    { ...admin, actingAs: 'other' },
    { ...AUDITOR, subject: admin.subject },
    { ...admin, permissions: [] },
    null,
  ])('clears changed or refused access before sending a pending edit (%#)', async next => {
    const fetchMock = await renewAs(next);
    await act(async () => {
      await expect(updateRule('private-rule', { name: 'pending edit' })).rejects.toBeInstanceOf(UnauthorizedError);
    });
    await screen.findByRole('button', { name: 'Sign in with Cognito' });
    expect(fetchMock.mock.calls.map(([url]) => url)).toEqual(['/api/v1/me']);
    expect(headersOf(fetchMock.mock.calls[0][1]).authorization).toBe('Bearer second');
  });

  it.each(['changed', 'expired', 'retry', 'active', 'leave', 'during'])('checks the operator before sending a support reason (%s)', async mode => {
    const current = vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(identity('first'));
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/operator', {
      'GET /api/v1/me': (_, init) => {
        const headers = headersOf(init);
        const actingAs = headers['x-acting-customer-id'];
        if (mode === 'during' && !actingAs && headers.authorization === 'Bearer second') {
          current.mockResolvedValue(identity('third'));
        }
        if (mode === 'retry' && actingAs && headers.authorization === 'Bearer second') {
          current.mockResolvedValue(identity('third'));
          return jsonResponse({}, 429, { 'Retry-After': '0' });
        }
        const changed = headers.authorization === 'Bearer third'
          || (mode === 'changed' && headers.authorization === 'Bearer second');
        return jsonResponse({ ...OPERATOR, subject: changed ? 'person-2' : 'person-1', actingAs });
      },
      'GET /api/v1/operator/customers': () => jsonResponse([
        { customerId: 'acme', name: 'Acme', events24h: 1, events7d: 1, alerts7d: 0, rules: 0 },
      ]),
      'GET /api/v1/stats': () => jsonResponse(STATS),
      'GET /api/v1/alerts': () => jsonResponse([]),
    }, { config: COGNITO_CONFIG, me: null });
    await user.click(await screen.findByRole('button', { name: 'View as' }));
    await user.type(screen.getByLabelText('Reason for access'), 'Ticket 42');
    fetchMock.mockClear();
    current.mockResolvedValue(mode === 'expired' ? null : identity('second'));
    await user.click(screen.getByRole('button', { name: 'Open read-only view' }));
    if (mode === 'active' || mode === 'leave') {
      const back = await screen.findByRole('button', { name: 'Back to my view' });
      expect(sessionStorage.getItem('auditflow.actingAs')).toContain('Ticket 42');
      current.mockResolvedValue(identity('third'));
      if (mode === 'leave') await user.click(back);
      else await act(async () => { await expect(fetchRules()).rejects.toBeInstanceOf(UnauthorizedError); });
    }
    await screen.findByRole('button', { name: 'Sign in with Cognito' });
    expect(sessionStorage.getItem('auditflow.actingAs')).toBeNull();
    const headers = fetchMock.mock.calls.map(([, init]) => headersOf(init));
    const support = headers.filter(h => h['x-acting-customer-id'] || h['x-acting-reason']);
    if (mode === 'active' || mode === 'leave' || mode === 'retry') {
      expect(support.length).toBeGreaterThan(0);
      for (const h of support) expect(h).toMatchObject({
        authorization: 'Bearer second', 'x-acting-customer-id': 'acme', 'x-acting-reason': 'Ticket%2042',
      });
    } else expect(support).toEqual([]);
  });

  it('discards a saved reason before making requests as a different signed operator', async () => {
    vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(identity('second'));
    const { fetchMock } = renderApp('/rules', {
      'GET /api/v1/me': (_, init) => jsonResponse({
        ...OPERATOR, subject: 'person-2', actingAs: headersOf(init)['x-acting-customer-id'],
      }),
      'GET /api/v1/alert-rules': () => jsonResponse([]),
    }, { config: COGNITO_CONFIG, me: null, actingAs: 'acme', actingHome: { ...OPERATOR, subject: 'person-1' } });
    await screen.findByRole('button', { name: 'Sign in with Cognito' });
    for (const [, init] of fetchMock.mock.calls) {
      expect(headersOf(init)['x-acting-reason']).toBeUndefined();
      expect(headersOf(init)['x-acting-customer-id']).toBeUndefined();
    }
    expect(sessionStorage.getItem('auditflow.actingAs')).toBeNull();
  });

  it.each([[403, 'forbidden'], [503, 'authority_unavailable']] as const)(
    'clears the open console on a %i grant refusal without token renewal', async (status, error) => {
      vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(identity('current'));
      let revoked = false;
      const { fetchMock } = renderApp('/rules', {
        'GET /api/v1/me': () => revoked ? jsonResponse({ error }, status) : jsonResponse(admin),
        'GET /api/v1/alert-rules': () => jsonResponse([]),
        'GET /api/v1/alerts': () => jsonResponse([]),
      }, { config: COGNITO_CONFIG, me: null });
      await screen.findByText('No rules yet');
      revoked = true;
      fireEvent.focus(window);
      await screen.findByRole('button', { name: 'Sign in with Cognito' });
      expect(screen.queryByText('No rules yet')).toBeNull();
      expect(callsTo(fetchMock, 'GET', '/api/v1/me')).toHaveLength(2);
      await act(async () => {
        await expect(updateRule('private-rule', { name: 'not sent' })).rejects.toBeInstanceOf(UnauthorizedError);
      });
      expect(callsTo(fetchMock, 'PUT', '/api/v1/alert-rules/private-rule')).toHaveLength(0);
    });

  it('clears active support rows and aborts pending reads when the next page cannot be recorded', async () => {
    vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(identity('current'));
    const user = userEvent.setup();
    const rows = Array.from({ length: PAGE_SIZE }, (_, i) => ({
      eventId: 'evt-' + i, eventType: 'AUTH_EVENT', riskLevel: 'LOW', occurredAt: '2026-09-02T10:00:00Z',
      action: 'LOGIN', resource: 'protected-' + i, anomalous: false, controls: '',
    }));
    let finish!: (response: Response) => void;
    const pending = new Promise<Response>(resolve => { finish = resolve; });
    let signal: AbortSignal | null | undefined;
    const { fetchMock } = renderApp('/audit-log?event=evt-0', {
      'GET /api/v1/me': (_, init) => jsonResponse({
        ...OPERATOR, subject: 'person-1', actingAs: headersOf(init)['x-acting-customer-id'], permissions: [],
      }),
      'GET /api/v1/audit-logs': url => url.searchParams.has('olderThan')
        ? jsonResponse({ error: 'authority_unavailable' }, 503) : jsonResponse(rows),
      'GET /api/v1/audit-logs/evt-0': (_, init) => {
        signal = init?.signal;
        return pending;
      },
    }, { config: COGNITO_CONFIG, me: null, actingAs: 'acme', actingHome: { ...OPERATOR, subject: 'person-1' } });
    await screen.findByRole('dialog', { name: 'Event' });
    await user.keyboard('{Escape}');
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    await screen.findByText('protected-0');
    expect(signal?.aborted).toBe(false);
    await user.click(screen.getByRole('button', { name: 'Load older' }));
    await screen.findByRole('button', { name: 'Sign in with Cognito' });
    expect(signal?.aborted).toBe(true);
    expect(callsTo(fetchMock, 'GET', '/api/v1/me')).toHaveLength(2);
    expect(callsTo(fetchMock, 'GET', '/api/v1/audit-logs')).toHaveLength(2);
    expect(sessionStorage.getItem('auditflow.actingAs')).toBeNull();
    expect(screen.queryByText('protected-0')).toBeNull();
    await act(async () => { finish(jsonResponse({ event: { ...rows[0], resource: 'late-record' }, alerts: [] })); });
    expect(screen.queryByText('late-record')).toBeNull();
    expect(screen.getByRole('button', { name: 'Sign in with Cognito' })).toBeInTheDocument();
  });

  it('ends the session on a protected request denied by the gateway, even with an unchanged ID token', async () => {
    vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(identity('current'));
    const { fetchMock } = renderApp('/rules', {
      'GET /api/v1/me': () => jsonResponse(admin),
      'GET /api/v1/alert-rules': () => jsonResponse([]),
      'GET /api/v1/alerts': () => jsonResponse([]),
      'PUT /api/v1/alert-rules/r-1': () => jsonResponse({ error: 'forbidden' }, 403),
    }, { config: COGNITO_CONFIG, me: null });
    await screen.findByText('No rules yet');
    await act(async () => {
      await expect(updateRule('r-1', { name: 'edit' })).rejects.toMatchObject({ status: 403 });
    });
    await screen.findByRole('button', { name: 'Sign in with Cognito' });
    expect(callsTo(fetchMock, 'PUT', '/api/v1/alert-rules/r-1')).toHaveLength(1);
  });

  it('keeps an unchanged scope across renewal and checks the new token only once for sequential requests', async () => {
    const fetchMock = await renewAs({ ...admin, permissions: [...admin.permissions].reverse() });
    await fetchRules();
    await fetchRules();
    expect(callsTo(fetchMock, 'GET', '/api/v1/me')).toHaveLength(1);
    expect(callsTo(fetchMock, 'GET', '/api/v1/alert-rules')).toHaveLength(2);
    for (const [, init] of fetchMock.mock.calls) expect(headersOf(init).authorization).toBe('Bearer second');
  });
});

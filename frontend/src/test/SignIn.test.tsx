import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { User, UserManager } from 'oidc-client-ts';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ANALYST, AUDITOR, COGNITO_CONFIG, RESISTANCE, STATS, callsTo, headersOf, jsonResponse, renderApp } from './helpers';

describe('sign-in', () => {
  afterEach(() => { vi.restoreAllMocks(); });

  it('sends an anonymous visitor to the dev sign-in page and back after', async () => {
    const user = userEvent.setup();
    let meCalls = 0;
    const { fetchMock } = renderApp(
      '/dashboard?range=30d',
      {
        'GET /api/v1/me': (_url, init) => {
          meCalls++;
          // the first call is the guard; the dev headers must be on it
          expect(headersOf(init)['x-customer-id']).toBe('resistance');
          expect(headersOf(init)['x-roles']).toBe('auditor');
          return jsonResponse(AUDITOR);
        },
        'GET /api/v1/stats': () => jsonResponse(STATS),
        'GET /api/v1/alerts': () => jsonResponse([]),
      },
      { me: null },
    );

    expect(await screen.findByRole('button', { name: 'Continue' })).toBeInTheDocument();
    expect(screen.getByText(/local development/i)).toBeInTheDocument();
    expect(screen.getByRole('combobox', { name: 'Customer role' })).toHaveValue('auditor');
    await user.type(screen.getByLabelText('Customer id'), 'resistance');
    await user.click(screen.getByRole('button', { name: 'Continue' }));

    expect(await screen.findByRole('heading', { name: 'Dashboard' })).toBeInTheDocument();
    await screen.findByText('1,284');
    expect(meCalls).toBeGreaterThan(0);
    // the range in the URL survived the round trip through sign-in
    expect(callsTo(fetchMock, 'GET', '/api/v1/stats')[0]).toBeTruthy();
    expect(screen.getByText('Last 30 days', { exact: false })).toBeInTheDocument();
  });

  it.each([
    { role: 'admin', me: RESISTANCE, operator: false },
    { role: 'analyst', me: ANALYST, operator: true },
    { role: 'auditor', me: AUDITOR, operator: true },
  ])('sends $role and the independent operator choice ($operator) on every dev request', async ({ role, me, operator }) => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp(
      '/dashboard',
      {
        'GET /api/v1/me': () => jsonResponse({ ...me, roles: operator ? [...me.roles, 'OPERATOR'] : me.roles }),
        'GET /api/v1/stats': () => jsonResponse(STATS),
        'GET /api/v1/alerts': () => jsonResponse([]),
      },
      { me: null },
    );

    await user.type(await screen.findByLabelText('Customer id'), 'resistance');
    await user.selectOptions(screen.getByLabelText('Customer role'), role);
    if (operator) await user.click(screen.getByLabelText(/platform operator/i));
    await user.click(screen.getByRole('button', { name: 'Continue' }));

    await screen.findByText('1,284');
    expect(JSON.parse(localStorage.getItem('auditflow.devSession')!)).toEqual({ customerId: 'resistance', role, operator });
    for (const [url, init] of fetchMock.mock.calls) {
      if (String(url).startsWith('/api/')) expect(headersOf(init)['x-roles']).toBe(role + (operator ? ',operator' : ''));
    }
    expect(!!screen.queryByRole('link', { name: 'Operator' })).toBe(operator);
  });

  it('a blank customer id is refused without a request', async () => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/sign-in', {}, { me: null });
    await user.click(await screen.findByRole('button', { name: 'Continue' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Enter a customer id');
    expect(callsTo(fetchMock, 'GET', '/api/v1/me')).toHaveLength(0);
  });

  it('shows the Cognito door when the gateway enforces auth', async () => {
    renderApp('/dashboard', {}, { me: null, config: COGNITO_CONFIG });
    expect(await screen.findByRole('button', { name: 'Sign in with Cognito' })).toBeInTheDocument();
    expect(screen.queryByLabelText('Customer id')).not.toBeInTheDocument();
    expect(screen.queryByLabelText('Customer role')).not.toBeInTheDocument();
    expect(screen.queryByLabelText(/platform operator/i)).not.toBeInTheDocument();
  });

  it('uses the Cognito identity and verified permissions even with a stored local admin', async () => {
    vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(new User({
      id_token: 'synthetic', access_token: 'synthetic', token_type: 'Bearer',
      profile: { iss: 'test', aud: 'test', exp: 4102444800, iat: 0, sub: 'reader' },
    }));
    const { fetchMock } = renderApp('/rules?new=1', {
      'GET /api/v1/me': () => jsonResponse(AUDITOR),
      'GET /api/v1/alerts': () => jsonResponse([]),
      'GET /api/v1/alert-rules': () => jsonResponse([]),
    }, { config: COGNITO_CONFIG, me: RESISTANCE });
    expect(await screen.findByText('No rules yet')).toBeInTheDocument();
    expect(screen.queryByRole('dialog')).toBeNull();
    expect(screen.queryByLabelText('Customer role')).toBeNull();
    for (const [url, init] of fetchMock.mock.calls) {
      if (String(url).startsWith('/api/')) expect(headersOf(init)).toEqual({ accept: 'application/json', authorization: 'Bearer synthetic' });
    }
  });

  it('retains filters in a fresh anonymous deep link', async () => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/audit-log?userId=visitor&q=export', {
      'GET /api/v1/me': () => jsonResponse(RESISTANCE),
      'GET /api/v1/audit-logs': () => jsonResponse([]),
    }, { me: null });
    await user.type(await screen.findByLabelText('Customer id'), 'resistance');
    await user.click(screen.getByRole('button', { name: 'Continue' }));
    await waitFor(() => {
      const [query] = callsTo(fetchMock, 'GET', '/api/v1/audit-logs');
      expect(query.searchParams.get('userId')).toBe('visitor');
      expect(query.searchParams.get('q')).toBe('export');
    });
  });

  it.each(['me', 'audit-logs'])('discards the prior customer’s URL after a 401 from %s', async endpoint => {
    const user = userEvent.setup();
    const expired = () => jsonResponse({ error: 'unauthenticated', message: 'expired' }, 401);
    const { fetchMock } = renderApp('/audit-log?range=30d&userId=prior-user&q=prior-search&event=prior-event', {
      'GET /api/v1/me': (_url, init) => {
        if (headersOf(init)['x-customer-id'] === 'acme') {
          return jsonResponse({ ...RESISTANCE, customerId: 'acme', customerName: 'Acme' });
        }
        return endpoint === 'me' ? expired() : jsonResponse(RESISTANCE);
      },
      'GET /api/v1/audit-logs': expired,
      'GET /api/v1/stats': () => jsonResponse(STATS),
      'GET /api/v1/alerts': () => jsonResponse([]),
    });
    const field = await screen.findByLabelText('Customer id');
    expect(callsTo(fetchMock, 'GET', '/api/v1/' + endpoint)).toHaveLength(1);
    expect(localStorage.getItem('auditflow.devSession')).toBeNull();
    expect(sessionStorage.getItem('auditflow.actingAs')).toBeNull();
    fetchMock.mockClear();
    await user.type(field, 'acme');
    await user.click(screen.getByRole('button', { name: 'Continue' }));
    expect(await screen.findByRole('heading', { name: 'Dashboard' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Dashboard' })).toHaveAttribute('href', '/dashboard?range=30d');
    expect(fetchMock.mock.calls.some(([input]) => String(input).includes('prior-'))).toBe(false);
  });

  it('omits an expired Cognito session’s alert ID from the sign-in redirect', async () => {
    const user = userEvent.setup();
    vi.spyOn(UserManager.prototype, 'getUser').mockResolvedValue(new User({
      access_token: 'synthetic', token_type: 'Bearer', expires_at: 1,
      profile: { iss: 'test', aud: 'test', exp: 1, iat: 0, sub: 'previous' },
    }));
    vi.spyOn(UserManager.prototype, 'signinSilent').mockRejectedValue(new Error('Expired'));
    const redirect = vi.spyOn(UserManager.prototype, 'signinRedirect').mockResolvedValue(undefined);
    renderApp('/alerts/prior-alert?range=24h', {}, { me: null, config: COGNITO_CONFIG });
    await user.click(await screen.findByRole('button', { name: 'Sign in with Cognito' }));
    expect(redirect).toHaveBeenCalledWith({ state: { returnTo: '/dashboard?range=24h' } });
  });

  it('only remembers a dev sign-in after the gateway accepts it', async () => {
    const user = userEvent.setup();
    renderApp('/sign-in', {
      'GET /api/v1/me': () => jsonResponse({ error: 'bad_request', message: 'Invalid customer' }, 400),
    }, { me: null });
    await user.type(await screen.findByLabelText('Customer id'), 'invalid');
    await user.click(screen.getByRole('button', { name: 'Continue' }));
    expect(await screen.findByRole('alert')).toBeInTheDocument();
    expect(localStorage.getItem('auditflow.devSession')).toBeNull();
  });

  it('a stale view-as that now answers 403 is dropped instead of ending the session', async () => {
    let calls = 0;
    const { fetchMock } = renderApp(
      '/audit-log?q=prior-filter&event=prior-id&range=7d',
      {
        'GET /api/v1/me': (_url, init) => {
          calls++;
          return headersOf(init)['x-acting-customer-id']
            ? jsonResponse({ error: 'forbidden', message: 'only operators may act as another customer' }, 403)
            : jsonResponse(RESISTANCE);
        },
        'GET /api/v1/stats': () => jsonResponse(STATS),
        'GET /api/v1/alerts': () => jsonResponse([]),
      },
      { actingAs: 'acme' },
    );

    expect(await screen.findByRole('heading', { name: 'Dashboard' })).toBeInTheDocument();
    expect(calls).toBe(2);
    expect(fetchMock.mock.calls.some(([input]) => String(input).includes('prior-'))).toBe(false);
    expect(sessionStorage.getItem('auditflow.actingAs')).toBeNull();
  });

  it('sign out forgets the dev session', async () => {
    const user = userEvent.setup();
    renderApp('/dashboard', {
      'GET /api/v1/stats': () => jsonResponse(STATS),
      'GET /api/v1/alerts': () => jsonResponse([]),
    });
    await screen.findByRole('heading', { name: 'Dashboard' });
    await user.click(screen.getByRole('button', { name: 'Sign out' }));
    await waitFor(() => expect(screen.getByLabelText('Customer id')).toHaveValue(''));
    expect(localStorage.getItem('auditflow.devSession')).toBeNull();
    vi.useRealTimers();
  });
});

import { fireEvent, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { ANALYST, AUDITOR, COGNITO_CONFIG, COVERED, OPERATOR, RESISTANCE, STATS, callsTo, headersOf, jsonResponse, renderApp } from './helpers';

const visitor = { ...ANALYST, customerId: 'helios-payments', customerName: 'Helios Payments' };
const auditor = { ...AUDITOR, customerId: visitor.customerId, customerName: visitor.customerName };

describe('password-protected synthetic demo', () => {
  const marker = document.createElement('meta');
  marker.name = 'auditflow-demo';
  marker.content = 'helios-payments';
  beforeEach(() => { document.head.append(marker); });
  afterEach(() => {
    marker.remove();
    window.history.replaceState(null, '', '/');
  });

  it('uses only browser-managed same-origin credentials and ignores a stored operator session', async () => {
    const { fetchMock } = renderApp('/sign-in', {
      'GET /api/v1/me': () => jsonResponse(visitor),
      'GET /api/v1/stats': () => jsonResponse(STATS),
      'GET /api/v1/alerts': () => jsonResponse([]),
    }, { me: OPERATOR, actingAs: 'resistance' });

    expect(await screen.findByRole('heading', { name: 'Dashboard' })).toBeVisible();
    expect(screen.getByText('Synthetic demo')).toBeVisible();
    const views = within(screen.getByRole('navigation', { name: 'Demo view' }));
    expect(views.getByRole('link', { current: 'page' })).toHaveTextContent('Analyst');
    expect(views.getByRole('link', { name: 'Auditor' })).toHaveAttribute('href', '/auditor/dashboard');
    expect(screen.queryByLabelText('Customer role')).toBeNull();
    expect(screen.queryByRole('link', { name: /Settings|Operator/ })).toBeNull();
    expect(screen.queryByRole('button', { name: /Sign out|Continue/ })).toBeNull();
    for (const [, init] of fetchMock.mock.calls) {
      expect(init).toMatchObject({ credentials: 'same-origin', mode: 'same-origin', redirect: 'error', cache: 'no-store' });
      expect(headersOf(init)).toEqual({ accept: 'application/json' });
    }
  });

  it.each([
    ANALYST, auditor, { ...visitor, actingAs: 'resistance' },
    { ...visitor, roles: [...visitor.roles, 'OPERATOR'] }, { ...visitor, roles: ['USER', 'ADMIN'] },
    { ...visitor, permissions: RESISTANCE.permissions }, { ...visitor, permissions: undefined },
    { ...visitor, permissions: ['PREVIEW_RULES', 'MANAGE_RULES'] },
  ])(
    'refuses an unexpected gateway scope %#', async me => {
      const { fetchMock } = renderApp('/dashboard', { 'GET /api/v1/me': () => jsonResponse(me) });
      expect(await screen.findByRole('alert')).toHaveTextContent('The console could not start');
      expect(fetchMock).toHaveBeenCalledTimes(2);
    });

  it.each(['/auditor', '/auditor/'])('opens %s on the auditor dashboard despite stored operator credentials', async path => {
    const { fetchMock } = renderApp(path, {
      'GET /auditor/api/v1/me': () => jsonResponse(auditor),
      'GET /auditor/api/v1/stats': () => jsonResponse(STATS),
      'GET /auditor/api/v1/alerts': () => jsonResponse([]),
    }, { browser: true, me: OPERATOR, actingAs: 'resistance' });
    expect(await screen.findByRole('heading', { name: 'Dashboard' })).toBeVisible();
    expect(window.location.pathname).toBe('/auditor/dashboard');
    const views = within(screen.getByRole('navigation', { name: 'Demo view' }));
    expect(views.getByRole('link', { current: 'page' })).toHaveTextContent('Auditor');
    expect(views.getByRole('link', { name: 'Analyst' })).toHaveAttribute('href', '/dashboard');
    expect(screen.queryByRole('link', { name: /Settings|Operator|Admin/ })).toBeNull();
    expect(screen.queryByLabelText('Customer role')).toBeNull();
    expect(callsTo(fetchMock, 'GET', '/config.json')).toHaveLength(1);
    for (const [url, init] of fetchMock.mock.calls) {
      expect(url).toMatch(/^\/(config\.json$|auditor\/api\/v1\/)/);
      expect(init?.credentials).toBe('same-origin');
      expect(headersOf(init)).toEqual({ accept: 'application/json' });
    }
  });

  it.each([
    visitor, AUDITOR, { ...auditor, actingAs: 'resistance' }, { ...auditor, actingAsName: 'Resistance' },
    { ...auditor, roles: ['AUDITOR'] }, { ...auditor, roles: ['USER', 'ADMIN'] },
    { ...auditor, roles: [...auditor.roles, 'OPERATOR'] }, { ...auditor, permissions: undefined },
    { ...auditor, permissions: ['EXPORT_REPORTS'] }, { ...auditor, permissions: ['PREVIEW_RULES'] },
  ])('stops before reading any data on an unexpected auditor scope %#', async me => {
    const { fetchMock } = renderApp('/auditor/rules', {
      'GET /auditor/api/v1/me': () => jsonResponse(me),
    }, { browser: true });
    expect(await screen.findByRole('alert')).toHaveTextContent('The console could not start');
    expect(fetchMock.mock.calls.map(([url]) => url)).toEqual(['/config.json', '/auditor/api/v1/me']);
  });

  it('keeps auditor navigation in scope and never offers rule previews, edits or exports', async () => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/auditor/rules?new=1&condition=anomalous&range=30d#draft', {
      'GET /auditor/api/v1/me': () => jsonResponse(auditor),
      'GET /auditor/api/v1/alerts': () => jsonResponse([]),
      'GET /auditor/api/v1/alert-rules': () => jsonResponse([{
        customerId: auditor.customerId, ruleId: 'r-1', name: 'Exports', enabled: true, notificationChannels: [],
      }]),
      'GET /auditor/api/v1/reports': () => jsonResponse([{ id: 'SOC2', title: 'SOC 2', controls: [] }]),
      'GET /auditor/api/v1/reports/SOC2/summary': () => jsonResponse({ events: 0, title: 'SOC 2', controls: [], coverage: COVERED }),
      'GET /auditor/api/v1/audit-logs': () => jsonResponse([]),
    }, { browser: true });
    expect(await screen.findByRole('table', { name: 'Alert rules' })).toHaveTextContent('Exports');
    expect(screen.getByText(/Read-only access\. Review/)).toBeVisible();
    expect(screen.queryByRole('dialog')).toBeNull();
    expect(screen.queryByRole('checkbox')).toBeNull();
    expect(screen.queryByRole('button', { name: /New rule|Edit|Delete|Preview|Test a rule/ })).toBeNull();
    expect(screen.getByRole('link', { name: 'Analyst' })).toHaveAttribute('href', '/rules');
    await user.click(screen.getByRole('link', { name: 'Reports' }));
    await screen.findByRole('table', { name: 'By control' });
    expect(window.location.pathname).toBe('/auditor/reports');
    expect(screen.getByText('Summary only')).toBeVisible();
    expect(screen.queryByRole('button', { name: /Download/ })).toBeNull();
    expect(screen.getByRole('link', { name: 'Analyst' })).toHaveAttribute('href', '/reports');
    await user.click(screen.getByRole('link', { name: 'Audit log' }));
    expect(await screen.findByText('No events in this window')).toBeVisible();
    expect(screen.queryByRole('button', { name: 'Export CSV' })).toBeNull();
    expect(callsTo(fetchMock, 'GET', '/auditor/api/v1/reports/SOC2')).toHaveLength(0);
    expect(fetchMock.mock.calls.every(([, init]) => !init?.method)).toBe(true);
  });

  it('does not activate guest mode on an ordinary console with an auditor path', async () => {
    marker.remove();
    const { fetchMock } = renderApp('/auditor/reports', {
      'GET /api/v1/stats': () => jsonResponse(STATS),
      'GET /api/v1/alerts': () => jsonResponse([]),
    }, { browser: true, me: AUDITOR });
    expect(await screen.findByRole('heading', { name: 'Dashboard' })).toBeVisible();
    expect(screen.queryByRole('navigation', { name: 'Demo view' })).toBeNull();
    expect(screen.getByRole('link', { name: 'Settings' })).toBeVisible();
    expect(callsTo(fetchMock, 'GET', '/api/v1/me')).toHaveLength(1);
    expect(fetchMock.mock.calls.every(([, init]) => init?.credentials === 'omit')).toBe(true);
  });

  it('refuses an enforced-auth gateway', async () => {
    const { fetchMock } = renderApp('/dashboard', {}, { config: COGNITO_CONFIG });
    expect(await screen.findByRole('alert')).toHaveTextContent('The console could not start');
    expect(fetchMock).toHaveBeenCalledOnce();
  });

  it('allows the fixed analyst to request exports using only the demo proxy credentials', async () => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/reports?framework=SOC2&next=//example.test#details', {
      'GET /api/v1/me': () => jsonResponse(visitor),
      'GET /api/v1/reports/SOC2/summary': () => jsonResponse({ events: 0, title: 'SOC 2', controls: [], coverage: COVERED }),
      'GET /api/v1/reports/SOC2': () => jsonResponse({ message: 'Export unavailable' }, 503),
    }, { me: OPERATOR });
    await screen.findByRole('table', { name: 'By control' });
    expect(screen.getByRole('link', { name: 'Auditor' })).toHaveAttribute('href', '/auditor/reports');
    await user.click(screen.getByRole('button', { name: 'Download CSV' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Export unavailable');
    expect(callsTo(fetchMock, 'GET', '/api/v1/reports/SOC2')).toHaveLength(1);
    const [, init] = fetchMock.mock.calls.at(-1)!;
    expect(init?.credentials).toBe('same-origin');
    expect(headersOf(init)).toEqual({ accept: 'text/csv, application/json' });
  });

  it('allows rule previews without exposing mutation controls or submitting changes', async () => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/rules', {
      'GET /api/v1/me': () => jsonResponse(visitor),
      'GET /api/v1/alerts': () => jsonResponse([]),
      'GET /api/v1/alert-rules': () => jsonResponse([{
        customerId: visitor.customerId, ruleId: 'r-1', name: 'Exports', enabled: true, notificationChannels: [],
      }]),
      'POST /api/v1/alert-rules/dry-run': () => jsonResponse({ matched: 1, scanned: 3, complete: true, sample: [] }),
    }, { me: null });
    await user.click(await screen.findByRole('button', { name: 'Preview' }));
    const dialog = screen.getByRole('dialog', { name: 'Test a rule' });
    expect(screen.queryByRole('button', { name: /Delete|Edit|Create rule|Save changes/ })).toBeNull();
    expect(screen.queryByRole('checkbox')).toBeNull();
    fireEvent.submit(dialog.querySelector('form')!);
    await user.click(within(dialog).getByRole('button', { name: 'Dry run' }));
    expect(await within(dialog).findByText(/Would have matched/)).toBeVisible();
    expect(fetchMock.mock.calls.filter(([, init]) => init?.method).map(([url]) => String(url).split('?')[0]))
      .toEqual(['/api/v1/alert-rules/dry-run']);
  });
});

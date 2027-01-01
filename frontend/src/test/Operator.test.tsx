import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import type { OperatorCustomer, PlatformStats } from '../api/types';
import { OPERATOR, RESISTANCE, STATS, callsTo, headersOf, jsonResponse, renderApp } from './helpers';

const CUSTOMERS: OperatorCustomer[] = [
  { customerId: 'acme', name: 'Acme Corp', events24h: 3, events7d: 40, alerts7d: 2, rules: 5, lastEventAt: '2026-09-08T10:00:00Z' },
  { customerId: 'resistance', name: null, events24h: 9, events7d: 7, alerts7d: 1, rules: 1, lastEventAt: '2026-09-08T09:00:00Z' },
  { customerId: 'quiet', name: 'Quiet Co', events24h: 0, events7d: 0, alerts7d: 0, rules: 0, lastEventAt: null },
];

const PLATFORM: PlatformStats = {
  window: { from: '2026-09-01T00:00:00Z', to: '2026-09-08T00:00:00Z' },
  totals: { events: 47, alerts: 3, customers: 2 },
  perDay: ['2026-09-01', '2026-09-02'].map((day, i) => ({ day, events: i === 0 ? 40 : 7, alerts: i, eventsByCustomer: (i === 0 ? { acme: 40 } : { resistance: 7 }) as Record<string, number> })),
  topCustomers: [
    { customerId: 'acme', name: 'Acme Corp', events: 40, alerts: 2 },
    { customerId: 'resistance', name: null, events: 7, alerts: 1 },
  ],
  byCustomer: { acme: 'Acme Corp', resistance: null },
};

describe('operator', () => {
  it('opens only platform pages until an operator without a customer role requests support access', async () => {
    const { fetchMock } = renderApp('/audit-log?userId=prior', {
      'GET /api/v1/me': () => jsonResponse({ ...OPERATOR, roles: ['USER', 'OPERATOR'] }),
      'GET /api/v1/operator/stats': () => jsonResponse(PLATFORM),
      'GET /api/v1/operator/customers': () => jsonResponse(CUSTOMERS),
    }, { me: OPERATOR });
    await screen.findByRole('table', { name: 'Customers' });
    expect(screen.queryByRole('link', { name: 'Audit log' })).toBeNull();
    expect(screen.queryByRole('link', { name: 'Reports' })).toBeNull();
    expect(screen.queryByText('Auditor')).toBeNull();
    expect(callsTo(fetchMock, 'GET', '/api/v1/audit-logs')).toHaveLength(0);
    expect(callsTo(fetchMock, 'GET', '/api/v1/stats')).toHaveLength(0);
  });

  it('shows the platform and every customer, sortable and searchable', async () => {
    const user = userEvent.setup();
    renderApp(
      '/operator?range=7d',
      {
        'GET /api/v1/operator/stats': () => jsonResponse(PLATFORM),
        'GET /api/v1/operator/customers': () => jsonResponse(CUSTOMERS),
      },
      { me: OPERATOR },
    );

    expect(await screen.findByRole('heading', { name: 'Operator' })).toBeInTheDocument();
    expect((await screen.findByText('Active customers', { selector: '.stat-label' })).parentElement).toHaveTextContent('2');
    expect(screen.getByRole('img', { name: /events per day by customer over 2 days: 47 events from 2 customers/i })).toBeInTheDocument();

    const table = await screen.findByRole('table', { name: 'Customers' });
    let rows = within(table).getAllByRole('row');
    expect(rows).toHaveLength(4);
    expect(within(rows[1]).getByText('Acme Corp')).toBeInTheDocument();
    expect(within(rows[2]).getByText('not registered')).toBeInTheDocument();
    expect(within(rows[3]).getByText('never')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Events 24h' }));
    rows = within(table).getAllByRole('row');
    expect(within(rows[1]).getByText('resistance', { selector: '.rule-name' })).toBeInTheDocument();

    await user.type(screen.getByLabelText('Find a customer'), 'quiet');
    rows = within(table).getAllByRole('row');
    expect(rows).toHaveLength(2);
    expect(within(rows[1]).getByText('Quiet Co')).toBeInTheDocument();
  });

  it('"view as" switches the console to that customer and lands on their dashboard', async () => {
    const user = userEvent.setup();
    const acting: (string | undefined)[] = [];
    const reasons: string[] = [];
    const { fetchMock } = renderApp(
      '/operator?range=30d',
      {
        'GET /api/v1/me': (_url, init) => jsonResponse({ ...OPERATOR, actingAs: headersOf(init)['x-acting-customer-id'] ?? null, actingAsName: headersOf(init)['x-acting-customer-id'] ? 'Acme Corp' : null }),
        'GET /api/v1/operator/stats': () => jsonResponse(PLATFORM),
        'GET /api/v1/operator/customers': () => jsonResponse(CUSTOMERS),
        'GET /api/v1/stats': (_url, init) => {
          acting.push(headersOf(init)['x-acting-customer-id']);
          reasons.push(headersOf(init)['x-acting-reason']);
          return jsonResponse(STATS);
        },
        'GET /api/v1/alerts': () => jsonResponse([]),
      },
      { me: OPERATOR },
    );

    await screen.findByRole('table', { name: 'Customers' });
    const operatorCallsBefore = callsTo(fetchMock, 'GET', '/api/v1/operator/customers').length;
    await user.click(screen.getAllByRole('button', { name: 'View as' })[0]);
    const reason = 'Support #42 / accès';
    expect(screen.getByRole('dialog', { name: 'View as Acme Corp' })).toHaveTextContent('The customer can see your reason');
    const open = screen.getByRole('button', { name: 'Open read-only view' });
    expect(open).toBeDisabled();
    await user.type(screen.getByLabelText('Reason for access'), reason);
    await user.click(open);

    expect(await screen.findByRole('heading', { name: 'Dashboard' })).toBeInTheDocument();
    // no wasted refetch of the operator queries when entering a customer view
    expect(callsTo(fetchMock, 'GET', '/api/v1/operator/customers')).toHaveLength(operatorCallsBefore);
    expect(await screen.findByText(/Viewing/)).toHaveTextContent('Viewing Acme Corp as an operator');
    await waitFor(() => expect(acting).toContain('acme'));
    expect(reasons).toEqual([encodeURIComponent(reason)]);
    expect(screen.getByText('Last 30 days', { exact: false })).toBeInTheDocument();
    expect(JSON.parse(sessionStorage.getItem('auditflow.actingAs')!)).toEqual({ customerId: 'acme', reason });
  });

  it('keeps the original scope on a refused request', async () => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/operator', {
      'GET /api/v1/me': (_url, init) => headersOf(init)['x-acting-customer-id']
        ? jsonResponse({ error: 'forbidden', message: 'Access was refused' }, 403) : jsonResponse(OPERATOR),
      'GET /api/v1/operator/stats': () => jsonResponse(PLATFORM),
      'GET /api/v1/operator/customers': () => jsonResponse(CUSTOMERS),
    }, { me: OPERATOR });
    await user.click((await screen.findAllByRole('button', { name: 'View as' }))[0]);
    await user.type(screen.getByLabelText('Reason for access'), 'Ticket 123');
    await user.click(screen.getByRole('button', { name: 'Open read-only view' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Access was refused');
    expect(sessionStorage.getItem('auditflow.actingAs')).toBeNull();
    expect(callsTo(fetchMock, 'GET', '/api/v1/stats')).toHaveLength(0);
  });

  it('a plain user is told the page is not for them', async () => {
    const { fetchMock } = renderApp('/operator', {}, { me: RESISTANCE });
    expect(await screen.findByText('Not allowed')).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'Operator' })).not.toBeInTheDocument();
    expect(callsTo(fetchMock, 'GET', '/api/v1/operator/customers')).toHaveLength(0);
    expect(callsTo(fetchMock, 'GET', '/api/v1/operator/stats')).toHaveLength(0);
  });

  it('never loads platform-wide data under another customer’s banner', async () => {
    const { fetchMock } = renderApp('/operator', {}, { me: { ...OPERATOR, actingAs: 'acme' }, actingAs: 'acme' });
    expect(await screen.findByText('Customer view is active')).toBeInTheDocument();
    expect(callsTo(fetchMock, 'GET', '/api/v1/operator/customers')).toHaveLength(0);
    expect(callsTo(fetchMock, 'GET', '/api/v1/operator/stats')).toHaveLength(0);
  });
});

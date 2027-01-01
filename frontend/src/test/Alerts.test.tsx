import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { ALERTS, callsTo, jsonResponse, renderApp } from './helpers';

const RULES = [
  { ruleId: 'r-1', customerId: 'resistance', name: 'Failed login attempt', description: null, eventType: 'AUTH_EVENT', riskThreshold: null, conditionExpression: null, enabled: true, notificationChannels: ['slack', 'email'] },
];

describe('alerts feed', () => {
  it('lists confirmed and unconfirmed channels separately', async () => {
    renderApp('/alerts?range=7d', {
      'GET /api/v1/alerts': () => jsonResponse(ALERTS),
      'GET /api/v1/alert-rules': () => jsonResponse(RULES),
    });

    const table = await screen.findByRole('table', { name: 'Alerts, newest first' });
    const rows = within(table).getAllByRole('row');
    expect(rows).toHaveLength(3);
    expect(within(rows[1]).getByText('Failed login attempt')).toBeInTheDocument();
    expect(within(rows[1]).getByText('slack')).toBeInTheDocument();
    expect(within(rows[1]).getByText('Unconfirmed · email')).toBeInTheDocument();
    expect(within(rows[1]).getByRole('link', { name: /Login failure/ })).toHaveAttribute('href', '/audit-log?event=evt-9&range=7d');
    expect(within(rows[2]).getByText('Deleted rule')).toBeInTheDocument();
    expect(within(rows[2]).getByText('Suppressed')).toBeInTheDocument();
    expect(within(rows[2]).getByText('Unverified legacy evidence')).toBeInTheDocument();
    expect(within(rows[2]).queryByText(/unconfirmed/i)).not.toBeInTheDocument();
  });

  it('keeps a missing receipt uncertain after the last attempt', async () => {
    renderApp('/alerts/al-1', {
      'GET /api/v1/alerts/al-1': () => jsonResponse({
        alert: { ...ALERTS[0], delivery: 'FAILED', ruleChannels: 'slack', notifiedChannels: '', deliveredAt: null },
        configuredChannels: ['slack'], notifiedChannels: [], undeliveredChannels: ['slack'],
      }),
    });
    expect(await screen.findByText('No confirmation')).toBeInTheDocument();
    expect(screen.getByText('Unconfirmed')).toBeInTheDocument();
    expect(screen.getByText('slack', { selector: '.badge-warn' })).toBeInTheDocument();
    expect(screen.queryByText(/not delivered|nothing/i)).not.toBeInTheDocument();
  });

  it('filters by rule through the URL', async () => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/alerts', {
      'GET /api/v1/alerts': () => jsonResponse(ALERTS),
      'GET /api/v1/alert-rules': () => jsonResponse(RULES),
    });

    await screen.findByRole('table');
    await user.selectOptions(await screen.findByLabelText('Rule'), 'r-1');
    await waitFor(() => {
      const calls = callsTo(fetchMock, 'GET', '/api/v1/alerts');
      expect(calls[calls.length - 1].searchParams.get('ruleId')).toBe('r-1');
    });
  });

  it('the detail page shows the delivery picture and the event, or that it was purged', async () => {
    renderApp('/alerts/al-1?range=7d', {
      'GET /api/v1/alerts/al-1': () =>
        jsonResponse({
          alert: ALERTS[0],
          configuredChannels: ['slack', 'email'],
          notifiedChannels: ['slack'],
          undeliveredChannels: ['email'],
        }),
    });

    expect(await screen.findByRole('heading', { name: 'Failed login attempt' })).toBeInTheDocument();
    expect(screen.getByText('slack, email')).toBeInTheDocument();
    expect(screen.getByText('Confirmed')).toBeInTheDocument();
    expect(screen.getByText('Unconfirmed')).toBeInTheDocument();
    expect(screen.getByText('email', { selector: '.badge-warn' })).toBeInTheDocument();
    expect(screen.getByText('LOGIN_FAILURE')).toBeInTheDocument();
    expect(screen.getByText('customer_id=resistance/login.jsonl')).toBeInTheDocument();
    expect(screen.getByText('a'.repeat(64))).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'evt-9' })).toHaveAttribute('href', '/audit-log?event=evt-9&range=7d');
    expect(screen.getByRole('link', { name: '← All alerts' })).toHaveAttribute('href', '/alerts?range=7d');
  });

  it('preserves the exact reference after retention removes the event', async () => {
    renderApp('/alerts/al-2', {
      'GET /api/v1/alerts/al-2': () => jsonResponse({
        alert: { ...ALERTS[1], evidenceVerified: true, evidenceKey: 'customer_id=resistance/original.jsonl', evidenceSha256: 'b'.repeat(64) },
        context: null, configuredChannels: [], notifiedChannels: [], undeliveredChannels: [],
      }),
    });
    expect(await screen.findByText(/matching event is unavailable/i)).toBeInTheDocument();
    expect(screen.getByText('customer_id=resistance/original.jsonl')).toBeInTheDocument();
    expect(screen.getByText('b'.repeat(64))).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'evt-8' })).not.toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Deleted rule' })).toBeInTheDocument();
  });

  it('labels legacy evidence without linking to an event with the same ID', async () => {
    renderApp('/alerts/al-2', {
      'GET /api/v1/alerts/al-2': () => jsonResponse({
        alert: ALERTS[1], context: null, configuredChannels: [], notifiedChannels: [], undeliveredChannels: [],
      }),
    });
    expect(await screen.findByText(/unverified legacy evidence/i)).toBeInTheDocument();
    expect(screen.getByText('evt-8')).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'evt-8' })).not.toBeInTheDocument();
    expect(screen.queryByText('Evidence file')).not.toBeInTheDocument();
  });

  it('an unknown alert is a 404 message', async () => {
    renderApp('/alerts/nope', {
      'GET /api/v1/alerts/nope': () => jsonResponse({ error: 'not_found', message: 'no such alert' }, 404),
    });
    expect(await screen.findByRole('alert')).toHaveTextContent('no such alert');
  });
});

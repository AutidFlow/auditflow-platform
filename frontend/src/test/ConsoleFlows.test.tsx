import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { ALERTS, STATS, callsTo, jsonResponse, renderApp } from './helpers';

describe('record navigation', () => {
  it('uses the last access id when timestamps tie, keeps earlier rows on failure and retries the same page', async () => {
    const user = userEvent.setup();
    const at = '2026-10-10T10:00:00Z';
    const row = { at, lastAt: at, times: 1, operator: true, actor: 'AuditFlow operator', action: 'VIEWED', target: 'audit-logs' };
    let failed = false;
    const { fetchMock } = renderApp('/access-log?range=24h', {
      'GET /api/v1/access-log': url => {
        if (!url.searchParams.has('olderThan')) {
          return jsonResponse(Array.from({ length: 50 }, (_, i) => ({ ...row, entryId: String(i), reason: 'Ticket ' + i })));
        }
        if (!failed) {
          failed = true;
          return jsonResponse({ error: 'unavailable', message: 'Please retry.' }, 503);
        }
        return jsonResponse([{ ...row, entryId: '50', reason: 'Ticket 50', detail: { name: ['old', 'new'] } }]);
      },
    });
    await user.click(await screen.findByRole('button', { name: 'Load older' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Please retry.');
    expect(screen.getByText('Ticket 49')).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Retry' }));
    expect(await screen.findByText('Ticket 50')).toBeVisible();
    expect(screen.queryByRole('button', { name: 'Load older' })).toBeNull();
    const calls = callsTo(fetchMock, 'GET', '/api/v1/access-log');
    expect(calls.map(c => c.searchParams.get('olderThan'))).toEqual([null, '49', '49']);
    expect(calls[0].searchParams.has('from')).toBe(false);
  });

  it('links a partial hour to the exact intersection with the selected UTC window', async () => {
    const user = userEvent.setup();
    const from = '2026-09-01T01:22:00.000Z';
    const to = '2026-09-01T02:04:00.000Z';
    const { fetchMock } = renderApp('/dashboard?from=' + from + '&to=' + to, {
      'GET /api/v1/stats': () => jsonResponse({ ...STATS, window: { from, to },
        perHour: ['01', '02'].map(h => ({ ...STATS.perDay[0], hour: '2026-09-01T' + h + ':00:00Z' })) }),
      'GET /api/v1/alerts': () => jsonResponse([]),
      'GET /api/v1/audit-logs': () => jsonResponse([]),
    });
    const group = await screen.findByRole('group', { name: /Activity by hour/ });
    const hours = within(group).getAllByRole('link');
    hours[0].focus();
    await user.keyboard('{ArrowRight}');
    expect(hours[1]).toHaveFocus();
    await user.keyboard('{Enter}');
    await waitFor(() => expect(callsTo(fetchMock, 'GET', '/api/v1/audit-logs')).toHaveLength(1));
    const query = callsTo(fetchMock, 'GET', '/api/v1/audit-logs')[0].searchParams;
    expect(query.get('from')).toBe('2026-09-01T02:00:00.000Z');
    expect(query.get('to')).toBe(to);
  });

  it('discards an in-flight older page when the delivery filter changes', async () => {
    const user = userEvent.setup();
    let finish!: (r: Response) => void;
    const old = new Promise<Response>(resolve => { finish = resolve; });
    const { fetchMock } = renderApp('/alerts', {
      'GET /api/v1/alert-rules': () => jsonResponse([]),
      'GET /api/v1/alerts': url => {
        if (url.searchParams.has('olderThan')) return old;
        if (url.searchParams.has('delivery')) return jsonResponse([{ ...ALERTS[0], ruleName: 'New scope', delivery: 'FAILED' }]);
        return jsonResponse(Array.from({ length: 50 }, (_, i) => ({ ...ALERTS[0], alertId: String(i) })));
      },
    });
    await user.click(await screen.findByRole('button', { name: 'Load older' }));
    await user.selectOptions(screen.getByLabelText('Delivery'), 'FAILED');
    expect(await screen.findByText('New scope')).toBeVisible();
    finish(jsonResponse([{ ...ALERTS[0], ruleName: 'Stale page' }]));
    await user.click(screen.getByRole('heading', { name: 'Alerts' }));
    expect(screen.queryByText('Stale page')).toBeNull();
    const urls = callsTo(fetchMock, 'GET', '/api/v1/alerts');
    expect(urls[1].searchParams.get('olderThan')).toBe('49');
    expect(urls[2].searchParams.get('delivery')).toBe('FAILED');
    expect(urls[2].searchParams.has('olderThan')).toBe(false);
  });
});

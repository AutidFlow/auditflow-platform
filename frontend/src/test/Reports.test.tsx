import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ReportCoverage, ReportFramework, ReportSummary } from '../api/types';
import { ANALYST, AUDITOR, COVERED, OPERATOR, RESISTANCE, STATS, callsTo, headersOf, jsonResponse, renderApp } from './helpers';

const controls = [
  { id: 'CC6.1', title: 'Logical access' },
  { id: 'CC7.2', title: 'Anomaly monitoring' },
];
const FRAMEWORKS: ReportFramework[] = [
  { id: 'SOC2', title: 'SOC 2', source: 'AICPA Trust Services Criteria', controls },
  { id: 'GDPR', title: 'GDPR', source: 'Regulation (EU) 2016/679', controls: [{ id: 'Art-30', title: 'Records' }] },
];
const SOC2: ReportSummary = {
  framework: 'SOC2', title: 'SOC 2', from: '2026-09-01T00:00:00Z', to: '2026-09-08T00:00:00Z',
  events: 42, byRisk: { MEDIUM: 40, CRITICAL: 2 }, byType: { AUTH_EVENT: 42 },
  controls: [{ ...controls[0], events: 40 }, { ...controls[1], events: 0 }, { id: 'AC-2', title: null, events: 2 }],
  coverage: COVERED,
};
const BROKEN: ReportCoverage = {
  status: 'INCOMPLETE', confirmedThrough: '2026-09-02T06:30:00Z', expiredBefore: '2026-09-01T12:00:00Z',
  pendingCount: 1200, lostCount: 4, setAside: 2, setAsideUndated: 1, conflictCount: 3, conflictsUndated: 5,
  interruptions: [{ to: '2026-09-09T00:00:00Z', reason: 'TOPIC_REPLACED' }],
  interruptionCount: 3, gapCount: 24, sourceCount: 5,
  sources: [
    { sourceId: 'orders-db', kind: 'mysql', status: 'INCOMPLETE', coveredFrom: '2026-09-01T00:00:00Z', coveredThrough: '2026-09-08T00:00:00Z',
      gaps: [{ from: '2026-09-02T06:30:00Z', to: '2026-09-03T18:45:00Z', reason: 'CHECKPOINT_LOST' },
        { from: '2026-09-04T00:00:00Z', to: '2026-09-04T00:01:00Z', reason: 'RECORDING_OFF' },
        { from: '2026-09-05T00:00:00Z', to: '2026-09-05T00:01:00Z', reason: 'LEDGER_BEHIND' },
        { from: '2026-09-06T00:00:00Z', to: '2026-09-06T00:01:00Z', reason: 'TIMES_UNCERTAIN' }], gapCount: 24 },
    { sourceId: 'billing-api', kind: 'api', status: 'UNVERIFIED', coveredFrom: null, coveredThrough: null, gaps: [], gapCount: 0 },
  ],
};
const GDPR: ReportSummary = {
  ...SOC2, framework: 'GDPR', title: 'GDPR', events: 0, controls: [{ id: 'Art-30', title: 'Records', events: 0 }], byRisk: {}, byType: {},
};

describe('reports', () => {
  afterEach(() => { vi.restoreAllMocks(); });

  it.each([
    AUDITOR, OPERATOR, { ...RESISTANCE, permissions: undefined },
    { ...RESISTANCE, roles: ['USER', 'ADMIN', 'OPERATOR'], actingAs: 'acme', permissions: [] },
  ])('keeps framework summaries accessible without requesting or offering downloads %#', async me => {
    const { fetchMock } = renderApp('/reports?framework=SOC2&format=csv', {
      'GET /api/v1/me': () => jsonResponse(me),
      'GET /api/v1/reports': () => jsonResponse(FRAMEWORKS),
      'GET /api/v1/reports/SOC2/summary': () => jsonResponse(SOC2),
    }, { actingAs: me.actingAs });
    expect(await screen.findByText('Logical access')).toBeVisible();
    expect(screen.getByText('Summary only')).toBeVisible();
    expect(screen.queryByRole('button', { name: /Download/ })).toBeNull();
    expect(callsTo(fetchMock, 'GET', '/api/v1/reports/SOC2')).toHaveLength(0);
  });

  it('shows one summary, counts gaps among current controls and does not fetch raw evidence for previews', async () => {
    const user = userEvent.setup();
    const { fetchMock } = renderApp('/reports?from=2026-09-01T00:00:00.000Z&to=2026-09-08T00:00:00.000Z', {
      'GET /api/v1/reports': () => jsonResponse(FRAMEWORKS),
      'GET /api/v1/reports/SOC2/summary': () => jsonResponse(SOC2),
      'GET /api/v1/reports/GDPR/summary': () => jsonResponse(GDPR),
    });

    const soc2 = await screen.findByRole('region', { name: 'SOC 2' });
    expect(await within(soc2).findByText('42', { selector: '.stat-value' })).toBeInTheDocument();
    expect(within(soc2).getByText('1 / 2')).toBeInTheDocument();
    const table = within(soc2).getByRole('table', { name: 'By control' });
    expect(table).toHaveTextContent('AC-2');
    expect(table).toHaveTextContent('Historical control');
    expect(within(soc2).getByRole('table', { name: 'By risk' })).toHaveTextContent('Critical');
    await user.click(within(soc2).getByRole('button', { name: 'Gaps only' }));
    expect(table).not.toHaveTextContent('AC-2');
    expect(table).toHaveTextContent('Anomaly monitoring');
    expect(table).toHaveTextContent('No evidence');
    expect(callsTo(fetchMock, 'GET', '/api/v1/reports/SOC2')).toHaveLength(0);
    expect(callsTo(fetchMock, 'GET', '/api/v1/reports/GDPR/summary')).toHaveLength(0);
    await user.click(screen.getByRole('button', { name: 'GDPR' }));
    expect(await screen.findByText('No GDPR evidence in this window')).toBeInTheDocument();
    expect(screen.queryByText('CC7.2')).not.toBeInTheDocument();
    const summary = callsTo(fetchMock, 'GET', '/api/v1/reports/GDPR/summary')[0];
    expect(summary.searchParams.get('from')).toBe('2026-09-01T00:00:00.000Z');
  });

  it('states in words why activity may be missing, with each gap, its UTC times and its reason', async () => {
    renderApp('/reports', {
      'GET /api/v1/reports': () => jsonResponse(FRAMEWORKS),
      'GET /api/v1/reports/SOC2/summary': () => jsonResponse({ ...SOC2, events: 0, coverage: BROKEN }),
    });
    const coverage = await screen.findByRole('region', { name: 'Coverage' });
    expect(coverage).toHaveTextContent('Incomplete');
    expect(coverage).toHaveTextContent('For a reason listed below, activity may be missing from this period or be listed in another one.');
    expect(coverage).toHaveTextContent(/Confirmed through Sep 2, 2026, 06:30:00 AM UTC/);
    expect(coverage).toHaveTextContent('Accepted events not stored yet: up to 1,200');
    expect(coverage).toHaveTextContent('Accepted events lost before they were stored: up to 4');
    expect(coverage).toHaveTextContent('Left out because another event has the same ID: 3');
    expect(coverage).toHaveTextContent('Left out for the same reason at an unknown time, possibly in this period: 5');
    expect(coverage).toHaveTextContent('2 events were set aside and are not stored');
    expect(coverage).toHaveTextContent('1 event without a readable time was set aside');
    expect(coverage).toHaveTextContent(/before Sep 1, 2026, 12:00:00 PM UTC may have been removed/);
    expect(coverage).toHaveTextContent(/Any time up to Sep 9, 2026, 12:00:00 AM UTC: the queue of accepted records was replaced, perhaps before all of them were stored/);
    expect(coverage).toHaveTextContent('2 more interruptions are not listed');
    const [, gap, restarted, unconfirmed, misdated] = within(within(coverage).getByRole('table', { name: 'Collection gaps' })).getAllByRole('row');
    expect(gap).toHaveTextContent(/^orders-dbSep 2, 2026, 06:30:00 AM UTCSep 3, 2026, 06:45:00 PM UTCThe collector lost its place$/);
    expect(restarted).toHaveTextContent(/The database restarted, or its log was off or could not be checked$/);
    expect(unconfirmed).toHaveTextContent(/The collector’s confirmation is missing here, for example after a backup was restored$/);
    expect(misdated).toHaveTextContent(/Some activity may have been recorded with another time than when it happened, and be listed in another period$/);
    expect(coverage).toHaveTextContent('20 more gaps are not listed');
    const sources = within(coverage).getByRole('table', { name: 'Sources' });
    expect(within(sources).getByRole('row', { name: /billing-api/ })).toHaveTextContent('billing-apiAPIUnverifiedNo part of this period');
    expect(coverage).toHaveTextContent('3 more sources are not listed');
    expect(screen.getByText(/Activity may be missing from it/)).toBeVisible();
  });

  it('does not call silence proof', async () => {
    renderApp('/reports', {
      'GET /api/v1/reports': () => jsonResponse(FRAMEWORKS),
      'GET /api/v1/reports/SOC2/summary': () => jsonResponse({ ...SOC2, coverage: {
        ...COVERED, status: 'UNVERIFIED', confirmedThrough: null, sources: [], sourceCount: 0 } }),
    });
    const coverage = await screen.findByRole('region', { name: 'Coverage' });
    expect(coverage).toHaveTextContent('Unverified');
    expect(coverage).toHaveTextContent('Nothing proves that this period was fully collected');
    expect(coverage).toHaveTextContent('No part of this period is confirmed');
    expect(coverage).toHaveTextContent('Accepted events not stored yet: 0');
    expect(coverage).toHaveTextContent('Accepted events lost before they were stored: 0');
    expect(coverage).toHaveTextContent('Left out because another event has the same ID: 0');
    expect(coverage).not.toHaveTextContent('unknown time');
    expect(coverage).toHaveTextContent('No source was enrolled in this period');
    expect(within(coverage).queryByRole('table')).toBeNull();
  });

  it('drops one customer’s coverage when the view returns to another', async () => {
    const user = userEvent.setup();
    renderApp('/reports', {
      'GET /api/v1/me': (_url, init) => jsonResponse({ ...RESISTANCE, roles: ['USER', 'ADMIN', 'OPERATOR'],
        permissions: headersOf(init)['x-acting-customer-id'] ? [] : RESISTANCE.permissions,
        actingAs: headersOf(init)['x-acting-customer-id'] ?? null }),
      'GET /api/v1/stats': () => jsonResponse(STATS),
      'GET /api/v1/alerts': () => jsonResponse([]),
      'GET /api/v1/reports': () => jsonResponse(FRAMEWORKS),
      'GET /api/v1/reports/SOC2/summary': (_url, init) => headersOf(init)['x-acting-customer-id']
        ? jsonResponse({ ...SOC2, coverage: BROKEN }) : new Promise<Response>(() => {}),
    }, { actingAs: 'acme' });
    expect(await screen.findByText('billing-api')).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Back to my view' }));
    await screen.findByRole('heading', { name: 'Dashboard' });
    await user.click(screen.getByRole('link', { name: 'Reports' }));
    await screen.findByRole('region', { name: 'SOC 2' });
    expect(screen.queryByText('billing-api')).toBeNull();
    expect(screen.queryByRole('region', { name: 'Coverage' })).toBeNull();
  });

  it.each([
    ['Download .txt', 'text', 'text/plain', 'txt'],
    ['Download CSV', 'csv', 'text/csv', 'csv'],
    ['Download CSV', 'csv', 'text/csv', 'csv', '-incomplete'],
  ])('downloads only on explicit %s and uses the gateway filename', async (label, format, mime, ext, suffix = '') => {
    const user = userEvent.setup();
    const createObjectURL = vi.fn(() => 'blob:report');
    vi.stubGlobal('URL', class extends URL {
      static createObjectURL = createObjectURL;
      static revokeObjectURL = vi.fn();
    });
    const filename = `soc2-resistance-2026-09-01${suffix}.${ext}`;
    const clicked: string[] = [];
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
      clicked.push(this.download);
    });
    const { fetchMock } = renderApp('/reports', {
      'GET /api/v1/reports': () => jsonResponse(FRAMEWORKS),
      'GET /api/v1/reports/SOC2/summary': () => jsonResponse(SOC2),
      'GET /api/v1/reports/SOC2': () =>
        new Response('evidence', { status: 200, headers: { 'Content-Type': `${mime}; charset=UTF-8`, 'Content-Disposition': `attachment; filename="${filename}"` } }),
    }, { me: format === 'csv' ? ANALYST : RESISTANCE });
    await screen.findByText('Logical access');
    await user.click(screen.getByRole('button', { name: label }));
    await waitFor(() => expect(clicked).toEqual([filename]));
    expect(createObjectURL).toHaveBeenCalledOnce();
    const requests = callsTo(fetchMock, 'GET', '/api/v1/reports/SOC2');
    expect(requests).toHaveLength(1);
    expect(requests[0].searchParams.get('format')).toBe(format);
  });

  // The gateway cuts the connection when a report fails or takes too long after it has begun.
  it('says that a download broke off and saves nothing of it', async () => {
    const user = userEvent.setup();
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});
    let sent = false;
    const body = new ReadableStream({
      pull(controller) {
        if (sent) controller.error(new TypeError('network error'));
        else controller.enqueue(new TextEncoder().encode('record,occurred_at\r\n'));
        sent = true;
      },
    });
    renderApp('/reports', {
      'GET /api/v1/reports': () => jsonResponse(FRAMEWORKS),
      'GET /api/v1/reports/SOC2/summary': () => jsonResponse(SOC2),
      'GET /api/v1/reports/SOC2': () => new Response(body, { headers: {
        'Content-Type': 'text/csv; charset=UTF-8', 'Content-Disposition': 'attachment; filename="soc2-resistance-2026-09-01.csv"' } }),
    }, { me: ANALYST });
    await screen.findByText('Logical access');
    await user.click(screen.getByRole('button', { name: 'Download CSV' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The report could not be downloaded. Try again.');
    expect(screen.getByRole('button', { name: 'Download CSV' })).toBeEnabled();
    expect(click).not.toHaveBeenCalled();
  });

  it('keeps downloads disabled until a failed summary is retried successfully', async () => {
    const user = userEvent.setup();
    let calls = 0;
    renderApp('/reports?framework=GDPR', {
      'GET /api/v1/reports': () => jsonResponse(FRAMEWORKS),
      'GET /api/v1/reports/GDPR/summary': () => calls++ === 0
        ? jsonResponse({ error: 'unavailable', message: 'Please retry later' }, 503) : jsonResponse(GDPR),
    });
    const card = await screen.findByRole('region', { name: 'GDPR' });
    expect(await within(card).findByRole('alert')).toHaveTextContent('Please retry later');
    expect(within(card).getByRole('button', { name: 'Download .txt' })).toBeDisabled();
    await user.click(within(card).getByRole('button', { name: 'Retry' }));
    expect(await within(card).findByText('Records')).toBeInTheDocument();
    expect(within(card).getByRole('button', { name: 'Download CSV' })).toBeEnabled();
  });
});

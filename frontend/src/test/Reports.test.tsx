import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ReportFramework, ReportSummary } from '../api/types';
import { ANALYST, AUDITOR, OPERATOR, RESISTANCE, callsTo, jsonResponse, renderApp } from './helpers';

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

  it.each([
    ['Download .txt', 'text', 'text/plain', 'txt'],
    ['Download CSV', 'csv', 'text/csv', 'csv'],
  ])('downloads only on explicit %s and uses the gateway filename', async (label, format, mime, ext) => {
    const user = userEvent.setup();
    const createObjectURL = vi.fn(() => 'blob:report');
    vi.stubGlobal('URL', class extends URL {
      static createObjectURL = createObjectURL;
      static revokeObjectURL = vi.fn();
    });
    const filename = `soc2-resistance-2026-09-01.${ext}`;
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

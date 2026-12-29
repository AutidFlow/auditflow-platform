import { useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { ApiError, downloadReport, fetchFrameworks, fetchReportSummary } from '../api/client';
import type { ReportFramework, ReportSummary } from '../api/types';
import { useAuth } from '../auth/AuthContext';
import { customerAccess } from '../auth/access';
import EmptyState from '../components/EmptyState';
import ErrorBanner from '../components/ErrorBanner';
import Skeleton from '../components/Skeleton';
import StatCard from '../components/StatCard';
import { useAsync } from '../hooks/useAsync';
import { useTimeRange } from '../hooks/useTimeRange';
import { formatCount, humanize } from '../util/format';
import Coverage from './ReportCoverage';

/** Fetch one summary at a time. Only explicit downloads request the underlying events. */
export default function ReportsPage() {
  const { range, fromIso, toIso } = useTimeRange();
  const [params, setParams] = useSearchParams();
  const frameworks = useAsync(fetchFrameworks);
  const selected = frameworks.data?.find((fw) => fw.id === params.get('framework')) ?? frameworks.data?.[0];

  function choose(id: string) {
    const next = new URLSearchParams(params);
    next.set('framework', id);
    setParams(next);
  }

  return (
    <>
      <div className="page-title">
        <div>
          <h1>Reports</h1>
          <p className="muted">Review evidence by framework for {range.label.toLowerCase()}.</p>
        </div>
      </div>
      {frameworks.error && <ErrorBanner message={frameworks.error} onRetry={frameworks.reload} />}
      {frameworks.loading && <Skeleton rows={3} />}
      {frameworks.data?.length === 0 && <EmptyState title="No report frameworks available" />}
      {selected && (
        <>
          <div className="chips-inline report-frameworks" role="group" aria-label="Framework">
            {frameworks.data?.map((fw) => (
              <button key={fw.id} type="button" className={`chip${fw === selected ? ' active' : ''}`}
                aria-pressed={fw === selected} onClick={() => choose(fw.id)}>
                {fw.title}
              </button>
            ))}
          </div>
          <ReportCard key={`${selected.id}|${fromIso}|${toIso}`} framework={selected} from={fromIso} to={toIso} />
        </>
      )}
    </>
  );
}

function ReportCard({ framework, from, to }: { framework: ReportFramework; from: string; to: string }) {
  const { canExport } = customerAccess(useAuth().me);
  const summary = useAsync(() => fetchReportSummary(framework.id, from, to), [framework.id, from, to]);
  const [pending, setPending] = useState<'csv' | 'text' | null>(null);
  const [error, setError] = useState<string | null>(null);

  async function download(format: 'csv' | 'text') {
    if (!canExport || pending || !summary.data) return;
    setPending(format);
    setError(null);
    try {
      await downloadReport(framework.id, from, to, format);
    } catch (e) {
      setError(e instanceof ApiError ? e.message : 'The report could not be downloaded. Try again.');
    } finally {
      setPending(null);
    }
  }

  return (
    <section className="card report-card" aria-labelledby="report-title">
      <div className="card-title">
        <div>
          <h2 id="report-title">{framework.title}</h2>
          <p className="muted small">{framework.source}</p>
        </div>
        {canExport ? <div className="report-actions">
          <button type="button" className="btn" onClick={() => download('text')} disabled={!!pending || !summary.data}>
            {pending === 'text' ? 'Preparing…' : 'Download .txt'}
          </button>
          <button type="button" className="btn btn-primary" onClick={() => download('csv')} disabled={!!pending || !summary.data}>
            {pending === 'csv' ? 'Preparing…' : 'Download CSV'}
          </button>
        </div> : <span className="badge">Summary only</span>}
      </div>
      {error && <ErrorBanner message={error} />}
      {summary.loading && <Skeleton tiles={3} rows={4} />}
      {summary.error && <ErrorBanner message={summary.error} onRetry={summary.reload} />}
      {summary.data && <EvidenceSheet summary={summary.data} canExport={canExport} />}
    </section>
  );
}

function EvidenceSheet({ summary, canExport }: { summary: ReportSummary; canExport: boolean }) {
  // Older events may reference controls outside the current catalogue.
  const current = summary.controls.filter((control) => control.title !== null);
  const gaps = current.filter((control) => control.events === 0).length;
  const [onlyGaps, setOnlyGaps] = useState(false);
  const controls = onlyGaps ? current.filter((control) => control.events === 0) : summary.controls;
  return (
    <>
      <Coverage coverage={summary.coverage} />
      <div className="stats stats-3">
        <StatCard label="Evidence events" value={formatCount(summary.events)} hint="Distinct events in this period" />
        <StatCard label="Controls with evidence" value={`${current.length - gaps} / ${current.length}`} hint="Current framework controls" />
        <StatCard label="Evidence gaps" value={formatCount(gaps)} hint="Controls with no matching events" />
      </div>
      {summary.events === 0 && <EmptyState title={`No ${summary.title} evidence in this window`}>
        {summary.coverage.status === 'COMPLETE' ? 'Try a wider date range to check earlier activity.'
          : 'This period is not proven complete. Activity may be missing from it.'}
      </EmptyState>}
      <div className="report-preview">
        <div className="card-title">
          <div>
            <h3>Evidence by control</h3>
            <p className="muted small">One event can support multiple controls.{canExport && ' Downloads include event details and appear in the access log.'}</p>
          </div>
          {gaps > 0 && (
            <button type="button" className={`chip${onlyGaps ? ' active' : ''}`} aria-pressed={onlyGaps} onClick={() => setOnlyGaps(!onlyGaps)}>
              Gaps only
            </button>
          )}
        </div>
        <table aria-label="By control">
          <thead>
            <tr><th scope="col">Control</th><th scope="col">Description</th><th scope="col" className="num">Events</th></tr>
          </thead>
          <tbody>
            {controls.map((control) => (
              <tr key={control.id}>
                <th scope="row"><code>{control.id}</code></th>
                <td>{control.title ?? 'Historical control'}</td>
                <td className="num">{control.events === 0
                  ? <span className="badge badge-warn">No evidence</span>
                  : control.events.toLocaleString()}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {summary.events > 0 && (
        <div className="grid-2">
          <Breakdown title="By risk" entries={summary.byRisk} />
          <Breakdown title="By type" entries={summary.byType} />
        </div>
      )}
    </>
  );
}

function Breakdown({ title, entries }: { title: string; entries: Record<string, number> }) {
  return (
    <table className="breakdown">
      <caption>{title}</caption>
      <tbody>
        {Object.entries(entries).map(([name, count]) => (
          <tr key={name}>
            <th scope="row">{humanize(name)}</th>
            <td className="num">{count.toLocaleString()}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}


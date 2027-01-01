import { fetchAccessLog } from '../api/client';
import PageFooter from '../components/PageFooter';
import EmptyState from '../components/EmptyState';
import Time from '../components/Time';
import { usePages } from '../hooks/usePages';
import { formatDateTime, humanize } from '../util/format';

export default function AccessLogPage() {
  const page = usePages({}, fetchAccessLog, row => row.entryId);
  return <>
    <div className="page-title"><div>
      <h1>Access history</h1>
      <p className="muted">Operator access, report downloads and rule changes. All recorded dates, in UTC.</p>
    </div></div>
    {!page.loading && !page.error && !page.rows.length && <EmptyState title="No access recorded" />}
    {page.rows.length > 0 && <section className="table-card">
      <table>
        <caption className="sr-only">Customer access history</caption>
        <thead><tr><th>When</th><th>Who</th><th>Action</th><th>Target</th><th>Reason</th></tr></thead>
        <tbody>{page.rows.map(entry => <tr key={entry.entryId}>
          <td><Time at={entry.at} />{entry.times > 1 && <div className="small muted">{entry.times} requests through {formatDateTime(entry.lastAt)}</div>}</td>
          <td><code>{entry.actor}</code>{entry.operator && <span className="badge badge-role">Operator</span>}</td>
          <td>{humanize(entry.action)}</td>
          <td>{entry.target}{entry.detail && <details><summary>Details</summary><pre>{JSON.stringify(entry.detail, null, 2)}</pre></details>}</td>
          <td>{entry.reason || '—'}</td>
        </tr>)}</tbody>
      </table>
    </section>}
    <PageFooter page={page} noun="record" />
  </>;
}

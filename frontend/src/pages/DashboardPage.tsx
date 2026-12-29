import { Link, useSearchParams } from 'react-router-dom';
import { fetchAlerts, fetchFrameworks, fetchStats } from '../api/client';
import { useAuth } from '../auth/AuthContext';
import Activity from '../charts/Activity';
import HourGrid from '../charts/HourGrid';
import EmptyState from '../components/EmptyState';
import ErrorBanner from '../components/ErrorBanner';
import Skeleton from '../components/Skeleton';
import Time from '../components/Time';
import { useAsync } from '../hooks/useAsync';
import { useTimeRange } from '../hooks/useTimeRange';
import { frameworkLabel, humanize } from '../util/format';
import { deliveryLabel } from '../util/channels';
import { rangeQuery } from '../util/timeRange';

export default function DashboardPage() {
  const { range, fromIso, toIso } = useTimeRange();
  const { me } = useAuth();
  const [params] = useSearchParams();
  const link = rangeQuery(params);
  const stats = useAsync(() => fetchStats(fromIso, toIso), [fromIso, toIso]);
  const alerts = useAsync(() => fetchAlerts({ from: fromIso, to: toIso, limit: 5 }), [fromIso, toIso]);
  const frameworks = useAsync(fetchFrameworks, []);
  const s = stats.data;
  const customer = me?.actingAsName ?? me?.actingAs ?? me?.customerName ?? me?.customerId;
  const log = '/audit-log' + link;
  const sep = link ? '&' : '?';

  return <>
    <div className="page-title">
      <h1>Dashboard</h1>
      <span className="muted">{range.label} · UTC</span>
    </div>
    {stats.error && <ErrorBanner message={stats.error} onRetry={stats.reload} />}
    {stats.loading && !s && <Skeleton rows={4} />}
    {s && <div aria-busy={stats.loading}>
      <p className="summary">
        {customer} recorded <Link to={log}>{s.totals.events.toLocaleString()} events</Link> across {s.totals.users.toLocaleString()} active users. The log includes{' '}
        <Link to={log + sep + 'riskLevel=CRITICAL'}>{s.totals.critical.toLocaleString()} critical</Link> and{' '}
        <Link to={log + sep + 'anomalous=true'}>{s.totals.anomalous.toLocaleString()} anomalous</Link> events.{' '}
        <Link to={'/alerts' + link}>{s.totals.alerts.toLocaleString()} alerts</Link> fired.
      </p>
      {s.totals.events + s.totals.alerts === 0
        ? <EmptyState title="Nothing arrived in this window">Widen the time range or check the event source.</EmptyState>
        : <Activity stats={s} key={s.window.from + s.window.to} />}
      <div className="grid-2">
        <section className="card">
          <div className="card-title"><h2>Recent alerts</h2><Link to={'/alerts' + link}>All alerts</Link></div>
          {s.totals.undelivered > 0 && <p className="delivery-warning">{s.totals.undelivered.toLocaleString()} {s.totals.undelivered === 1 ? 'alert lacks' : 'alerts lack'} confirmation for at least one channel.</p>}
          {alerts.error && <ErrorBanner message={alerts.error} onRetry={alerts.reload} />}
          {alerts.data?.length === 0 && <EmptyState title="No alerts in this window" />}
          <ul className="plain-list">{alerts.data?.map(a => <li key={a.alertId} className="row-line">
            <div><Link to={`/alerts/${encodeURIComponent(a.alertId)}${link}`}>{a.ruleName ?? 'Deleted rule'}</Link>
              <div className="muted small">{a.event && humanize(a.event.action ?? a.event.eventType) + ' · '}<Time at={a.triggeredAt} /></div>
            </div>
            <span className={`badge delivery-${a.delivery}`}>{deliveryLabel(a.delivery)}</span>
          </li>)}</ul>
        </section>
        <HourGrid data={s.byHourOfWeek} />
        <Ranked title="Events by type" rows={Object.entries(s.byType).map(([type, count]) => ({ name: humanize(type), count }))} />
        <section className="card">
          <div className="card-title"><h2>Control evidence</h2><Link to={'/reports' + link}>Reports</Link></div>
          {frameworks.error && <ErrorBanner message={frameworks.error} onRetry={frameworks.reload} />}
          {frameworks.data?.map(fw => {
            const counts = fw.controls.map(c => s.byControl[fw.id.toUpperCase() + ':' + c.id] ?? 0);
            return <details key={fw.id} className="coverage">
              <summary>{frameworkLabel(fw.id)} <span>{counts.filter(n => n > 0).length} of {counts.length} controls with events</span></summary>
              {fw.controls.map((c, i) => <div key={c.id} className="row-line small"><span>{c.id} · {c.title}</span><b>{counts[i].toLocaleString()}</b></div>)}
            </details>;
          })}
        </section>
        <Ranked title="Top users" rows={s.topUsers} />
        <Ranked title="Top resources" rows={s.topResources} />
      </div>
    </div>}
  </>;
}

function Ranked({ title, rows }: { title: string; rows: { name: string; count: number }[] }) {
  const max = Math.max(...rows.map(r => r.count), 1);
  return <section className="card">
    <div className="card-title"><h2>{title}</h2><span className="muted small">Events</span></div>
    {!rows.length && <EmptyState title="No events in this window" />}
    <ol className="plain-list">
      {[...rows].sort((a, b) => b.count - a.count).map(row => <li className="rank" key={row.name}>
        <span>{row.name}</span><progress aria-label={row.name} max={max} value={row.count} /><b>{row.count.toLocaleString()}</b>
      </li>)}
    </ol>
  </section>;
}

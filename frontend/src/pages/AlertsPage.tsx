import { useId } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { fetchAlerts, fetchRules } from '../api/client';
import { DELIVERY_STATES, type Delivery, type AlertRow, type AlertRule } from '../api/types';
import EmptyState from '../components/EmptyState';
import ErrorBanner from '../components/ErrorBanner';
import PageFooter from '../components/PageFooter';
import Time from '../components/Time';
import { usePages } from '../hooks/usePages';
import { useAsync } from '../hooks/useAsync';
import { useTimeRange } from '../hooks/useTimeRange';
import { deliveryLabel, deliverySummary } from '../util/channels';
import { humanize } from '../util/format';
import { rangeQuery } from '../util/timeRange';

/**
 * Every rule that fired in the window, newest first. Show channels
 * without a receipt alongside the confirmed deliveries on each row.
 */
export default function AlertsPage() {
  const [params, setParams] = useSearchParams();
  const { range, fromIso, toIso } = useTimeRange();
  const ruleId = params.get('ruleId') ?? '';
  const link = rangeQuery(params);
  const ruleField = useId();
  const delivery = params.get('delivery') as Delivery | null;
  const filters = { ruleId: ruleId || undefined, delivery: delivery ?? undefined, from: fromIso, to: toIso };
  const page = usePages<AlertRow>(filters, cursor => fetchAlerts({ ...filters, ...cursor }), row => row.alertId);
  const { rows } = page;
  const rules = useAsync<AlertRule[]>(fetchRules, []);

  function filter(key: string, value: string) {
    const next = new URLSearchParams(params);
    if (value) next.set(key, value);
    else next.delete(key);
    setParams(next);
  }

  return (
    <>
      <div className="page-title">
        <div>
          <h1>Alerts</h1>
          <p className="muted">{range.label}, newest first.</p>
        </div>
      </div>

      <div className="toolbar card">
        <div className="field-inline">
          <label htmlFor={ruleField}>Rule</label>
          <select id={ruleField} value={ruleId} onChange={(e) => filter('ruleId', e.target.value)}>
            <option value="">Any rule</option>
            {(rules.data ?? []).map((r) => (
              <option key={r.ruleId} value={r.ruleId}>
                {r.name}
              </option>
            ))}
          </select>
        </div>
        <div className="field-inline">
          <label htmlFor="delivery">Delivery</label>
          <select id="delivery" value={delivery ?? ''} onChange={e => filter('delivery', e.target.value)}>
            <option value="">Any status</option>
            {DELIVERY_STATES.map(state => <option key={state} value={state}>{deliveryLabel(state)}</option>)}
          </select>
        </div>
      </div>
      {rules.error && <ErrorBanner message={rules.error} onRetry={rules.reload} />}
      {!page.loading && !page.error && rows.length === 0 && (
        <section className="card">
          <EmptyState title="No alerts in this window">{ruleId ? 'This rule did not fire. Try a wider window or another rule.' : 'Try another delivery status or widen the time range.'}</EmptyState>
        </section>
      )}

      {rows.length > 0 && (
        <section className="card table-card">
          <table className="alert-list">
            <caption className="sr-only">Alerts, newest first</caption>
            <thead>
              <tr>
                <th scope="col">When</th>
                <th scope="col">Rule</th>
                <th scope="col">Event</th>
                <th scope="col">Delivery</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((a) => {
                const { label, confirmed, unconfirmed } = deliverySummary(a);
                return (
                  <tr key={a.alertId}>
                    <td className="nowrap">
                      <Link to={`/alerts/${encodeURIComponent(a.alertId)}${link}`}><Time at={a.triggeredAt} /></Link>
                    </td>
                    <td>{a.ruleName ?? <span className="muted">Deleted rule</span>}</td>
                    <td>
                      {!a.evidenceVerified ? <span className="badge badge-warn">Unverified legacy evidence</span>
                        : a.event ? <Link to={`/audit-log?event=${encodeURIComponent(a.eventId)}${link.replace('?', '&')}`}>
                        {humanize(a.event.action ?? a.event.eventType)} · {a.event.resource ?? a.event.userId}
                      </Link> : <span className="muted">Matching event unavailable</span>}
                    </td>
                    <td>
                      <span className={`badge delivery-${a.delivery}`}>{label}</span>
                      {confirmed.map((c) => (
                        <span key={c} className="chip-static">
                          {c}
                        </span>
                      ))}
                      {unconfirmed.length > 0 && <span className="badge badge-warn">Unconfirmed · {unconfirmed.join(', ')}</span>}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </section>
      )}
      <PageFooter page={page} noun="alert" />
    </>
  );
}

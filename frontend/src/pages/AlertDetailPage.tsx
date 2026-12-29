import { Link, useParams, useSearchParams } from 'react-router-dom';
import Evidence from './Evidence';
import { fetchAlert } from '../api/client';
import type { AlertDetail } from '../api/types';
import ControlChips from '../components/ControlChips';
import ErrorBanner from '../components/ErrorBanner';
import RiskBadge from '../components/RiskBadge';
import Skeleton from '../components/Skeleton';
import { useAsync } from '../hooks/useAsync';
import { formatDateTime, humanize } from '../util/format';
import { deliverySummary } from '../util/channels';
import { rangeQuery } from '../util/timeRange';

/**
 * One alert: the rule, the event that raised it (or a note that
 * retention has since purged it - the alert is evidence and outlives
 * it), plus confirmed and unconfirmed delivery channels.
 */
export default function AlertDetailPage() {
  const { alertId = '' } = useParams();
  const [params] = useSearchParams();
  const link = rangeQuery(params);
  const { data, error, loading, reload } = useAsync<AlertDetail>(() => fetchAlert(alertId), [alertId]);
  const delivery = data && deliverySummary(data);

  return (
    <>
      <div className="page-title">
        <div>
          <p className="muted small">
            <Link to={`/alerts${link}`}>← All alerts</Link>
          </p>
          <h1>{data?.alert.ruleName ?? (data ? 'Deleted rule' : 'Alert')}</h1>
        </div>
      </div>

      {error && <ErrorBanner message={error} onRetry={reload} />}
      {!error && loading && <Skeleton rows={2} />}

      {data && delivery && (
        <div className="grid-2">
          <section className="card">
            <h2>Delivery</h2>
            <dl className="details">
              <dt>Status</dt>
              <dd>{delivery.label}{data.alert.deliveredAt && ' · ' + formatDateTime(data.alert.deliveredAt)}</dd>
              <dt>Fired</dt>
              <dd>{formatDateTime(data.alert.triggeredAt)}</dd>
              <dt>Rule</dt>
              <dd>{data.alert.ruleId ? <Link to={`/rules${link}`}>{data.alert.ruleName}</Link> : <span className="muted">deleted since</span>}</dd>
              <dt>Configured</dt>
              <dd>{data.configuredChannels.length > 0 ? data.configuredChannels.join(', ') : <span className="muted">none today</span>}</dd>
              <dt>Confirmed</dt>
              <dd>{delivery.confirmed.length > 0 ? delivery.confirmed.join(', ') : '—'}</dd>
              <dt>Unconfirmed</dt>
              <dd>{delivery.pending ? 'Delivery in progress' : delivery.unconfirmed.length > 0 ? <span className="badge badge-warn">{delivery.unconfirmed.join(', ')}</span> : '—'}</dd>
            </dl>
            {(data.alert.delivery === 'FAILED' || data.alert.delivery === 'PARTIAL') && (
              <p className="muted small">A provider may have accepted a message before its confirmation was saved.</p>
            )}
          </section>

          <section className="card">
            <h2>Event</h2>
            {!data.alert.evidenceVerified ? (
              <p className="delivery-warning">
                <strong>Unverified legacy evidence.</strong> This alert recorded event ID <code>{data.alert.eventId}</code> without a verified evidence reference.
              </p>
            ) : !data.alert.event ? (
              <p className="muted">
                The matching event is unavailable. The alert retains its original evidence reference for <code>{data.alert.eventId}</code>.
              </p>
            ) : (
              <>
                <div className="detail-head">
                  <RiskBadge level={data.alert.event.riskLevel} />
                  {data.alert.event.anomalous && <span className="badge badge-anomalous">Anomalous</span>}
                </div>
                <dl className="details">
                  <dt>Event id</dt>
                  <dd>
                    <Link to={`/audit-log?event=${encodeURIComponent(data.alert.event.eventId)}${link.replace('?', '&')}`}>
                      <code>{data.alert.event.eventId}</code>
                    </Link>
                  </dd>
                  <dt>Occurred</dt>
                  <dd>{formatDateTime(data.alert.event.occurredAt)}</dd>
                  <dt>Type</dt>
                  <dd>{humanize(data.alert.event.eventType)}</dd>
                  <dt>Action</dt>
                  <dd>{data.alert.event.action ?? '—'}</dd>
                  <dt>Resource</dt>
                  <dd>{data.alert.event.resource ?? '—'}</dd>
                  <dt>User</dt>
                  <dd>{data.alert.event.userId ?? '—'}</dd>
                  <dt>Controls</dt>
                  <dd>
                    <ControlChips controls={data.alert.event.controls} max={12} />
                  </dd>
                </dl>
              </>
            )}
            {data.alert.evidenceVerified && (
              <Evidence context={data.alert.event ? data.context : null} reference={data.alert} />
            )}
          </section>
        </div>
      )}
    </>
  );
}

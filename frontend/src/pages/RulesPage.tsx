import { useEffect, useMemo, useState } from 'react';
import { Link, useLocation, useSearchParams } from 'react-router-dom';
import { deleteRule, fetchAlerts, fetchRules, updateRule } from '../api/client';
import type { AlertRow, AlertRule, EventType, RiskLevel } from '../api/types';
import ConfirmDialog from '../components/ConfirmDialog';
import EmptyState from '../components/EmptyState';
import ErrorBanner from '../components/ErrorBanner';
import Skeleton from '../components/Skeleton';
import { useToast } from '../components/Toast';
import { useAsync } from '../hooks/useAsync';
import { humanize, relativeTime } from '../util/format';
import { rangeQuery } from '../util/timeRange';
import { useAuth } from '../auth/AuthContext';
import { customerAccess } from '../auth/access';
import { isSharedDemo } from '../auth/demo';
import RuleEditor, { EMPTY_DRAFT, draftOf, toRequest, type RuleDraftState } from './RuleEditor';

const LAST_FIRED_SAMPLE = 500;

/**
 * A customer's alert rules: enable or disable in place, edit in a
 * dialog with live validation and a dry run, delete with a warning that
 * history keeps the alerts the rule raised. "Last fired" comes from the
 * alert feed rather than a per-rule query: the newest few hundred alerts
 * name every rule that has fired recently. An operator viewing as a
 * customer sees the rules and nothing that changes them: the gateway
 * refuses writes with the acting header, and the page says so up front
 * rather than offering buttons that would 403.
 */
export default function RulesPage() {
  const [params, setParams] = useSearchParams();
  const link = rangeQuery(params);
  const { notify } = useToast();
  const { me } = useAuth();
  const demo = isSharedDemo();
  const { canPreview, canManage } = customerAccess(me);
  const rules = useAsync<AlertRule[]>(fetchRules, []);
  const recent = useAsync<AlertRow[]>(() => fetchAlerts({ limit: LAST_FIRED_SAMPLE }), []);
  const [saving, setSaving] = useState<Set<string>>(new Set());
  const [editing, setEditing] = useState<AlertRule | null>(null);
  const [creating, setCreating] = useState<RuleDraftState | null>(null);
  const [deleting, setDeleting] = useState<AlertRule | null>(null);

  // Consume the explorer draft once. Keep old bookmarked links working.
  const { state } = useLocation();
  useEffect(() => {
    if (state?.ruleDraft) {
      if (canPreview && state.customerId === me?.customerId) {
        setCreating({ ...EMPTY_DRAFT, ...state.ruleDraft });
      }
      setParams(params, { replace: true, state: null });
      return;
    }
    if (params.get('new') !== '1') return;
    if (canPreview) setCreating({
      ...EMPTY_DRAFT,
      name: params.get('name') ?? '',
      eventType: (params.get('eventType') as EventType | null) ?? '',
      riskThreshold: (params.get('riskThreshold') as RiskLevel | null) ?? '',
      conditionExpression: params.get('condition') ?? '',
    });
    const next = new URLSearchParams(params);
    for (const key of ['new', 'name', 'eventType', 'riskThreshold', 'condition']) next.delete(key);
    setParams(next, { replace: true });
  }, [params, setParams, canPreview, state, me?.customerId]);

  const lastFired = useMemo(() => {
    const map = new Map<string, string>();
    for (const a of recent.data ?? []) {
      if (a.ruleId && !map.has(a.ruleId)) map.set(a.ruleId, a.triggeredAt);
    }
    return map;
  }, [recent.data]);

  async function toggle(rule: AlertRule) {
    if (!canManage || saving.has(rule.ruleId)) return;
    setSaving(ids => new Set(ids).add(rule.ruleId));
    const flipped = { ...rule, enabled: !rule.enabled };
    rules.setData((list) => (list ? list.map((r) => (r.ruleId === rule.ruleId ? flipped : r)) : list));
    try {
      const saved = await updateRule(rule.ruleId, toRequest({ ...draftOf(rule), enabled: !rule.enabled }));
      rules.setData((list) => (list ? list.map((r) => (r.ruleId === rule.ruleId ? saved : r)) : list));
      notify(`${rule.name} ${saved.enabled ? 'enabled' : 'disabled'}`);
    } catch {
      rules.setData((list) => (list ? list.map((r) => (r.ruleId === rule.ruleId ? rule : r)) : list));
      notify(`Could not update ${rule.name}. Try again.`, 'error');
    } finally {
      setSaving(ids => {
        const next = new Set(ids);
        next.delete(rule.ruleId);
        return next;
      });
    }
  }

  function onSaved(saved: AlertRule, created: boolean) {
    rules.setData((list) => {
      if (!list) return [saved];
      return created ? [...list, saved].sort((a, b) => a.name.localeCompare(b.name)) : list.map((r) => (r.ruleId === saved.ruleId ? saved : r));
    });
    setEditing(null);
    setCreating(null);
    notify(created ? `${saved.name} created.` : `${saved.name} saved.`);
  }

  async function remove(rule: AlertRule) {
    if (!canManage) return;
    await deleteRule(rule.ruleId);
    rules.setData((list) => (list ? list.filter((r) => r.ruleId !== rule.ruleId) : list));
    setDeleting(null);
    notify(`${rule.name} deleted.`);
  }

  return (
    <>
      <div className="page-title">
        <div>
          <h1>Rules</h1>
          <p className="muted">
            {me?.actingAs ? `Read-only while viewing as ${me.actingAsName ?? me.actingAs}.`
              : canManage ? 'Choose which events trigger notifications.'
              : demo && canPreview ? 'Test rules on synthetic events. Changes stay in the preview.'
              : canPreview ? 'Test conditions against past events. Changes stay in the preview.'
              : 'Read-only access. Review the conditions that trigger notifications.'}
          </p>
        </div>
        {canPreview && (
          <button type="button" className="btn btn-primary" onClick={() => setCreating({ ...EMPTY_DRAFT })}>
            {canManage ? 'New rule' : 'Test a rule'}
          </button>
        )}
      </div>

      {rules.error && <ErrorBanner message={rules.error} onRetry={rules.reload} />}
      {!rules.error && rules.loading && <Skeleton rows={3} />}

      {rules.data && rules.data.length === 0 && (
        <section className="card">
          <EmptyState
            title="No rules yet"
            action={
              !canManage ? undefined : (
                <button type="button" className="btn btn-primary" onClick={() => setCreating({ ...EMPTY_DRAFT })}>
                  Create the first one
                </button>
              )
            }
          >
            {canManage ? 'Start with failed logins or exports.' : 'No alert rules are configured for this customer.'}
          </EmptyState>
        </section>
      )}

      {rules.data && rules.data.length > 0 && (
        <section className="card table-card">
          <table className="rule-list">
            <caption className="sr-only">Alert rules</caption>
            <thead>
              <tr>
                <th scope="col">Enabled</th>
                <th scope="col">Rule</th>
                <th scope="col">Matches</th>
                <th scope="col">Notify</th>
                <th scope="col">Last fired</th>
                {canPreview && <th scope="col">
                  <span className="sr-only">Actions</span>
                </th>}
              </tr>
            </thead>
            <tbody>
              {rules.data.map((r) => {
                const fired = lastFired.get(r.ruleId);
                return (
                  <tr key={r.ruleId} className={r.enabled ? '' : 'row-disabled'}>
                    <td>
                      {!canManage ? (
                        <span className="badge">{r.enabled ? 'On' : 'Off'}</span>
                      ) : (
                        <label className="switch">
                          <input type="checkbox" disabled={saving.has(r.ruleId)} checked={r.enabled} onChange={() => toggle(r)} aria-label={`${r.name} enabled`} />
                          <span aria-hidden="true" />
                        </label>
                      )}
                    </td>
                    <td>
                      <div className="rule-name">{r.name}</div>
                      {r.description && <div className="muted small">{r.description}</div>}
                    </td>
                    <td className="small">
                      {r.eventType ? humanize(r.eventType) : 'Any type'}
                      {r.riskThreshold ? `, risk ≥ ${humanize(r.riskThreshold)}` : ''}
                      {r.conditionExpression && (
                        <div>
                          <code className="condition">{r.conditionExpression}</code>
                        </div>
                      )}
                    </td>
                    <td>
                      {r.notificationChannels.length === 0 && <span className="muted small">nobody</span>}
                      {r.notificationChannels.map((c) => (
                        <span key={c} className="chip-static">
                          {c}
                        </span>
                      ))}
                    </td>
                    <td className="nowrap small">
                      {fired ? (
                        <Link to={`/alerts?ruleId=${encodeURIComponent(r.ruleId)}${link.replace('?', '&')}`} title={fired}>
                          {relativeTime(fired)}
                        </Link>
                      ) : (
                        <span className="muted">{recent.error ? 'Unavailable' : recent.loading ? '…' : 'not recently'}</span>
                      )}
                    </td>
                    {canPreview && <td className="row-actions">
                      <button type="button" className="btn btn-ghost" disabled={saving.has(r.ruleId)} onClick={() => setEditing(r)}>
                        {canManage ? 'Edit' : 'Preview'}
                      </button>
                      {canManage && <button type="button" className="btn btn-ghost danger" disabled={saving.has(r.ruleId)} onClick={() => setDeleting(r)}>
                        Delete
                      </button>}
                    </td>}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </section>
      )}

      {canPreview && editing && <RuleEditor rule={editing} onClose={() => setEditing(null)} onSaved={canManage ? onSaved : undefined} />}
      {canPreview && creating && <RuleEditor rule={null} initial={creating} onClose={() => setCreating(null)} onSaved={canManage ? onSaved : undefined} />}
      {canManage && deleting && (
        <ConfirmDialog title="Delete this rule?" confirmLabel="Delete rule" onConfirm={() => remove(deleting)} onClose={() => setDeleting(null)}>
          <p>
            <strong>{deleting.name}</strong> will stop firing after the next rule refresh.
          </p>
          <p className="muted small">
            {lastFired.has(deleting.ruleId) ? 'It has fired before. ' : ''}
            Alerts it raised stay in the history as evidence.
          </p>
        </ConfirmDialog>
      )}
    </>
  );
}

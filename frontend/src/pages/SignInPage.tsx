import { useId, useState, type FormEvent } from 'react';
import { Navigate, useLocation, useNavigate } from 'react-router-dom';
import { CUSTOMER_ROLES } from '../api/types';
import { useAuth } from '../auth/AuthContext';
import { Brand } from '../components/Icon';
import paper from '../paper.webp';
import { loadDevSession, safeReturnTo, type DevSession } from '../auth/session';
import { humanize } from '../util/format';

interface LocationState {
  returnTo?: string;
}

const ROLE_HELP: Record<DevSession['role'], string> = {
  auditor: 'Review activity, rules and report summaries. Read-only.',
  analyst: 'Preview rules and export evidence. Only admins can save rules.',
  admin: 'Manage and preview rules, and export evidence.',
};

/**
 * Two doors, chosen by what the gateway said in /config.json. With auth
 * enforced there is one button: Cognito's hosted UI does the rest and
 * returns to /callback. With auth open (local development) you type the
 * customer id, choose your customer role and tick "operator" if you want the
 * platform view; the console sends those as the headers the open
 * gateway honours. Nothing here is a real credential.
 */
export default function SignInPage() {
  const { config, me, loading, configError, signInDev, signInCognito } = useAuth();
  const location = useLocation();
  const navigate = useNavigate();
  const returnTo = safeReturnTo((location.state as LocationState | null)?.returnTo);
  const remembered = loadDevSession();
  const [customerId, setCustomerId] = useState(remembered?.customerId ?? '');
  const [role, setRole] = useState<DevSession['role']>(remembered?.role ?? 'auditor');
  const [operator, setOperator] = useState(remembered?.operator ?? false);
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);
  const idField = useId();
  const roleField = useId();
  const opField = useId();

  if (me) return <Navigate to={returnTo} replace />;

  async function onDevSubmit(e: FormEvent) {
    e.preventDefault();
    const id = customerId.trim();
    if (!id) {
      setProblem('Enter a customer id.');
      return;
    }
    setBusy(true);
    setProblem(null);
    try {
      await signInDev({ customerId: id, role, operator });
      navigate(returnTo, { replace: true });
    } catch {
      setProblem('Could not open this account. Check the customer ID and gateway connection.');
    } finally {
      setBusy(false);
    }
  }

  async function onCognito() {
    setBusy(true);
    setProblem(null);
    try {
      await signInCognito(returnTo);
    } catch (e) {
      setProblem(e instanceof Error ? e.message : 'Could not start sign-in.');
      setBusy(false);
    }
  }

  return (
    <main className="centered entry">
      <div className="sign-in sheet">
        <section>
        <Brand />
        <h1>Sign in</h1>
        <p className="muted">Review activity, investigate alerts and collect evidence for your next audit.</p>
        {problem && <p className="error" role="alert">{problem}</p>}
        {configError && (
          <p className="error" role="alert">
            {configError}
          </p>
        )}
        {!configError && loading && <div className="skeleton skeleton-row" aria-label="Loading" role="status" />}

        {config?.authEnabled && (
          <>
            <button type="button" className="btn btn-primary wide" onClick={onCognito} disabled={busy}>
              Sign in with Cognito
            </button>
            <p className="muted small">You will be sent to the hosted sign-in page and brought back here.</p>
          </>
        )}

        {config && !config.authEnabled && (
          <form onSubmit={onDevSubmit} noValidate>
            <p className="dev-note">
              <strong>Local development.</strong> Authentication is off. Use synthetic data only.
            </p>
            <div className="customer-field">
              <label htmlFor={idField}>Customer id</label>
              <button type="button" className="link sample-account" onClick={() => setCustomerId('helios-payments')}>Use demo customer</button>
            </div>
            <input
              id={idField}
              value={customerId}
              onChange={(e) => setCustomerId(e.target.value)}
              placeholder="helios-payments"
              autoComplete="off"
              autoFocus
            />
            <label htmlFor={roleField}>Customer role</label>
            <select id={roleField} value={role} aria-describedby={roleField + '-help'}
              onChange={e => setRole(e.target.value as DevSession['role'])}>
              {CUSTOMER_ROLES.map(r => <option key={r} value={r.toLowerCase()}>{humanize(r)}</option>)}
            </select>
            <p id={roleField + '-help'} className="muted small role-help" aria-live="polite">{ROLE_HELP[role]}</p>
            <label className="check" htmlFor={opField}>
              <input id={opField} type="checkbox" checked={operator} onChange={(e) => setOperator(e.target.checked)} />
              Platform operator (read-only across customers)
            </label>
            <button type="submit" className="btn btn-primary wide" disabled={busy}>
              Continue
            </button>
          </form>
        )}
        </section>
        <img src={paper} alt="" width="1280" height="1601" />
      </div>
    </main>
  );
}

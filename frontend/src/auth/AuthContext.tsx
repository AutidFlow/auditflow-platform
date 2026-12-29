import { Fragment, createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { Navigate, useLocation } from 'react-router-dom';
import { ApiError, UnauthorizedError, fetchConfig, fetchMe, setAuthHeaders, setUnauthorizedHandler } from '../api/client';
import type { ConsoleConfig, Me } from '../api/types';
import { createOidc, type Oidc, type OidcSession } from './oidc';
import { isDemoIdentity, isSharedDemo } from './demo';
import { customerAccess } from './access';
import { rangeQuery } from '../util/timeRange';
import { idleExpired, watchForIdle } from './idle';
import { lastActivity, loadActingAs, loadDevSession, saveActingAs, saveActivity, saveDevSession, scopeKey, viewAs, type ActingAs, type DevSession } from './session';

/**
 * Who is signed in, app-wide, and how. On first load the console asks
 * the gateway for /config.json: auth off means the dev sign-in page
 * (the customer id and roles travel as headers); auth on means Cognito
 * (the ID token travels as a bearer). Either way the answer to "who am
 * I?" comes from GET /api/v1/me, which the gateway decides.
 */
export interface AuthState {
  /** null until /config.json has answered */
  config: ConsoleConfig | null;
  me: Me | null;
  /** Only the first anonymous visit may carry a deep link through sign-in. */
  allowDeepLink: boolean;
  /** true while config or the first /me is in flight */
  loading: boolean;
  /** set when /config.json itself failed */
  configError: string | null;
  /** the Cognito session, when auth is enforced and someone is signed in */
  oidcSession: Omit<OidcSession, 'idToken'> | null;
  signInDev: (session: DevSession) => Promise<void>;
  signInCognito: (returnTo: string) => Promise<void>;
  completeCognitoSignIn: () => Promise<string>;
  signOut: () => Promise<void>;
  /** operators: run every request as this customer (null = yourself) */
  actAs: (customerId: string | null, reason?: string) => Promise<void>;
  /** Require the current grant before acting on data already in memory. */
  revalidate: (signal: AbortSignal) => Promise<boolean>;
  /** a 401 arrived: forget the session so the guard redirects */
  sessionEnded: () => void;
}

const AuthContext = createContext<AuthState | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [config, setConfig] = useState<ConsoleConfig | null>(null);
  const [configError, setConfigError] = useState<string | null>(null);
  const [me, setMe] = useState<Me | null>(null);
  const [allowDeepLink, setAllowDeepLink] = useState(false);
  const [loading, setLoading] = useState(true);
  const [oidcSession, setOidcSession] = useState<AuthState['oidcSession']>(null);
  const oidc = useRef<Oidc | null>(null);
  const dev = useRef<DevSession | null>(null);
  const signedHome = useRef<string | undefined>(undefined);

  // the one place the API learns how to authenticate a request
  const loadMe = useCallback(async (local: DevSession | null, acting: ActingAs | null, homeScope = acting?.homeScope) => {
    const provider = oidc.current;
    async function credentials() {
      const headers: Record<string, string> = {};
      if (provider) {
        const session = await provider.currentUser();
        if (!session || session === 'expired') throw new UnauthorizedError();
        headers.Authorization = `Bearer ${session.idToken}`;
      } else if (local) {
        headers['X-Customer-Id'] = local.customerId;
        headers['X-Roles'] = local.role + (local.operator ? ',operator' : '');
      }
      return headers;
    }
    async function requireCurrent(headers: Record<string, string>) {
      // A second renewal can race the gateway's response. Never attach
      // support context or resume a pending call under a superseded token.
      if (provider && (await credentials()).Authorization !== headers.Authorization) throw new UnauthorizedError();
    }
    // Keep the current pages and credentials paired while checking the
    // candidate. A refusal must not leave new headers under an old banner.
    async function verifyView() {
      let headers!: Record<string, string>;
      let view!: AbortSignal;
      const identity = await fetchMe(async signal => {
        view = signal;
        if (provider && acting) {
          // Even /me with a support reason can write an access receipt.
          // Check the exact candidate token at home first, including on
          // a retry, renewal or when restoring a saved view in this tab.
          if (!homeScope) throw new UnauthorizedError();
          const home = await fetchMe(async () => {
            headers = await credentials();
            return headers;
          });
          signal.throwIfAborted();
          if (!home.roles.includes('OPERATOR') || scopeKey(home) !== homeScope) throw new UnauthorizedError();
          await requireCurrent(headers);
        } else {
          headers = await credentials();
        }
        if (acting) {
          headers['X-Acting-Customer-Id'] = acting.customerId;
          headers['X-Acting-Reason'] = encodeURIComponent(acting.reason);
        }
        return headers;
      });
      try {
        await requireCurrent(headers);
      } finally {
        view.throwIfAborted();
      }
      return { identity, headers };
    }
    const { identity: verified, headers } = await verifyView();
    if (provider && !acting && homeScope && scopeKey(verified) !== homeScope) throw new UnauthorizedError();
    if (!customerAccess(verified).role && !verified.roles.includes('OPERATOR')) {
      throw new UnauthorizedError();
    }
    if ((verified.actingAs ?? null) !== (acting?.customerId ?? null)) {
      throw new Error('The gateway did not confirm the requested customer.');
    }
    // Never send a draft, search or download under a renewed token until the
    // gateway confirms the same principal, customer, view and permissions.
    let accepted = headers;
    setAuthHeaders(async signal => {
      const current = await credentials();
      signal.throwIfAborted();
      if (provider && current.Authorization !== accepted.Authorization) {
        const renewed = await verifyView().catch(error => {
          if (error instanceof ApiError && error.status === 403) throw new UnauthorizedError();
          throw error;
        });
        signal.throwIfAborted();
        if (scopeKey(verified) !== scopeKey(renewed.identity)) throw new UnauthorizedError();
        accepted = renewed.headers;
      }
      return accepted;
    });
    signedHome.current = provider ? (acting ? homeScope : scopeKey(verified)) : undefined;
    dev.current = local;
    saveDevSession(local);
    saveActingAs(acting ? { ...acting, homeScope: signedHome.current } : null);
    setMe(verified);
  }, []);

  const clearSession = useCallback((freshVisit = false) => {
    setAuthHeaders();
    setAllowDeepLink(freshVisit);
    dev.current = null;
    signedHome.current = undefined;
    saveActingAs(null);
    saveDevSession(null);
    saveActivity(null);
    setMe(null);
    setOidcSession(null);
  }, []);

  const signOut = useCallback(async () => {
    clearSession();
    await oidc.current?.signOut();
  }, [clearSession]);

  const sessionEnded = useCallback(() => {
    clearSession();
    void oidc.current?.forget();
  }, [clearSession]);

  // Losing authority ends the session from any call site.
  useEffect(() => {
    setUnauthorizedHandler(sessionEnded);
    return () => {
      setUnauthorizedHandler(() => {});
      setAuthHeaders();
    };
  }, [sessionEnded]);

  const revalidate = useCallback(async (signal: AbortSignal) => {
    if (!me || signal.aborted) return false;
    try {
      const current = await fetchMe();
      if (signal.aborted) return false;
      if (scopeKey(current) === scopeKey(me)) return true;
    } catch (error) {
      // The API already handled an expired session. A cancelled check
      // belongs to an earlier view and must never end the new session.
      if (signal.aborted || error instanceof UnauthorizedError
        || (error instanceof DOMException && error.name === 'AbortError')) return false;
    }
    sessionEnded();
    return false;
  }, [me, sessionEnded]);

  // A tab with no outstanding API calls still has protected data on screen.
  // Recheck it on return and while visible. An older tab check cannot end a new session.
  useEffect(() => {
    if (!me || !config?.authEnabled) return;
    const view = new AbortController();
    let pending = false;
    async function check() {
      if (view.signal.aborted || pending || document.hidden) return;
      pending = true;
      try {
        await revalidate(view.signal);
      } finally {
        pending = false;
      }
    }
    const timer = window.setInterval(check, 30_000);
    window.addEventListener('focus', check);
    document.addEventListener('visibilitychange', check);
    return () => {
      view.abort();
      window.clearInterval(timer);
      window.removeEventListener('focus', check);
      document.removeEventListener('visibilitychange', check);
    };
  }, [me, config, revalidate]);

  useEffect(() => {
    if (me && config?.idleSignOutMinutes && config.idleSignOutMinutes > 0) {
      return watchForIdle(config.idleSignOutMinutes, signOut);
    }
  }, [me, config, signOut]);

  function showSession({ email, subject, expiresAt }: OidcSession) {
    setOidcSession({ email, subject, expiresAt });
  }

  useEffect(() => {
    let alive = true;
    (async () => {
      try {
        const loaded = await fetchConfig();
        if (!alive) return;
        if (isSharedDemo()) {
          // Ignore all stored identities. The proxy supplies the fixed customer.
          if (loaded.authEnabled) throw new Error('Unexpected demo configuration.');
          const headers = async () => ({});
          const user = await fetchMe(headers);
          if (!alive) return;
          if (!isDemoIdentity(user)) {
            throw new Error('Unexpected demo identity.');
          }
          setConfig({ ...loaded, idleSignOutMinutes: 0 });
          setAuthHeaders(headers);
          setMe(user);
          return;
        }
        const local = loaded.authEnabled ? null : loadDevSession();
        const acting = loadActingAs();
        const freshTab = !acting && lastActivity() === null;
        if (loaded.authEnabled) {
          const provider = await createOidc(loaded);
          if (!alive) return;
          oidc.current = provider;
          setConfig(loaded);
          if (idleExpired(loaded.idleSignOutMinutes)) {
            await signOut();
            return;
          }
          const session = await provider.currentUser();
          if (!alive) return;
          if (!session || session === 'expired') {
            clearSession(!session && freshTab);
            return;
          }
          showSession(session);
        } else {
          setConfig(loaded);
          if (!local) {
            clearSession(freshTab);
            return;
          }
        }
        try {
          await loadMe(local, acting);
        } catch (e) {
          // a stale acting-as (the operator role was dropped since, say) is a
          // 403 for a session that is otherwise fine: forget the acting-as and
          // ask again as yourself rather than throwing the session away
          if (!alive || loaded.authEnabled || !(e instanceof ApiError) || e.status !== 403 || !acting) throw e;
          saveActingAs(null);
          await loadMe(local, null);
        }
      } catch (e) {
        if (alive && (e instanceof UnauthorizedError || (e instanceof ApiError && e.status === 403))) {
          sessionEnded();
        } else if (alive && !(e instanceof ApiError && e.status === 401)) {
          setConfigError(e instanceof ApiError ? e.message : 'The console could not start. Refresh to try again.');
        }
      } finally {
        if (alive) setLoading(false);
      }
    })();
    return () => {
      alive = false;
    };
  }, [loadMe, signOut, clearSession, sessionEnded]);

  const signInDev = useCallback(
    async (session: DevSession) => {
      if (config?.authEnabled !== false || isSharedDemo()) throw new Error('Local sign-in is disabled.');
      await loadMe(session, null);
    },
    [loadMe, config],
  );

  const signInCognito = useCallback(async (returnTo: string) => {
    if (!oidc.current) throw new Error('Cognito sign-in is not configured');
    clearSession();
    await oidc.current.signIn(returnTo);
  }, [clearSession]);

  const completeCognitoSignIn = useCallback(async () => {
    if (!oidc.current) throw new Error('Cognito sign-in is not configured');
    const returnTo = await oidc.current.completeSignIn();
    const session = await oidc.current.currentUser();
    if (!session || session === 'expired') throw new Error('Cognito did not return a session.');
    await loadMe(null, null);
    showSession(session);
    return returnTo;
  }, [loadMe]);

  const actAs = useCallback(
    async (customerId: string | null, reason = '') => {
      if (!me?.roles.includes('OPERATOR')) throw new Error('Only operators can view another customer.');
      const next = customerId === null || customerId === me.customerId ? null : viewAs(customerId, reason);
      const home = signedHome.current;
      try {
        await loadMe(dev.current, next, home);
      } catch (error) {
        if (error instanceof UnauthorizedError && home && home === signedHome.current) sessionEnded();
        throw error;
      }
    },
    [loadMe, me, sessionEnded],
  );

  const value = useMemo<AuthState>(
    () => ({
      config,
      me,
      allowDeepLink,
      loading,
      configError,
      oidcSession,
      signInDev,
      signInCognito,
      completeCognitoSignIn,
      signOut,
      actAs,
      revalidate,
      sessionEnded,
    }),
    [config, me, allowDeepLink, loading, configError, oidcSession, signInDev, signInCognito, completeCognitoSignIn, signOut, actAs, revalidate, sessionEnded],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthState {
  const state = useContext(AuthContext);
  if (!state) throw new Error('useAuth outside AuthProvider');
  return state;
}

/** Route guard: anonymous visitors are sent to sign in, and come back here after. */
export function RequireAuth({ children }: { children: ReactNode }) {
  const { me, allowDeepLink, loading, configError } = useAuth();
  const location = useLocation();
  // A router transition may commit after the new identity. Never mount
  // a page with the previous customer's filters under the new headers.
  // Keep the requested operator scope through bootstrap. A 403 can clear
  // storage and restore the operator's account before the first page opens.
  const [previous, setPrevious] = useState(() => isSharedDemo() ? null : me?.actingAs ?? loadActingAs()?.customerId ?? null);
  const acting = me?.actingAs ?? null;
  const switched = me && previous !== acting;
  const platformOnly = !!me && !acting && !customerAccess(me).role && me.roles.includes('OPERATOR');
  const home = (platformOnly ? '/operator' : '/dashboard') + rangeQuery(new URLSearchParams(location.search));
  const redirect = (switched && location.pathname + location.search !== home)
    || (platformOnly && !['/operator', '/settings'].includes(location.pathname));
  useEffect(() => {
    if (!loading && !redirect) setPrevious(acting);
  }, [acting, loading, redirect]);

  if (configError) {
    return (
      <main className="centered">
        <div className="card narrow" role="alert">
          <h1>AuditFlow</h1>
          <p>{configError}</p>
        </div>
      </main>
    );
  }
  if (loading) {
    return (
      <main className="centered" aria-busy="true">
        <div className="skeleton skeleton-block" aria-label="Loading" />
      </main>
    );
  }
  if (!me) {
    if (isSharedDemo()) {
      return <main className="centered"><div role="alert">
        <h1>Demo access ended</h1>
        <button type="button" className="btn" onClick={() => window.location.reload()}>Reload demo</button>
      </div></main>;
    }
    // An expired session's URL can contain an event ID, search or user name.
    // The next person signing in may belong to a different customer.
    const returnTo = allowDeepLink ? location.pathname + location.search : home;
    return <Navigate to="/sign-in" replace state={{ returnTo }} />;
  }
  if (redirect) return <Navigate to={home} replace />;
  // Discard cached reports, open drawers, drafts and optimistic updates
  // synchronously. A refetch in an effect leaves old data on screen first.
  return <Fragment key={scopeKey(me)}>{children}</Fragment>;
}

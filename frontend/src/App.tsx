import { Component, lazy, Suspense, type ReactNode } from 'react';
import { Navigate, Route, Routes } from 'react-router-dom';
import { RequireAuth } from './auth/AuthContext';
import { demoBase, isSharedDemo } from './auth/demo';
import AppShell from './components/AppShell';
const AlertDetailPage = lazy(() => import('./pages/AlertDetailPage'));
const AlertsPage = lazy(() => import('./pages/AlertsPage'));
const AuditLogPage = lazy(() => import('./pages/AuditLogPage'));
const CallbackPage = lazy(() => import('./pages/CallbackPage'));
const DashboardPage = lazy(() => import('./pages/DashboardPage'));
const OperatorPage = lazy(() => import('./pages/OperatorPage'));
const SettingsPage = lazy(() => import('./pages/SettingsPage'));
const ReportsPage = lazy(() => import('./pages/ReportsPage'));
const RulesPage = lazy(() => import('./pages/RulesPage'));
const SignInPage = lazy(() => import('./pages/SignInPage'));

const AccessLogPage = lazy(() => import('./pages/AccessLogPage'));

class PageError extends Component<{ children: ReactNode }> {
  state = { failed: false };
  static getDerivedStateFromError() { return { failed: true }; }
  render() {
    if (!this.state.failed) return this.props.children;
    return <main className="centered"><div role="alert">
      <h1>Could not open this page</h1>
      <p>Reload to get the latest console.</p>
      <button type="button" className="btn" onClick={() => window.location.reload()}>Reload</button>
      <a href={demoBase() + '/dashboard'}>Return to dashboard</a>
    </div></main>;
  }
}

/**
 * Route table only - main.tsx supplies the BrowserRouter and
 * AuthProvider, tests supply a MemoryRouter instead. Everything under
 * the AppShell layout route requires a signed-in session.
 */
export default function App() {
  const demo = isSharedDemo();
  return (
    <PageError><Suspense fallback={<p role="status">Loading…</p>}><Routes>
      {!demo && <Route path="/sign-in" element={<SignInPage />} />}
      {!demo && <Route path="/callback" element={<CallbackPage />} />}
      <Route
        element={
          <RequireAuth>
            <AppShell />
          </RequireAuth>
        }
      >
        <Route path="/dashboard" element={<DashboardPage />} />
        <Route path="/audit-log" element={<AuditLogPage />} />
        <Route path="/alerts" element={<AlertsPage />} />
        <Route path="/alerts/:alertId" element={<AlertDetailPage />} />
        <Route path="/rules" element={<RulesPage />} />
        <Route path="/reports" element={<ReportsPage />} />
        {!demo && <Route path="/operator" element={<OperatorPage />} />}
        <Route path="/access-log" element={<AccessLogPage />} />
        {!demo && <Route path="/settings" element={<SettingsPage />} />}
      </Route>
      <Route path="*" element={<Navigate to="/dashboard" replace />} />
    </Routes></Suspense></PageError>
  );
}

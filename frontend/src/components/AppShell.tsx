import { useEffect, useState } from 'react';
import { NavLink, Outlet, useLocation, useNavigate, useSearchParams } from 'react-router-dom';
import { useAuth } from '../auth/AuthContext';
import { customerAccess } from '../auth/access';
import { AUDITOR_BASE, isSharedDemo } from '../auth/demo';
import { humanize } from '../util/format';
import { rangeQuery } from '../util/timeRange';
import ActingBanner from './ActingBanner';
import Dialog from './Dialog';
import Icon, { Brand } from './Icon';
import Shortcuts from './Shortcuts';
import TimeRangePicker from './TimeRangePicker';
import { ToastProvider } from './Toast';

const NAV = [
  { to: '/dashboard', label: 'Dashboard', icon: 'dashboard' },
  { to: '/audit-log', label: 'Audit log', icon: 'log' },
  { to: '/alerts', label: 'Alerts', icon: 'alerts' },
  { to: '/rules', label: 'Rules', icon: 'rules' },
  { to: '/reports', label: 'Reports', icon: 'reports' },
  { to: '/access-log', label: 'Access history', icon: 'access' },
  { to: '/operator', label: 'Operator', icon: 'operator' },
  { to: '/settings', label: 'Settings', icon: 'settings' },
] as const;

function toggleTheme() {
  const root = document.documentElement;
  const dark = root.dataset.theme ? root.dataset.theme === 'dark' : window.matchMedia?.('(prefers-color-scheme: dark)').matches;
  root.dataset.theme = dark ? 'light' : 'dark';
  try { localStorage.setItem('auditflow.theme', root.dataset.theme); } catch { /* Session only. */ }
}

// Plain links start a fresh /me check. Only carry the section across views,
// never the current search, draft, history state or an arbitrary return URL.
function DemoView({ customer, page, auditor }: { customer?: string; page: string; auditor: boolean }) {
  return <div className="demo-view">
    <div className="demo-name">
      <Brand />
      <strong>{customer}</strong>
      <div className="muted small">Synthetic demo</div>
    </div>
    <nav aria-label="Demo view">
      <a href={page} aria-current={!auditor ? 'page' : undefined} title="Preview rules and export evidence">Analyst</a>
      <a href={AUDITOR_BASE + page} aria-current={auditor ? 'page' : undefined} title="Read-only access">Auditor</a>
    </nav>
  </div>;
}

export default function AppShell() {
  const { me, signOut, config } = useAuth();
  const navigate = useNavigate();
  const location = useLocation();
  const [params] = useSearchParams();
  const [menu, setMenu] = useState(false);
  const [search, setSearch] = useState<string | null>(null);
  const range = rangeQuery(params);
  const operator = me?.roles.includes('OPERATOR');
  const demo = isSharedDemo();
  const customer = me?.actingAsName ?? me?.actingAs ?? me?.customerName ?? me?.customerId;
  const { role: customerRole } = customerAccess(me);
  const role = customerRole ? humanize(customerRole) : 'Operator';
  const access = me?.actingAs ? 'Read-only' : role;
  const items = NAV.filter(item => (item.icon !== 'operator' || operator) && (!demo || item.icon !== 'settings')
    && (customerRole || me?.actingAs || item.icon === 'operator' || item.icon === 'settings'));
  const target = (item: typeof NAV[number]) => item.to + range;
  const matches = items.filter(item => item.label.toLowerCase().includes(search?.trim().toLowerCase() ?? ''));

  useEffect(() => {
    setMenu(false);
    setSearch(null);
    document.title = (NAV.find(i => location.pathname.startsWith(i.to))?.label ?? 'Console') + ' · AuditFlow';
  }, [location.pathname]);

  useEffect(() => {
    function key(e: KeyboardEvent) {
      if (e.key.toLowerCase() !== 'k' || !(e.ctrlKey || e.metaKey)) return;
      if (document.querySelector('[role="dialog"]')) return;
      e.preventDefault();
      setSearch('');
    }
    document.addEventListener('keydown', key);
    return () => document.removeEventListener('keydown', key);
  }, []);

  const links = <nav aria-label="Main">
    {items.map(item => <NavLink key={item.to} to={target(item)} onClick={() => setMenu(false)}>
      <Icon name={item.icon} />{item.label}
    </NavLink>)}
  </nav>;
  const account = <div className="sidebar-foot">
    <div className="who">
      <strong>{me?.customerName ?? me?.customerId}</strong>
      <div className="account-role"><span className="badge badge-role">{role}</span>{operator && customerRole && 'Operator'}</div>
      <div className="muted small">{demo
        ? customerRole === 'AUDITOR' ? 'Read-only access' : 'Rule previews and evidence exports'
        : config?.authEnabled ? 'Cognito' : 'Local session'}</div>
    </div>
    {!demo && <button type="button" className="side-button" onClick={async () => {
      await signOut();
      navigate('/sign-in', { replace: true });
    }}><Icon name="exit" />Sign out</button>}
  </div>;

  return <ToastProvider>
    <div className="shell">
      <a className="skip" href="#main">Skip to content</a>
      <aside className="sidebar">
        <Brand />
        <button type="button" className="jump" onClick={() => setSearch('')}><Icon name="search" />Go to… <kbd>Ctrl K</kbd></button>
        {links}
        {account}
      </aside>
      <div className="content">
        <header className={demo ? 'topbar demo-topbar' : 'topbar'}>
          <button type="button" className="icon-button nav-toggle" aria-label="Show navigation" aria-expanded={menu} onClick={() => setMenu(true)}><Icon name="menu" /></button>
          {demo ? <DemoView customer={customer} auditor={customerRole === 'AUDITOR'}
            page={items.find(item => location.pathname === item.to || location.pathname.startsWith(item.to + '/'))?.to ?? '/dashboard'} />
            : <div className="workspace"><Icon name="access" />{customer}</div>}
          {!['/access-log', '/settings'].includes(location.pathname) && <TimeRangePicker />}
          <button className="icon-button" type="button" aria-label="Toggle color theme" title="Toggle color theme" onClick={toggleTheme}><Icon name="theme" /></button>
        </header>
        {!demo && <div className="mobile-identity">
          <Brand />
          <span>{customer}</span>
          <span className="badge badge-role">{access}</span>
        </div>}
        <main id="main" className="page sheet" tabIndex={-1}>
          <ActingBanner />
          <div key={location.pathname + range}><Outlet /></div>
        </main>
      </div>
      {menu && <Dialog title="AuditFlow" onClose={() => setMenu(false)}>{links}{account}</Dialog>}
      {search !== null && <Dialog title="Go to a page" onClose={() => setSearch(null)}>
        <input autoFocus type="search" aria-label="Find a page" value={search} onChange={e => setSearch(e.target.value)}
          onKeyDown={e => {
            if (e.key === 'Enter' && matches[0]) {
              navigate(target(matches[0]));
              setSearch(null);
            }
          }} />
        {matches.length === 0 && <p>No matching page</p>}
        <nav aria-label="Results">{matches.map(item => <NavLink key={item.to} to={target(item)} onClick={() => setSearch(null)}>
          <Icon name={item.icon} />{item.label}
        </NavLink>)}</nav>
      </Dialog>}
      <Shortcuts />
    </div>
  </ToastProvider>;
}

// Run only in the isolated Docker gate. A locally signed OIDC session replaces
// the external login redirect. The real console, token checks and APIs run unchanged.
import { chromium } from 'playwright-core';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { token } from './fixture.mjs';

const origin = 'http://api-gateway-service:8080';
const sessionKey = 'oidc.user:https://issuer.invalid/local:local-stress';
// The console's preset windows round down to a minute. Include this minute too.
const period = new URLSearchParams({
  from: new Date(Date.now() - 86400000).toISOString(),
  to: new Date(Date.now() + 300000).toISOString(),
});
const customers = ['load-01', 'load-02', 'load-03'];
const refs = JSON.parse(readFileSync('/tmp/references.json', 'utf8'));
const marker = tenant => 'marker-' + tenant.slice(-2);
const button = (page, name) => page.getByRole('button', { name, exact: true });
const nav = (page, name) => page.getByRole('navigation', { name: 'Main' }).getByRole('link', { name, exact: true });
const counts = { sessions: 0, events: 0, alerts: 0, downloads: 0, denials: 0 };
let stage = 'launch Chromium';
let browser;

function check(condition) {
  if (!condition) throw new Error('Gate assertion failed');
}

function isolated(data, tenant) {
  check(!/excluded-49-secret|af1_[0-9a-f]{64}|changed-54|source-probe/i.test(data));
  for (const other of customers) {
    if (other === tenant) continue;
    check(!data.includes(marker(other)) && !data.includes('customer_id=' + other + '/') && !data.includes('source-' + other));
  }
  if (tenant !== customers[0]) check(!/approved_mysql_49|enrolled-orders|mysql-load-01/i.test(data));
}

async function visit(tenant, groups, path, exercise) {
  stage = 'session ' + groups.join('+');
  const context = await browser.newContext({ baseURL: origin, acceptDownloads: true, serviceWorkers: 'block' });
  let failure;
  await context.route('**/*', route => {
    const url = new URL(route.request().url());
    if (url.origin === origin) return route.continue();
    failure = 'unexpected origin';
    return route.abort();
  });
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.on('pageerror', () => { failure = 'uncaught browser error'; });
  const checks = [];
  page.on('response', response => {
    const url = new URL(response.url());
    if (!url.pathname.startsWith('/api/v1/')) return;
    const acting = response.request().headers()['x-acting-customer-id'];
    const scope = acting || (groups.length === 1 && groups[0] === 'operators' ? null : tenant);
    checks.push((async () => {
      isolated(JSON.stringify(response.headers()), scope);
      // Browser navigation can cancel a fetch before it has a body.
      if (await response.finished()) return;
      const body = await response.text();
      // The second source belongs to load-01. Its report names it and nothing it sent.
      isolated(scope === 'load-01' && url.pathname === '/api/v1/reports/SOC2/summary'
        ? body.replace('"sourceId":"source-probe","kind":"api","status":"UNVERIFIED"', '') : body, scope);
      if (!groups.includes('operators')) {
        check(customers.every(id => id === tenant || !body.includes(id)));
      }
    })().catch(() => { failure = 'API scope or capture'; }));
  });
  const id = token(tenant, groups);
  const profile = JSON.parse(Buffer.from(id.split('.')[1], 'base64url'));
  const config = await page.goto('/config.json');
  check(config.ok() && (await config.json()).authEnabled === true);
  await page.evaluate(({ key, user }) => sessionStorage.setItem(key, JSON.stringify(user)), {
    key: sessionKey, user: { id_token: id, profile, expires_at: profile.exp, token_type: 'Bearer' },
  });
  const [me] = await Promise.all([
    page.waitForResponse(origin + '/api/v1/me'),
    page.goto(path + '?' + period),
  ]);
  check(me.ok() && (await me.json()).customerId === tenant);
  await exercise(page);
  await Promise.all(checks);
  if (failure) {
    stage = failure + ' ' + groups.join('+');
    throw new Error('Browser response check failed');
  }
  await context.close();
  counts.sessions++;
}

// A call made by the same browser with the current token must still be denied
// when the UI hides the operation. Return only the status and check the body.
async function denied(page, path, status, headers = {}) {
  const result = await page.evaluate(async ({ sessionKey, path, headers }) => {
    const id = JSON.parse(sessionStorage.getItem(sessionKey)).id_token;
    const response = await fetch('/api/v1/' + path, {
      headers: { ...headers, Authorization: 'Bearer ' + id }, redirect: 'error',
    });
    return { status: response.status, body: await response.text() };
  }, { sessionKey, path, headers });
  check(result.status === status && !/load-0[123]|shared-49|ordinary-54|evidence_sha256/.test(result.body));
  isolated(result.body, null);
  counts.denials++;
}

async function download(page, name, tenant) {
  const [file] = await Promise.all([page.waitForEvent('download'), button(page, name).click()]);
  const data = readFileSync(await file.path(), 'utf8');
  check(file.suggestedFilename().endsWith('.csv') && data.includes('shared-49') && data.includes(marker(tenant)));
  isolated(data, tenant);
  if (name === 'Download CSV') {
    const [header, ...covered] = data.trimEnd().split('\r\n');
    const [, status] = file.suggestedFilename().match(/-(unverified|incomplete)\.csv$/);
    check(header.endsWith(',source_id,coverage_status') && covered.every(row => row.endsWith(',' + status.toUpperCase())));
    const rows = covered.map(row => row.slice(0, -status.length - 1));
    check(rows.length && rows.every(row => row.includes('customer_id=' + tenant + '/')));
    check(rows.filter(row => row.includes('shared-49')).length === 1);
    const owned = refs.canonical.filter(row => row.customer === tenant);
    check(owned.length === rows.length);
    for (const e of owned) {
      check(rows.filter(row => row.includes(',' + e.id + ',')
        && row.endsWith(',' + e.key + ',' + e.digest + ',' + e.source)).length === 1);
    }
  }
  await file.delete();
  counts.downloads++;
}

async function evidence(dialog, tenant, id) {
  const ref = refs.canonical.find(row => row.customer === tenant && row.id === id);
  await dialog.getByText(ref.source, { exact: true }).waitFor();
  await dialog.getByText('Evidence file', { exact: true }).click();
  await dialog.getByText(ref.key, { exact: true }).waitFor();
  await dialog.getByText(ref.digest, { exact: true }).waitFor();
  isolated(await dialog.textContent(), tenant);
}

async function collected(page) {
  stage = 'enrolled MySQL event';
  const rows = page.locator('table.events tbody tr').filter({ hasText: 'enrolled-orders' });
  await rows.first().waitFor();
  const drawer = page.getByRole('dialog');
  for (const row of await rows.all()) {
    await row.getByRole('button').click();
    await drawer.getByText('Alerts raised').waitFor();
    const approved = (await drawer.textContent()).includes('approved_mysql_49');
    if (approved) {
      await drawer.getByText('Recorded query', { exact: true }).click();
      await drawer.locator('pre').filter({ hasText: 'approved_mysql_49' }).waitFor();
      await evidence(drawer, 'load-01', refs.alerts.find(row => row.rule === 'rule-mysql').id);
    }
    await button(drawer, 'Close').click();
    if (approved) return;
  }
  throw new Error('Missing collected event');
}

const alertPaths = new Map();
async function home(page, tenant, analyst) {
  stage = tenant + ' event list';
  await button(page, 'Open event shared-49').waitFor();
  check(await nav(page, 'Operator').count() === 0);
  isolated(await page.locator('main').textContent(), tenant);
  if (analyst) await download(page, 'Export CSV', tenant);
  else check(await button(page, 'Export CSV').count() === 0);
  if (tenant === 'load-01') await collected(page);

  stage = tenant + ' conflicting export excluded';
  const drawer = page.getByRole('dialog');
  await button(page, 'Open event ordinary-54').click();
  await drawer.getByText('No rule fired on this event.', { exact: true }).waitFor();
  await drawer.getByText('READ', { exact: true }).waitFor();
  await evidence(drawer, tenant, 'ordinary-54');
  await button(drawer, 'Close').click();
  counts.events++;
  stage = tenant + ' event evidence';
  await button(page, 'Open event shared-49').click();
  await drawer.getByText(marker(tenant), { exact: true }).first().waitFor();
  await evidence(drawer, tenant, 'shared-49');
  counts.events++;
  stage = tenant + ' linked alert';
  await drawer.locator('a[href^="/alerts/"]').first().click();
  await page.getByRole('heading', { name: 'Delivery' }).waitFor();
  await page.locator('main').getByText(marker(tenant), { exact: true }).first().waitFor();
  await evidence(page.locator('main'), tenant, 'shared-49');
  const alertPath = new URL(page.url()).pathname.substring(1);
  check(/^alerts\/.+/.test(alertPath));
  check(refs.alerts.some(row => row.customer === tenant && row.id === 'shared-49' && alertPath === 'alerts/' + row.alert));
  for (const path of alertPaths.values()) await denied(page, path, 404);
  alertPaths.set(tenant, alertPath);
  counts.alerts++;

  stage = tenant + ' rule permissions';
  await nav(page, 'Rules').click();
  await page.locator('.rule-name').first().waitFor();
  check(await page.getByRole('button', { name: /^(Edit|Delete|New rule)$/ }).count() === 0);
  if (analyst) {
    const mysql = tenant === 'load-01';
    const rule = mysql ? 'load-01 database' : tenant + '-exports';
    await button(page.locator('.rule-list tbody tr').filter({ hasText: rule }), 'Preview').click();
    await button(page, 'Dry run').click();
    await page.locator('.dry-run-result strong').waitFor();
    check(await page.locator('.dry-run-result strong').textContent() === '1');
    await page.locator('.sample').getByText(mysql ? 'enrolled-orders' : marker(tenant), { exact: true }).waitFor();
    check(await button(page, 'Save changes').count() === 0);
    await button(page, 'Done').click();
  } else {
    check(await page.getByRole('button', { name: /^(Preview|Test a rule)$/ }).count() === 0);
  }

  stage = tenant + ' report';
  await nav(page, 'Reports').click();
  await page.getByRole('heading', { name: 'Evidence by control' }).waitFor();
  await page.getByRole('region', { name: 'Coverage' }).getByText(/^(Unverified|Incomplete)$/).first().waitFor();
  if (analyst) {
    await download(page, 'Download CSV', tenant);
    await nav(page, 'Access history').click();
    await page.getByText(/report downloaded/i).first().waitFor();
    const supportReason = page.getByText('case-49', { exact: true });
    check((await supportReason.count() > 0) === (tenant === 'load-02'));
  } else {
    check(await button(page, 'Download CSV').count() === 0);
    await denied(page, 'reports/soc2?format=csv&' + period, 403);
  }
  stage = tenant + ' denied scopes';
  const other = customers.find(t => t !== tenant);
  await denied(page, 'alert-rules/rule-' + other, 404);
  await denied(page, 'operator/customers', 403);
  await denied(page, 'audit-logs/shared-49', 403, { 'X-Acting-Customer-Id': other, 'X-Acting-Reason': 'case-49' });
}

async function support(page) {
  stage = 'dual-role support view';
  await button(page, 'Edit').first().waitFor();
  await nav(page, 'Operator').click();
  await button(page.getByRole('row').filter({ hasText: 'load-02' }), 'View as').click();
  const open = button(page, 'Open read-only view');
  check(await open.isDisabled());
  await page.getByLabel('Reason for access').fill('case-49');
  await open.click();
  const back = button(page, 'Back to my view');
  await back.waitFor();
  await nav(page, 'Audit log').click();
  await button(page, 'Open event shared-49').waitFor();
  await page.getByText('marker-02', { exact: true }).first().waitFor();
  isolated(await page.locator('main').textContent(), 'load-02');
  check(await button(page, 'Export CSV').count() === 0);
  await nav(page, 'Rules').click();
  await page.locator('.rule-name').first().waitFor();
  check(await page.locator('.rule-list button, .rule-list input').count() === 0);
  await denied(page, 'reports/soc2?format=csv&' + period, 403, {
    'X-Acting-Customer-Id': 'load-02', 'X-Acting-Reason': 'case-49',
  });
  await back.click();
  await back.waitFor({ state: 'detached' });
  await nav(page, 'Audit log').click();
  await page.getByText('marker-01', { exact: true }).first().waitFor();
  isolated(await page.locator('main').textContent(), 'load-01');
}

async function waitForWithdrawal(name) {
  writeFileSync('/tmp/' + name + '-ready', 'ready', {flag:'wx'});
  const deadline = Date.now() + 120000;
  while (!existsSync('/tmp/' + name + '-revoked')) {
    check(Date.now() < deadline);
    await sleep(150);
  }
}

async function revokeExport(page) {
  stage = 'loaded rows before analyst downgrade';
  await button(page, 'Open event shared-49').waitFor();
  const exportButton = button(page, 'Export CSV');
  check(await exportButton.isEnabled());
  let downloads = 0;
  const downloaded = Promise.withResolvers();
  page.on('download', () => { downloads++; downloaded.resolve(false); });
  await waitForWithdrawal('export');
  stage = 'downgraded Analyst attempted export in focused tab';
  // No focus or refresh event. Click immediately against the loaded rows.
  const refused = page.waitForResponse(r => r.url() === origin + '/api/v1/me' && r.status() === 403)
    .then(() => true, () => false);
  await exportButton.click();
  check(await Promise.race([downloaded.promise, refused]));
  await button(page, 'Sign in with Cognito').waitFor();
  check(downloads === 0 && !(await page.locator('body').textContent()).includes('marker-02'));
  check(await page.evaluate(key => !sessionStorage.getItem(key), sessionKey));
  counts.denials++;
}

async function revoke(page) {
  stage = 'admin pending edit';
  await button(page, 'Edit').first().click();
  await page.getByLabel('Name', { exact: true }).fill('unsaved-gate-49');
  await button(page, 'Save changes').waitFor();
  // Hold a genuine authorized response in flight until the grant is withdrawn.
  // No fabricated API responses or test-only permissions.
  const pending = Promise.withResolvers();
  const resume = Promise.withResolvers();
  const done = Promise.withResolvers();
  let writes = 0;
  page.on('request', request => {
    if (request.method() === 'PUT' || request.method() === 'DELETE') writes++;
  });
  await page.route('**/api/v1/alert-rules/dry-run*', async route => {
    try {
      const response = await route.fetch({ timeout: 15000 });
      check(response.ok());
      isolated(await response.text(), 'load-01');
      pending.resolve(true);
      await resume.promise;
      // The console can already have cancelled the browser request.
      await route.fulfill({ response }).catch(() => {});
    } catch {
      pending.resolve(false);
    } finally {
      done.resolve();
    }
  });
  try {
    await button(page, 'Dry run').click();
    check(await Promise.race([pending.promise, sleep(20000, false, { ref: false })]));
    stage = 'wait for primary revocation';
    await waitForWithdrawal('browser');
    stage = 'revoked session';
    const refused = page.waitForResponse(r => r.url() === origin + '/api/v1/me' && r.status() === 403);
    await page.evaluate(() => window.dispatchEvent(new Event('focus')));
    await refused;
    await button(page, 'Sign in with Cognito').waitFor();
    resume.resolve();
    await done.promise;
    await page.waitForFunction(key => !sessionStorage.getItem(key), sessionKey);
    check(writes === 0 && new URL(page.url()).pathname === '/sign-in');
    check(await page.locator('.rule-list, .dry-run-result, [role="dialog"]').count() === 0);
    check(!/load-01|unsaved-gate-49|marker-01/.test(await page.locator('body').textContent()));
    counts.denials++;
  } finally {
    resume.resolve();
  }
}

try {
  browser = await chromium.launch({
    executablePath: process.env.CHROME_BIN,
    headless: true, args: ['--disable-dev-shm-usage'],
  });
  await visit('load-01', ['operators'], '/audit-log', async page => {
    await page.getByRole('table', { name: 'Customers' }).waitFor();
    check(await nav(page, 'Audit log').count() === 0);
    await denied(page, 'audit-logs/shared-49', 403);
  });
  await visit('load-01', ['customer-admins', 'operators'], '/rules', support);
  for (const customer of customers) {
    const analyst = customer !== 'load-03';
    await visit(customer, [analyst ? 'customer-analysts' : 'customer-auditors'], '/audit-log',
      page => home(page, customer, analyst));
  }
  check(new Set(alertPaths.values()).size === customers.length);
  await visit('load-01', ['customer-admins'], '/rules', revoke);
  await visit('load-02', ['customer-analysts'], '/audit-log', revokeExport);
  console.log('Chromium isolation passed', JSON.stringify(counts));
} catch (error) {
  // Playwright diagnostics can include request headers or customer data.
  const lines = [...(error.stack ?? '').matchAll(/browser\.mjs:(\d+):/g)].map(match => match[1]);
  console.error('Chromium gate failed at', stage, error.name === 'TimeoutError' ? '(timeout)' : '(check failed)', lines.join(','));
  process.exitCode = 1;
} finally {
  await browser?.close();
}

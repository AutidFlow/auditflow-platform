// Disposable wire fixtures only. The collector's TLS endpoint runs in a
// separate process and network from the two notification endpoints.
import http from 'node:http';
import https from 'node:https';
import {readFileSync} from 'node:fs';
import {once} from 'node:events';

const [, , mode = 'serve', stage] = process.argv;
const control = 9001; // loopback only, no API to reset or alter captures
const state = {mode, violations: 0, receipts: [], batches: 0, limited: 0, accepted: []};
const sensitive = /excluded-49-secret|rawLog|af1_[0-9a-f]{64}|changed-54|ordinary-54|source-probe|customer_id=/i;

function requireThat(value, reason) {
  if (!value) throw new Error(reason);
}

async function requestBody(req, limit) {
  const parts = [];
  let bytes = 0;
  for await (const part of req) {
    bytes += part.length;
    requireThat(bytes <= limit, 'body limit');
    parts.push(part);
  }
  return Buffer.concat(parts).toString('utf8');
}

// Never print a request, exception or response body. An invalid delivery is
// sticky, even if a later retry succeeds or a sender ignores the response.
function guarded(handler) {
  return (req, res) => handler(req, res).catch(() => {
    state.violations++;
    if (!res.headersSent) res.writeHead(400);
    res.end();
  });
}

function slack(body, req) {
  const payload = JSON.parse(body);
  const details = payload.blocks[0].text.text;
  const link = payload.blocks[1].text.text;
  requireThat(payload.mrkdwn === false && details.startsWith(payload.text + '\n'), 'Slack content');
  requireThat(/^\/load-0[12]$/.test(req.url), 'Slack destination');
  return {customer: req.url.slice(1), details, link, decoded: JSON.stringify(payload)};
}

function email(body, req) {
  const fields = new URLSearchParams(body);
  const targets = [...fields.keys()].filter(key => key.startsWith('Destination.'));
  requireThat(req.url === '/' && fields.get('Action') === 'SendEmail'
    && fields.get('Source') === 'sender@example.invalid', 'SES request');
  requireThat(targets.length === 1 && targets[0] === 'Destination.ToAddresses.member.1', 'SES targets');
  const recipient = fields.get(targets[0]);
  requireThat(/^load-0[12]@example\.invalid$/.test(recipient), 'SES recipient');
  const details = fields.get('Message.Body.Text.Data');
  requireThat(details.startsWith(fields.get('Message.Subject.Data') + '\n'), 'SES subject');
  return {customer: recipient.split('@')[0], details, link: details, decoded: [...fields.values()].join('\n')};
}

function receiver(channel, parse) {
  return guarded(async (req, res) => {
    requireThat(req.method === 'POST', 'method');
    const body = await requestBody(req, 65536);
    const {customer, details, link, decoded} = parse(body, req);
    const wire = [req.url, ...req.rawHeaders, body, decoded].join('\n');
    requireThat(!sensitive.test(wire) && !/actor-\d|marker-\d|approved_mysql_49|enrolled-orders/i.test(wire),
      'excluded field');
    requireThat(details.split('\n').includes('Customer: ' + customer)
      && [...wire.matchAll(/load-\d+/gi)].every(match => match[0] === customer), 'customer mismatch');
    const type = /^Event: (DATA_EXPORT|DATABASE_QUERY)\b/m.exec(details)?.[1];
    requireThat(details.split('\n').includes(type === 'DATA_EXPORT'
      ? 'Event: DATA_EXPORT EXPORT_CSV' : 'Event: DATABASE_QUERY UPDATE'), 'wrong action');
    const links = [...link.matchAll(/\/alerts\/([a-f0-9-]{36})\b/g)];
    requireThat(type && links.length === 1, 'event or alert link');
    const id = links[0][1];
    const url = 'https://console.example.invalid/alerts/' + id;
    requireThat(channel === 'slack' ? link === '<' + url + '|Open this alert in AuditFlow>'
      : link.endsWith('\n' + url + '\n'), 'unexpected console link');
    // Fail one channel per export, once. The test withdraws load-01's Slack
    // approval before retrying. Only load-02's previously failed mail is due.
    const retry = state.receipts.some(receipt => receipt.channel === channel && receipt.id === id);
    const fail = type === 'DATA_EXPORT' && !retry &&
      ((customer === 'load-01' && channel === 'slack') || (customer === 'load-02' && channel === 'email'));
    const status = fail ? 503 : 200;
    state.receipts.push({customer, type, id, channel, status});
    if (channel === 'slack') {
      res.writeHead(status).end(fail ? 'unavailable' : 'ok');
    } else {
      res.writeHead(status, {'Content-Type': 'text/xml'}).end(fail
        ? '<ErrorResponse><Error><Code>ServiceUnavailable</Code></Error></ErrorResponse>'
        : '<SendEmailResponse xmlns="http://ses.amazonaws.com/doc/2010-12-01/"><SendEmailResult>' +
          '<MessageId>synthetic</MessageId></SendEmailResult></SendEmailResponse>');
    }
  });
}

/** What a sender knows about an event that intake accepted, without its content. */
const submitted = ({customerId, eventId, sourceId, type, action, resource, userId, occurredAt}) =>
  ({customerId, eventId, sourceId, type, action, resource, userId, occurredAt});
const INGESTION = 'http://ingestion-service:8081/api/v1/';

// A fixed TLS terminator on the private source network. Never accept an
// upstream URL from the request or forward client-supplied routing headers.
async function proxy(req, res) {
  const batch = req.method === 'POST' && req.url === '/api/v1/events/batch';
  const coverage = ['GET', 'POST'].includes(req.method) && req.url === '/api/v1/source/coverage';
  requireThat(batch || coverage || (req.method === 'GET' && req.url === '/api/v1/source/verify'), 'collector route');
  const body = await requestBody(req, 8 * 1024 * 1024);
  const headers = {};
  for (const key of ['x-audit-token', 'x-audit-source', 'x-audit-customer', 'x-audit-instance', 'content-type']) {
    if (req.headers[key]) headers[key] = req.headers[key];
  }
  requireThat(!sensitive.test(body) && !/excluded-49-secret/i.test(req.rawHeaders.join('\n')), 'collector data');
  const events = batch ? JSON.parse(body) : [];
  if (batch) {
    const customer = headers['x-audit-customer'];
    requireThat(/^load-0[12]$/.test(customer) && headers['x-audit-source'] === 'mysql-' + customer
      && events.length > 0 && events.every(event => event.customerId === customer
      && event.sourceId === headers['x-audit-source']), 'collector ownership');
    state.batches++;
  }
  const upstream = await fetch(INGESTION + (batch ? 'events/batch' : coverage ? 'source/coverage' : 'source/verify'), {
    method: req.method, headers, body: req.method === 'POST' ? body : undefined,
    redirect: 'manual', signal: AbortSignal.timeout(18000)
  }).catch(() => null);
  // Intake can be down during a drill. Nothing was acknowledged, and the collector asks again.
  if (!upstream) return res.writeHead(502).end();
  const receipt = await upstream.text();
  requireThat(!sensitive.test(receipt), 'collector receipt');
  if (batch && upstream.status === 200) {
    const refused = new Set(JSON.parse(receipt).rejected.map(rejection => rejection.index));
    state.accepted.push(...events.filter((event, index) => !refused.has(index)).map(submitted));
  }
  const answer = {'Content-Type': 'application/json'};
  if (upstream.status === 429 && coverage) {
    requireThat(upstream.headers.get('retry-after') === '2', 'no time to try again');
    state.limited++;
  }
  if (upstream.headers.has('retry-after')) answer['Retry-After'] = upstream.headers.get('retry-after');
  res.writeHead(upstream.status, answer).end(receipt);
}

async function serve() {
  const tls = {pfx: readFileSync('/keys/server.p12'), passphrase: 'disposable'};
  if (mode === 'proxy') {
    await once(https.createServer(tls, guarded(proxy)).listen(8444), 'listening');
  } else {
    await once(https.createServer(tls, receiver('slack', slack)).listen(8443), 'listening');
    await once(http.createServer(receiver('email', email)).listen(8085), 'listening');
  }
  http.createServer((req, res) => res.end(JSON.stringify(state))).listen(control, '127.0.0.1');
}

// Join to independently queried alert IDs, including the attempted deliveries
// that failed. A wrong link, absent send or duplicate success must fail.
function verify(receipts) {
  requireThat(stage === 'initial' || stage === 'final', 'stage');
  const rows = readFileSync(0, 'utf8').trim().split(/\r?\n/).map(row => row.split('|'));
  const expected = [];
  for (const [customer, type] of [['load-01', 'DATABASE_QUERY'], ['load-01', 'DATA_EXPORT'], ['load-02', 'DATA_EXPORT']]) {
    const id = rows.find(([owner, event]) => owner === customer && event === type)?.[2];
    requireThat(id && /^[a-f0-9-]{36}$/.test(id), 'missing database receipt');
    const mailFailure = customer === 'load-02';
    const slackFailure = customer === 'load-01' && type === 'DATA_EXPORT';
    expected.push([customer, type, id, 'slack', slackFailure ? 503 : 200]);
    expected.push([customer, type, id, 'email', mailFailure ? 503 : 200]);
    if (mailFailure && stage === 'final') expected.push([customer, type, id, 'email', 200]);
  }
  requireThat(rows.length === 3 && new Set(rows.map(row => row[2])).size === 3, 'unexpected database receipts');
  const actual = receipts.map(({customer, type, id, channel, status}) => [customer, type, id, channel, status]);
  requireThat(JSON.stringify(actual.sort()) === JSON.stringify(expected.sort()), 'unexpected receiver attempts');
  console.log('Verified ' + receipts.length + ' ' + stage + ' channel attempts and all customer-specific alert links');
}

async function main() {
  if (mode === 'proxy' || mode === 'serve') return serve();
  const response = await fetch('http://127.0.0.1:' + control, {signal: AbortSignal.timeout(3000)});
  const result = await response.json();
  requireThat(result.mode === (mode.startsWith('proxy-') ? 'proxy' : 'serve'), 'wrong fixture');
  requireThat(result.violations === 0, 'unexpected request or excluded marker');
  if (mode === 'check') verify(result.receipts);
  else if (mode === 'receipts') console.log(JSON.stringify(result.receipts));
  else if (mode === 'proxy-ledger') console.log(JSON.stringify(result.accepted));
  else if (mode === 'proxy-limited') requireThat(result.limited > 0, 'no coverage claim met its limit');
  else if (mode === 'proxy-check') requireThat(result.batches > 0, 'no collector batch');
  else requireThat(mode === 'ready' || mode === 'proxy-ready', 'unknown fixture mode');
}

main().catch(error => {
  console.error('Fixture check failed:', error.message);
  process.exit(1);
});

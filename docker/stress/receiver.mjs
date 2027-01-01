// The receiver for the alerts of all load customers. It remembers when each
// alert arrived and was confirmed, and never what a request contained. Some
// customers can have a slow, refusing, failing or hanging receiver.
import http from 'node:http';
import https from 'node:https';
import {once} from 'node:events';
import {readFileSync} from 'node:fs';
import {setTimeout as sleep} from 'node:timers/promises';
import {pathToFileURL} from 'node:url';
import {now as clock} from './clock.mjs';
import {MAX_ALERTS, customerName, settings} from './schedule.mjs';

const MAX_BODY = 65536;
// Of the synthetic events in intake.mjs. A notification has no room for them.
const EXCLUDED = /load-\d+-(?:user|resource|client|s)\b|hide-this-literal|must-never-appear|customer_id=|af1_[0-9a-f]{64}/i;

class Violation extends Error {}
function must(value, reason) {
  if (!value) throw new Violation(reason);
}

async function text(req) {
  const parts = [];
  let bytes = 0;
  for await (const part of req) {
    bytes += part.length;
    // Read on, so that the sender gets the answer.
    if (bytes <= MAX_BODY) parts.push(part);
  }
  must(bytes <= MAX_BODY, 'unexpected message');
  return Buffer.concat(parts).toString('utf8');
}

function parse(body) {
  try {
    const {text: subject, mrkdwn, blocks: [{text: {text: details}}, {text: {text: link}}]} = JSON.parse(body);
    const id = /^<https:\/\/console\.example\.invalid\/alerts\/([a-f0-9-]{36})\|Open this alert in AuditFlow>$/.exec(link)?.[1];
    if (id && mrkdwn === false && details.startsWith(subject + '\n')) return {id, lines: details.split('\n')};
  } catch { /* reported below without its content */ }
  throw new Violation('unexpected message');
}

export function createReceiver({customers, receivers, slowMs, retryAfterSeconds, capacity = MAX_ALERTS, now = clock}) {
  const roster = new Set(Array.from({length: customers}, (_, i) => customerName(i + 1)));
  const alerts = new Map();
  // Sticky, even if a later attempt is right or the sender ignores the answer.
  const state = {violations: {}, forgotten: 0};

  const guarded = handler => (req, res) => handler(req, res).catch(error => {
    // A sender that hangs up while it sends has delivered nothing.
    if (!(error instanceof Violation) && req.destroyed && !req.complete) return;
    const reason = error instanceof Violation ? error.message : 'unexpected request';
    state.violations[reason] = (state.violations[reason] ?? 0) + 1;
    if (!res.headersSent) res.writeHead(400);
    res.end();
  });

  function remember(id, customer, arrived) {
    let alert = alerts.get(id);
    if (!alert) {
      alert = {customer, first: arrived, last: arrived, requests: 0, confirmed: null, confirmations: 0};
      if (alerts.size < capacity) alerts.set(id, alert);
      else state.forgotten++;
    }
    must(alert.customer === customer, 'alert of another customer');
    alert.last = arrived;
    alert.requests++;
    return alert;
  }

  const webhook = guarded(async (req, res) => {
    const arrived = now();
    const customer = req.url.slice(1);
    // Before the body, because a request that is cut off has reached the wrong place too.
    must(req.method === 'POST' && roster.has(customer), 'unknown destination');
    const kind = receivers[customer] ?? 'healthy';
    must(kind !== 'unapproved', 'unapproved destination');
    const body = await text(req);
    const {id, lines} = parse(body);
    const wire = [...req.rawHeaders, body].join('\n');
    must(lines.includes('Customer: ' + customer)
      && [...wire.matchAll(/load-\d+/gi)].every(([marker]) => marker === customer), 'alert of another customer');
    must(!EXCLUDED.test(wire), 'excluded field');
    const alert = remember(id, customer, arrived);
    if (kind === 'hang') return;
    if (kind === 'refuse') return res.writeHead(429, {'Retry-After': retryAfterSeconds}).end();
    if (kind === 'fail') return res.writeHead(503).end();
    if (kind === 'slow') await sleep(slowMs);
    // The sender gave up waiting. It will not take this for a confirmation.
    if (res.destroyed) return;
    alert.confirmed ??= now();
    alert.confirmations++;
    res.end('ok');
  });

  return {
    webhook,
    // No e-mail address is ever approved.
    email: guarded(async () => must(false, 'unapproved destination')),
    violated: () => Object.keys(state.violations).length > 0 || state.forgotten > 0,
    // One line for the receiver itself, then one for each alert.
    receipts: () => [state, ...[...alerts].map(([id, a]) =>
      [a.customer, id, a.first, a.last, a.requests, a.confirmed, a.confirmations])].map(line => JSON.stringify(line) + '\n').join('')
  };
}

const CONTROL = 9001; // Loopback only, and it can change nothing.

async function serve() {
  const {customers, delivery} = settings(process.env);
  const receiver = createReceiver({customers, ...delivery});
  const servers = [[https.createServer({pfx: readFileSync('/keys/server.p12'), passphrase: 'disposable'}, receiver.webhook), 8443],
    [http.createServer(receiver.email), 8085]];
  for (const [server, port] of servers) {
    // The sender keeps its connections. Closing an idle one could fail the next alert.
    server.keepAliveTimeout = 0;
    await once(server.listen(port), 'listening');
  }
  http.createServer((req, res) => {
    if (req.url === '/check') res.writeHead(receiver.violated() ? 500 : 200).end();
    else res.end(receiver.receipts());
  }).listen(CONTROL, '127.0.0.1');
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [, , mode = 'serve'] = process.argv;
  if (mode === 'serve') {
    await serve();
  } else {
    const response = await fetch(`http://127.0.0.1:${CONTROL}/${mode}`, {signal: AbortSignal.timeout(30000)});
    if (!response.ok) throw Error('An alert went to the wrong place, or the receiver forgot one');
    if (mode === 'receipts') process.stdout.write(await response.text());
  }
}

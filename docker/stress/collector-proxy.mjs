// The TLS endpoint of the enrolled collector, as in docker/security/receivers.mjs,
// with a journal of what intake answered and when. The journal has the aliases
// of the generated statements and never a body, a header or a token.
import http from 'node:http';
import https from 'node:https';
import {readFileSync} from 'node:fs';
import {LITERAL} from './collector-plan.mjs';

const CONTROL = 9001; // loopback only
const INTAKE = 'http://ingestion-service:8081/api/v1/';
const BATCH = '/api/v1/events/batch', COVERAGE = '/api/v1/source/coverage', VERIFY = '/api/v1/source/verify';
const HEADERS = ['x-audit-token', 'x-audit-source', 'x-audit-customer', 'x-audit-instance', 'content-type'];
const journal = [];
const accounted = new Set();
let open = 0, violations = 0;

function requireThat(value) {
  if (!value) throw Error('Unexpected request or answer');
}
const markerOf = event => /^UPDATE orders AS ([rx]_\d+) /.exec(event.query ?? '')?.[1];

async function forward(req, res) {
  const kind = req.method === 'POST' && req.url === BATCH ? 'batch'
    : req.method === 'POST' && req.url === COVERAGE ? 'claim'
      : req.method === 'GET' && req.url === COVERAGE ? 'state' : req.method === 'GET' && req.url === VERIFY ? 'verify' : null;
  requireThat(kind);
  const parts = [];
  let size = 0;
  for await (const part of req) {
    size += part.length;
    requireThat(size <= 8 * 1024 * 1024);
    parts.push(part);
  }
  const body = Buffer.concat(parts).toString('utf8');
  const arrived = Date.now();
  requireThat(!body.includes(LITERAL) && !/rawLog|af1_[0-9a-f]{64}/i.test(body));
  const headers = {};
  for (const key of HEADERS) if (req.headers[key]) headers[key] = req.headers[key];
  const events = kind === 'batch' ? JSON.parse(body) : [];
  if (kind === 'batch') {
    requireThat(headers['x-audit-customer'] === 'load-01' && headers['x-audit-source'] === 'mysql-load-01' && events.length > 0
      && events.every(e => e.customerId === 'load-01' && e.sourceId === 'mysql-load-01'));
  }
  const upstream = await fetch(INTAKE + req.url.slice('/api/v1/'.length), {method: req.method, headers,
    body: req.method === 'POST' ? body : undefined, redirect: 'manual', signal: AbortSignal.timeout(18000)}).catch(() => null);
  // The collector asks again. Nobody told it that anything was accepted.
  if (!upstream) {
    journal.push({kind, arrived, answered: Date.now(), status: 502, ...(kind === 'batch' && {accepted: [], refused: [], other: 0})});
    return res.writeHead(502).end();
  }
  const receipt = await upstream.text();
  const entry = {kind, arrived, answered: Date.now(), status: upstream.status};
  requireThat(!receipt.includes(LITERAL) && !/af1_[0-9a-f]{64}/i.test(receipt));
  if (kind === 'batch') {
    // One event that intake refuses by itself goes to quarantine, as one that it lists in a receipt does.
    const alone = events.length === 1 && [400, 413].includes(upstream.status);
    const rejected = new Set(upstream.status === 200 ? JSON.parse(receipt).rejected.map(r => r.index) : alone ? [0] : []);
    Object.assign(entry, {accepted: [], refused: [], other: 0});
    if (alone) entry.status = 200;
    if (upstream.status === 200 || alone) {
      events.forEach((event, index) => {
        const marker = markerOf(event);
        if (marker) {
          entry[rejected.has(index) ? 'refused' : 'accepted'].push(marker);
          accounted.add(marker);
        } else entry.other++;
      });
    }
  }
  if (kind === 'claim') {
    const claim = JSON.parse(body);
    Object.assign(entry, {to: Date.parse(claim.to), reason: claim.reason,
      through: upstream.status === 200 ? Date.parse(JSON.parse(receipt).confirmedThrough) : null});
  }
  journal.push(entry);
  const answer = {'Content-Type': 'application/json'};
  if (upstream.headers.has('retry-after')) answer['Retry-After'] = upstream.headers.get('retry-after');
  res.writeHead(upstream.status, answer).end(receipt);
}

const mode = process.argv[2];
if (mode === 'serve') {
  https.createServer({pfx: readFileSync('/keys/server.p12'), passphrase: 'disposable'}, (req, res) => {
    open++;
    forward(req, res).catch(() => {
      violations++;
      if (!res.headersSent) res.writeHead(400);
      res.end();
    }).finally(() => open--);
  }).listen(8444);
  http.createServer((req, res) => res.end(req.url === '/journal' ? JSON.stringify(journal)
    : JSON.stringify({accounted: accounted.size, open, violations}))).listen(CONTROL, '127.0.0.1');
} else {
  const response = await fetch(`http://127.0.0.1:${CONTROL}/${mode === 'journal' ? 'journal' : ''}`, {signal: AbortSignal.timeout(20000)});
  const text = await response.text();
  if (mode === 'journal') process.stdout.write(text);
  else {
    const state = JSON.parse(text);
    if (state.violations) {
      console.error('The collector sent something unexpected, or intake answered so');
      process.exitCode = 1;
    }
    if (mode === 'state') console.log(state.accounted, state.open);
    else if (mode !== 'ready') process.exitCode = 2;
  }
}

// Reads as the customer while the collector works: what its report on the time
// since the start confirms, and the newest event that it can find.
import {appendFileSync, existsSync} from 'node:fs';
import {setTimeout as sleep} from 'node:timers/promises';
import {token} from './fixture.mjs';

const [, , mode, from, to] = process.argv;
const gateway = 'http://api-gateway-service:8080/api/v1/';

async function get(path) {
  const response = await fetch(gateway + path, {headers: {Authorization: 'Bearer ' + token('load-01')},
    signal: AbortSignal.timeout(15000), redirect: 'error'});
  const text = await response.text();
  if (response.status !== 200) throw Error('HTTP ' + response.status);
  if (/load-0[2-9]|load-1/.test(text) || text.includes('must-never-leave')) throw Error('Foreign marker in an answer');
  return JSON.parse(text);
}
async function report(end) {
  const {coverage} = await get(`reports/soc2/summary?from=${from}&to=${end}`);
  return {status: coverage.status, confirmedThrough: coverage.confirmedThrough && Date.parse(coverage.confirmedThrough),
    reasons: [...new Set(coverage.sources.flatMap(s => s.gaps.map(g => g.reason)))]};
}

if (mode === 'watch') {
  while (!existsSync('/tmp/stop-watch')) {
    const asked = Date.now();
    const [newest] = await get('audit-logs?limit=1');
    const found = Date.now();
    appendFileSync('/tmp/reports.jsonl', JSON.stringify({asked, answered: found, newest: newest?.eventId ?? null}) + '\n');
    const answer = await report(new Date().toISOString());
    appendFileSync('/tmp/reports.jsonl', JSON.stringify({asked: found, answered: Date.now(), ...answer}) + '\n');
    await sleep(2000);
  }
} else {
  // Until the report on a fixed period has the wanted status, or for a minute.
  let answer;
  for (const deadline = Date.now() + 60000; Date.now() < deadline; await sleep(1000)) {
    answer = await report(to);
    if (answer.status === mode) break;
  }
  console.log(JSON.stringify(answer));
}

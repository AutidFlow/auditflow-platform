// The sender, the customers and the reconciliation of the recovery drills.
// run.sh refreshes the three observation files before each comparison.
// Never print an event, an identifier or a report. Counts are enough.
import {appendFileSync, existsSync, readFileSync, writeFileSync} from 'node:fs';
import {setTimeout as sleep} from 'node:timers/promises';
import {answer, bearer, check, customers, expected, gateway, intake, readReport, request, requests} from './client.mjs';
import {account, micros, readEvidence} from './reconcile.mjs';

const [, , mode, ...args] = process.argv;
const read = name => JSON.parse(readFileSync('/tmp/' + name + '.json', 'utf8'));
const write = (name, value) => writeFileSync('/tmp/' + name + '.json', JSON.stringify(value), {mode:0o600});
const ledger = '/tmp/ledger.jsonl';
const superseded = () => existsSync('/tmp/superseded.json') ? read('superseded') : [];

/** Every acknowledgement that a sender received, without the event that drill 6 lost. The proxy keeps those of the collectors. */
function acknowledged() {
  const sent = existsSync(ledger) ? readFileSync(ledger, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line)) : [];
  const lost = existsSync('/tmp/lost.json') ? read('lost') : [];
  return [...sent, ...read('collector')].filter(event => !lost.includes(event.customerId + '/' + event.eventId));
}

/** What has to have happened to an event. Nobody approved a destination for load-03. */
function alertFor(event) {
  const rule = event.type === 'DATA_EXPORT' ? 'rule-' + event.customerId
    : event.type === 'DATABASE_QUERY' && event.action === 'UPDATE' ? 'rule-mysql-' + event.customerId : null;
  return rule && {rule, delivery: event.customerId === 'load-03' ? 'FAILED' : 'SENT'};
}

async function send(phase, id, occurredAt, ...what) {
  const credentials = read('credentials');
  await Promise.all(customers.filter(t => what.includes(t)).map(async tenant => {
    const sourceId = 'api-' + phase + '-' + tenant;
    const event = {customerId:tenant, eventId:id, type:'DATA_EXPORT', action:'EXPORT_CSV', resource:expected(tenant),
      userId:'actor-' + tenant.slice(-2), occurredAt};
    const versions = [event];
    if (what.includes('retry')) versions.push(event);
    if (what.includes('change')) versions.push({...event, resource:'changed-' + expected(tenant)});
    for (const version of versions) {
      await request(intake, 202, tenant, {'content-type':'application/json', 'X-Audit-Token':credentials[sourceId]}, version);
      appendFileSync(ledger, JSON.stringify({...version, sourceId}) + '\n');
    }
  }));
}

/** One recorded success per approved channel and alert. More than one is a repeated notification. */
function notifications(alerts) {
  const receipts = read('receipts').filter(receipt => receipt.status === 200);
  check(receipts.every(receipt => alerts.some(row => row.alert === receipt.id && row.customer === receipt.customer)),
    'A notification without a stored alert of its customer');
  const sent = new Set(receipts.map(receipt => receipt.id + receipt.channel));
  const due = alerts.filter(row => row.delivery === 'SENT').flatMap(row => ['slack', 'email'].map(channel => row.alert + channel));
  return {notifications:receipts.length, repeatedNotifications:receipts.length - sent.size,
    missingNotifications:due.filter(each => !sent.has(each)).length};
}

/** The number of receipts that each consumer left is part of what a drill has to expect. */
function reconciled(stage, alerting, enrichment, unalerted) {
  const snapshot = read('snapshot');
  const entries = acknowledged();
  const counts = {...account(entries, snapshot, readEvidence(), alertFor, new Set(superseded()), Number(unalerted)),
    ...notifications(snapshot.alerts)};
  const receipts = consumer => snapshot.setAside.filter(row => row.consumer === consumer).length;
  write('counts', counts);
  check(counts.complete && !counts.pending && !counts.missingNotifications
    && receipts('alerting') === Number(alerting) && receipts('enrichment') === Number(enrichment),
    stage + ' is not reconciled: ' + JSON.stringify(counts));
  return counts;
}

// load-01=INCOMPLETE:CHECKPOINT_LOST:conflicts=2 is a status, the reasons of its gaps and what else it has to
// name: pending, lost, setAside or conflicts. Anything that is not listed must not be there.
const expectations = list => new Map(list.map(each => {
  const [, customer, status, , rest = ''] = /^([^=]+)=([A-Z]+)(:(.*))?$/.exec(each);
  const wanted = {status, reasons:[], pending:false, lost:0, setAside:0, conflicts:0};
  for (const part of rest.split(':').filter(Boolean)) {
    const [name, count] = part.split('=');
    if (count) wanted[name] = Number(count);
    else if (name === 'pending') wanted.pending = true;
    else wanted.reasons = name.split(',');
  }
  return [customer, wanted];
}));
const unique = rows => [...new Set(rows.map(row => row.reason))].sort();
function difference({coverage}, wanted) {
  const found = {status:coverage.status, reasons:unique(coverage.sources.flatMap(source => source.gaps)),
    pending:coverage.pendingCount > 0, lost:coverage.lostCount, setAside:coverage.setAside, conflicts:coverage.conflictCount};
  const nothingElse = !coverage.setAsideUndated && !coverage.conflictsUndated
    && !coverage.interruptionCount && !coverage.expiredBefore;
  return JSON.stringify(found) === JSON.stringify(wanted) && nothingElse ? null : JSON.stringify(found);
}
const period = (from, to) => 'from=' + from + '&to=' + to;
const summary = async (t, from, to) => JSON.parse(await request(gateway + '/reports/soc2/summary?' + period(from, to), 200, t, bearer(t)));

async function wait(from, to, ...list) {
  let found;
  for (const deadline = Date.now() + 150000; Date.now() < deadline; await sleep(500)) {
    found = [];
    for (const [t, wanted] of expectations(list)) {
      const other = difference(await summary(t, from, to), wanted);
      if (other) found.push(t + ' ' + other);
    }
    if (!found.length) return;
  }
  throw Error('Reports do not say what was expected: ' + found.join(', '));
}

const phrases = {
  CHECKPOINT_LOST:'the collector lost its place', LOG_REPLACED:'the database log was replaced',
  RECORDING_OFF:'the database restarted, or its log was off or could not be checked',
  EVENTS_REFUSED:'events were refused',
  LEDGER_BEHIND:"the collector's confirmation is missing here, for example after a backup was restored",
  TIMES_UNCERTAIN:'some activity may have been recorded with another time than when it happened, and be listed in another period',
  OWNER_UNKNOWN:'a record could not be read, and nobody can tell whose it was',
};

/** Every byte that a customer gets about a period, under every format. */
async function everything(t, from, to) {
  const file = async format => {
    const {body, headers} = await answer(gateway + '/reports/soc2?format=' + format + '&' + period(from, to), 200, t, bearer(t, 'analysts'));
    return [headers.get('content-disposition'), body];
  };
  return JSON.stringify([await summary(t, from, to), await file('csv'), await file('text')]);
}
async function keep(name, from, to, ...list) {
  const reports = {};
  for (const t of list) reports[t] = await everything(t, from, to);
  write('kept-' + name, reports);
}
async function same(name, from, to, ...list) {
  const reports = read('kept-' + name);
  for (const t of list) check(await everything(t, from, to) === reports[t], "Another customer's trouble changed a report");
}

/** Read everything as each customer, then ask for what belongs to each of the others. */
async function pairs(stage, from, to, ...list) {
  const snapshot = read('snapshot');
  const at = new Map(readEvidence().map(line => [line.key + line.digest, micros(line.event.timestamp)]));
  let compared = 0;
  for (const [t, wanted] of expectations(list)) {
    const owned = snapshot.canonical.filter(row => row.customer === t);
    const within = owned.filter(row => {
      const time = at.get(row.key + row.digest);
      return time >= micros(from) && time < micros(to);
    });
    const found = await summary(t, from, to);
    check(!difference(found, wanted), stage + ' summary has another coverage');
    check(found.events === within.length, stage + ' summary counts ' + found.events + ' events instead of ' + within.length);
    check(found.coverage.sources.every(source => source.sourceId.endsWith('-' + t)), 'Foreign source in a summary');

    const {body:csv, headers} = await answer(gateway + '/reports/soc2?format=csv&' + period(from, to), 200, t, bearer(t, 'analysts'));
    const {coverage, rows} = readReport(csv);
    const suffix = wanted.status === 'COMPLETE' ? '' : '-' + wanted.status.toLowerCase();
    check(rows.length === within.length && coverage.coverage_status === wanted.status && coverage.pending === '0'
      && coverage.lost === String(wanted.lost) && coverage.set_aside === String(wanted.setAside) && coverage.conflicts === String(wanted.conflicts)
      && within.every(row => rows.some(line => line.includes(',' + row.id + ',') && line.includes(',' + row.digest + ','))),
      stage + ' CSV mismatch');
    check(new RegExp(suffix + '\\.csv"?$').test(headers.get('content-disposition'))
      && (suffix || !/incomplete|unverified/.test(headers.get('content-disposition'))), 'CSV name hides its coverage');

    const {body:text} = await answer(gateway + '/reports/soc2?format=text&' + period(from, to), 200, t, bearer(t, 'analysts'));
    check(text.endsWith('\nCoverage: ' + wanted.status + '\nEND OF REPORT, ' + within.length + ' events\n')
      && text.includes('\nAccepted events not stored yet: 0\nAccepted events lost before they were stored: ' + (wanted.lost ? 'up to ' + wanted.lost : 0) + '\n')
      && text.includes('\nLeft out because another event has the same ID: ' + wanted.conflicts + '\n')
      && text.includes('\nSet aside and not stored: ' + wanted.setAside + '\n'), stage + ' text report mismatch');
    for (const [reason, words] of Object.entries(phrases)) {
      check(text.includes(words) === wanted.reasons.includes(reason) && coverage.gaps.includes(words) === wanted.reasons.includes(reason),
        'A file gives another reason');
    }

    for (const row of owned.filter(row => row.type === 'DATA_EXPORT')) {
      const {event, context} = JSON.parse(await request(gateway + '/audit-logs/' + row.id, 200, t, bearer(t)));
      check(event.resource === expected(t) && context.sourceId === row.source && context.evidenceSha256 === row.digest,
        'A shared identifier shows another event');
    }
    for (const other of customers.filter(c => c !== t)) {
      const foreign = table => snapshot[table].filter(row => row.customer === other);
      for (const {alert} of foreign('alerts').slice(-3)) {
        await request(gateway + '/alerts/' + alert, 404, t, bearer(t));
      }
      const own = new Set(owned.map(row => row.id));
      for (const {id} of foreign('canonical').filter(row => !own.has(row.id)).slice(-3)) {
        await request(gateway + '/audit-logs/' + id, 404, t, bearer(t));
      }
      await request(gateway + '/alert-rules/rule-' + other, 404, t, bearer(t));
      await request(gateway + '/reports/soc2/summary?' + period(from, to), 403, t, {...bearer(t), 'X-Acting-Customer-Id':other});
      compared++;
    }
  }
  check(compared === 6, 'Missing customer pair');
  console.log('  ' + stage + ': reports of three customers and all six ordered pairs checked in ' + requests() + ' requests');
}

/** The listed customers have exactly the records they had when remember ran. */
function unchanged(...list) {
  const [before, now] = [read('remembered'), read('snapshot')];
  for (const table of ['uploads', 'canonical', 'conflicts', 'replays', 'publications', 'alerts', 'setAside']) {
    const rows = snapshot => JSON.stringify(snapshot[table].filter(row => list.includes(row.customer)).map(row => JSON.stringify(row)).sort());
    check(rows(before) === rows(now), 'Records of an unaffected customer changed: ' + table);
  }
}

/** What a customer had stays as it was, although the collector sent some of it again. */
function replayed(customer) {
  const [before, now] = [read('remembered'), read('snapshot')];
  const mine = (snapshot, table) => snapshot[table].filter(row => row.customer === customer).map(row => JSON.stringify(row));
  const canonical = new Set(mine(now, 'canonical'));
  check(mine(before, 'canonical').every(row => canonical.has(row)), 'A replay changed a stored event');
  check(mine(before, 'conflicts').sort().join() === mine(now, 'conflicts').sort().join(), 'A replay became a conflict');
  const sent = read('collector').filter(event => event.customerId === customer).map(event => event.eventId);
  check(sent.length > new Set(sent).size, 'Nothing was replayed');
  console.log('  ' + (sent.length - new Set(sent).size) + ' retained events delivered again, none stored twice');
}

/** What existed before the loss exists again, with its outcome. The number is what alerting recorded a second time. */
function alertsAgain(missing) {
  const outcome = ({customer, id, alert, rule, delivery}) => JSON.stringify([customer, id, alert, rule, delivery]);
  const now = new Set(read('snapshot').alerts.map(outcome));
  const before = read('remembered').alerts;
  check(before.every(row => now.has(outcome(row))), 'An alert from before the loss is gone or has another outcome');
  const held = new Set(read('held'));
  const again = before.filter(row => !held.has(row.alert)).length;
  check(again === Number(missing), 'Alerting recorded ' + again + ' alerts again, and ' + missing + ' were missing');
  console.log(again);
}

/** Objects that the restored database has no receipt for. Record only what senders were told about. */
function objects() {
  const known = new Set(read('snapshot').uploads.map(row => row.key));
  const accepted = new Set(acknowledged().map(event => event.customerId + '/' + event.eventId));
  const found = new Map();
  for (const line of readEvidence().filter(line => !known.has(line.key))) {
    check(accepted.has(line.customer + '/' + line.id), 'An object holds an event that nobody was told about');
    found.set(line.key, line.objectDigest);
  }
  write('superseded', [...superseded(), ...found.keys()]);
  for (const [key, digest] of found) console.log(['auditflow-events', key, digest].join(','));
}

/** The comparison has to fail for a difference. Prove that on the data of this run. */
function inject() {
  const lines = readEvidence();
  const compare = change => {
    const snapshot = read('snapshot');
    change(snapshot);
    return account(acknowledged(), snapshot, lines, alertFor, new Set(superseded()));
  };
  const same = (row, other) => row.customer === other.customer && row.id === other.id;
  const row = compare(snapshot => {
    // One that was set aside before would count as that. The rows come in any order.
    const lost = snapshot.canonical.find(row => row.customer === 'load-02' && row.type === 'DATA_EXPORT'
      && !snapshot.setAside.some(each => each.consumer === 'enrichment' && same(each, row)));
    for (const table of ['canonical', 'publications', 'alerts']) snapshot[table] = snapshot[table].filter(each => !same(each, lost));
  });
  check(!row.complete && row.missing === 1, 'A missing row passed');
  const digest = compare(snapshot => { snapshot.canonical[0].digest = '0'.repeat(64); });
  check(!digest.complete && digest.missingLines === 1, 'A wrong digest passed');
  const alert = compare(snapshot => snapshot.alerts.pop());
  check(!alert.complete && alert.missingAlerts === 1, 'A missing alert passed');
  const excused = compare(snapshot => snapshot.setAside.push({...snapshot.alerts.pop(), consumer:'alerting'}));
  check(!excused.complete && excused.unalerted === 1, 'An alert that alerting gave up on passed');
  const actor = compare(snapshot => { snapshot.canonical[0].user = 'someone-else'; });
  check(!actor.complete && actor.wrongRows === 1, 'Another user passed');
  check(compare(() => {}).complete, 'The unchanged records do not reconcile');
  console.log('Injected a missing row, a wrong digest, a wrong user, a missing alert and one with a receipt. Each one was detected.');
}

switch (mode) {
  case 'enroll': writeFileSync('/tmp/credentials.json', readFileSync(0), {mode:0o600}); break;
  case 'send': await send(...args); break;
  case 'settled': reconciled(...args); break;
  case 'show': console.log('  ' + JSON.stringify(read('counts'))); break;
  case 'wait': await wait(...args); break;
  case 'pairs': await pairs(...args); break;
  case 'keep': await keep(...args); break;
  case 'same': await same(...args); break;
  case 'remember': write('remembered', read('snapshot')); break;
  case 'unchanged': unchanged(...args); break;
  case 'replayed': replayed(...args); break;
  case 'lost': write('lost', args); break;
  case 'objects': objects(); break;
  case 'alerts-missing': {
    // Only the moment before alerting goes back can show this
    const counts = account(acknowledged(), read('snapshot'), readEvidence(), alertFor, new Set(superseded()));
    check(counts.missingAlerts > 0 && !counts.missing && !counts.unacknowledged && !counts.wrongAlerts, 'Expected only missing alerts');
    write('held', read('snapshot').alerts.map(row => row.alert));
    console.log(counts.missingAlerts);
    break;
  }
  case 'alerts-again': alertsAgain(...args); break;
  case 'inject': inject(); break;
  case 'measured': {
    const [stage, seconds, ...more] = args;
    const counts = read('counts');
    console.log(['MEASURED ' + stage + ':', 'recovery ' + seconds + ' s,', counts.missing, 'of', counts.submissions,
      'accepted events lost' + more.map(each => ', ' + each).join('')].join(' '));
    break;
  }
  default: throw Error('Unknown step');
}

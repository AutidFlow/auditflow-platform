// Whether the records of a run hold the values that its scoring reads. A comparison with a missing
// value is simply false, so without this check a limit could look met. No I/O, so tests need no stack.

const number = Number.isFinite;
const count = value => Number.isInteger(value) && value >= 0;
const positive = value => number(value) && value > 0;
const text = value => typeof value === 'string' && value !== '';
const either = test => value => value === null || test(value);
const list = (test, length) => value => Array.isArray(value) && (length === undefined || value.length === length) && Array.from(value).every(test);
const numbers = value => value !== null && typeof value === 'object' && Object.values(value).every(number);
const copyOf = copies => value => count(value) && value < copies;

// One reason for each field in which any of these records has no valid value.
function damaged(name, records, tests) {
  if (!Array.isArray(records)) return [`The records of ${name} are missing`];
  return Object.entries(tests).flatMap(([field, test]) => {
    const wrong = records.filter(r => !test(r?.[field], r)).length;
    return wrong ? [`${wrong} records of ${name} have no valid value for ${field}`] : [];
  });
}
// The same for rows, whose fields have no name in the file.
const rows = (name, records, tests) => damaged(name, records?.map(row => Object.fromEntries(Object.keys(tests).map((field, i) => [field, row?.[i]]))), tests);

export function damagedRecords({settings: s, run, stored, aside, samples, clocks, machine, lookups, alerts, receipts, analyzed, reader}) {
  const {intake, gateway} = s.copies;
  return [
    ...damaged('the run', [run], {startedAtMs: number, endMs: number, lookupsByGateway: list(count, gateway)}),
    ...damaged('batches', run.batches, {
      customer: text, kind: kind => ['private', 'ordinary', 'replay'].includes(kind), phase: phase => ['warmup', 'steady', 'burst', 'afterBurst'].includes(phase),
      first: number, count: positive, due: number, attempts: count, ownDelay: number, attempted: either(number),
      // What was accepted was sent before.
      accepted: (accepted, b) => accepted === null || number(accepted) && b.attempted !== null && accepted >= b.attempted,
      copy: (copy, b) => copy === null ? b.attempted === null : copyOf(intake)(copy),
      acceptedBy: (copy, b) => copy === null ? b.accepted === null : copyOf(intake)(copy),
      tried: list(count, intake), answered: list(count, intake), refusals: numbers
    }),
    ...Object.entries(run.service ?? {}).flatMap(([service, changes]) =>
      damaged('the balancer', changes, {copy: copyOf(s.copies[service]), inService: value => typeof value === 'boolean', at: number})),
    // Null stops the scoring, because the database then recorded no commit times.
    ...rows('stored events', stored, {customer: text, first: number, committed: either(number), published: either(number), count: positive}),
    ...rows('events set aside', aside, {customer: text, first: number, count: positive}),
    ...damaged('samples of the queues', samples, {at: number, customers: value => value !== null && typeof value === 'object' && Object.values(value).every(list(number))}),
    ...damaged('comparisons of the clocks', [clocks?.before, clocks?.after], {offsetMs: number, uncertaintyMs: value => number(value) && value >= 0}),
    ...damaged('the machine', [machine], {cpus: positive}),
    ...damaged('samples of the machine', machine.samples, {at: number, busy: number, stolen: number}),
    ...damaged('look-ups', lookups, {customer: text, first: number, started: number, lastMissing: either(number), found: either(number), ended: number, errors: numbers}),
    ...reader ? damaged('the live reader', [reader], {fromMs: number, toMs: number, requests: count, byGateway: list(count, gateway)}) : [],
    ...damaged('refreshed statistics', analyzed, {from: number, to: number}),
    ...s.delivery ? [
      ...rows('the reading of alerts', alerts?.filter(([kind]) => kind !== 'alert'), {kind: kind => kind === 'taken', time: number}),
      ...rows('alerts', alerts?.filter(([kind]) => kind === 'alert'), {kind: text, customer: text, event: text, id: text, state: text, attempts: count, recorded: number,
        settled: (settled, a) => number(settled) || settled === null && !['SENT', 'PARTIAL'].includes(a.state)}),
      ...damaged('the receiver', receipts?.slice(0, 1), {violations: numbers, forgotten: count}),
      ...rows('receipts', receipts?.slice(1), {customer: text, id: text, first: number, last: number, requests: count, confirmed: either(number), confirmations: count})
    ] : []
  ];
}

export function damagedCollectorRecords({settings: s, load, rows: log, requests, sentUnexpected, stored, samples, stop, quarantined, reports, issued, finalPosition, cpus}) {
  const answered = kind => requests?.filter(q => q?.kind === kind && q.status === 200);
  return [
    ...damaged('the run', [{...load, issued, sentUnexpected, finalPosition, cpus}], {startedAt: number, rows: count, issued: count, sentUnexpected: count, finalPosition: count, cpus: positive}),
    ...rows('the log', log, {time: number, marker: value => typeof value === 'string', who: text}),
    ...damaged('requests', requests, {kind: text, arrived: number, answered: number, status: count}),
    ...damaged('delivered pages', answered('batch'), {accepted: list(text), refused: list(text)}),
    ...damaged('claims', answered('claim'), {to: number, through: either(number)}),
    ...rows('stored events', stored, {id: text, marker: either(text), occurred: number, committed: either(number), published: either(number)}),
    ...damaged('samples of the checkpoint', samples, {at: number, monotonic: number, position: count, since: number, busy: number, stolen: number}),
    ...stop ? damaged('the stop', [stop], {stoppedAt: number, resumedAt: number}) : [],
    ...damaged('quarantined rows', quarantined?.map(marker => ({marker})), {marker: text}),
    // A look-up and a report leave one record each.
    ...damaged('reports', reports, {asked: number, answered: number, newest: value => value === undefined || either(text)(value), confirmedThrough: value => value === undefined || either(number)(value)})
  ];
}

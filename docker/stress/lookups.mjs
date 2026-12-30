// Compares what look-ups through the gateway saw with the commit times that the
// result uses. No I/O, so tests need no stack. Times are in milliseconds since
// the load began.
//
// PostgreSQL notes the time of a commit, then waits until the disk has it, and
// only then shows it to others. If the disk is slow, an event can stay hidden for
// a second or more after its commit time. It can never be visible before it.
import {highest, round} from './percentiles.mjs';

// The clock of the engine is corrected by a few milliseconds during a run, and a
// session of the database can need a moment to go on after its commit is on the disk.
const TOLERANCE_MS = 25;
// Look-ups ask at least twice a second. This leaves room for a slow answer.
export const LOOKUP_LIMIT_MS = 2000;
// In 55 saved runs every commit was proven to be finished within 3.6 s. With a
// longer pause the commit times would say too little about the time to search.
const HIDDEN_LIMIT_MS = 5000;

// For each commit time, when PostgreSQL had finished that commit at the latest.
// The publisher reads events only after their commit, and the next events of a
// customer are stored by the same consumer after the commit before. Commits reach
// the disk in one order, so a finished one also proves those before it.
function finishedBy(joined) {
  const proofs = new Map();
  const prove = (commit, at) => proofs.set(commit, Math.min(at, proofs.get(commit) ?? Infinity));
  for (const batches of Map.groupBy(joined, b => b.customer).values()) {
    const groups = batches.flatMap(b => b.groups).filter(g => g.stored !== null).sort((a, b) => a.stored - b.stored);
    let next = Infinity, after = Infinity;
    for (const {stored, published} of groups.reverse()) {
      if (stored !== next) [next, after] = [stored, next];
      prove(stored, Math.min(after, published ?? Infinity));
    }
  }
  let earliest = Infinity;
  for (const commit of [...proofs.keys()].sort((a, b) => b - a)) {
    earliest = Math.min(earliest, proofs.get(commit));
    proofs.set(commit, earliest);
  }
  return proofs;
}

export function checkLookups(lookups, joined, clockErrorMs) {
  const byBatch = new Map(joined.map(b => [b.customer + ' ' + b.first, b]));
  const finished = finishedBy(joined);
  const tolerance = TOLERANCE_MS + clockErrorMs;
  let confirmed = 0, tooSlow = 0, late = 0, unseen = 0;
  const behindCommit = [], hidden = [], contradictions = [];
  const errors = {};
  for (const l of lookups) {
    const stored = byBatch.get(l.customer + ' ' + l.first).groups.map(g => g.stored);
    // The look-up asks for the last event of the batch, which commits last.
    const commit = stored.includes(null) ? null : highest(stored);
    const proof = commit === null ? null : finished.get(commit);
    const visibleBy = commit === null ? null : Math.min(proof, commit + HIDDEN_LIMIT_MS);
    for (const [kind, n] of Object.entries(l.errors)) errors[kind] = (errors[kind] ?? 0) + n;
    if (commit !== null && l.found !== null) behindCommit.push(l.found - commit);
    if (commit !== null && l.lastMissing !== null && l.lastMissing > commit + tolerance) hidden.push(l.lastMissing - commit);

    let reason = null;
    if (l.found !== null && commit === null) reason = 'found without a commit';
    else if (l.found !== null && l.found < commit - tolerance) reason = 'found before its commit';
    else if (commit !== null && l.lastMissing !== null && l.lastMissing > visibleBy + tolerance) {
      reason = proof === visibleBy ? 'missing after PostgreSQL had finished the commit' : `missing for more than ${HIDDEN_LIMIT_MS} ms after the commit`;
    }
    if (reason) {
      contradictions.push({customer: l.customer, first: l.first, reason, commitMs: round(commit),
        finishedByMs: proof === Infinity ? null : round(proof), lastMissingMs: round(l.lastMissing), foundMs: round(l.found)});
    }
    // The gateway did not find a visible event although the look-up kept asking.
    else if (commit !== null && (l.found ?? l.ended) > Math.max(visibleBy, l.started) + LOOKUP_LIMIT_MS) tooSlow++;
    else if (l.found === null) unseen++;
    // Without an earlier answer that lacked the event, this shows only that the commit was not later.
    else if (l.lastMissing === null) late++;
    else confirmed++;
  }
  const most = list => list.length ? round(highest(list)) : null;
  return {confirmed, contradicted: contradictions.length, tooSlow, late, unseen, errors, maxMsAfterCommit: most(behindCommit),
    hidden: {lookups: hidden.length, maxMs: most(hidden)}, contradictions};
}

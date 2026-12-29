import type { CoverageStatus, GapReason, InterruptionReason, ReportCoverage } from '../api/types';
import { formatDateTime, humanize } from '../util/format';

const MEANING: Record<CoverageStatus, string> = {
  COMPLETE: 'Every source active in this period covered all of it, and everything accepted is stored.',
  UNVERIFIED: 'Nothing proves that this period was fully collected and stored. Activity may be missing.',
  INCOMPLETE: 'For a reason listed below, activity may be missing from this period or be listed in another one.',
};
const BADGE: Record<CoverageStatus, string> = { COMPLETE: 'badge-low', UNVERIFIED: 'badge-warn', INCOMPLETE: 'badge-critical' };

/** The same words as in the gateway's Reasons, which ReportCoverageTest checks. */
const REASONS: Record<GapReason | InterruptionReason, string> = {
  CHECKPOINT_LOST: 'The collector lost its place',
  LOG_REPLACED: 'The database log was replaced',
  RECORDING_OFF: 'The database restarted, or its log was off or could not be checked',
  EVENTS_REFUSED: 'Events were refused',
  LEDGER_BEHIND: 'The collector’s confirmation is missing here, for example after a backup was restored',
  TIMES_UNCERTAIN: 'Some activity may have been recorded with another time than when it happened, and be listed in another period',
  RECORDS_EXPIRED: 'accepted records expired before they were stored',
  TOPIC_REPLACED: 'the queue of accepted records was replaced, perhaps before all of them were stored',
  OWNER_UNKNOWN: 'a record could not be read, and nobody can tell whose it was',
};

/** What the report can prove about its own period. The status is always a word, never a colour alone. */
export default function Coverage({ coverage }: { coverage: ReportCoverage }) {
  const gaps = coverage.sources.flatMap((source) => source.gaps.map((gap) => ({ ...gap, sourceId: source.sourceId })));
  return (
    <section aria-labelledby="coverage-title">
      <div className="card-title">
        <h3 id="coverage-title">Coverage</h3>
        <span className={`badge ${BADGE[coverage.status]}`}>{humanize(coverage.status)}</span>
      </div>
      <p>{MEANING[coverage.status]}</p>
      <ul>
        <li>{coverage.confirmedThrough
          ? <>Confirmed through <Utc at={coverage.confirmedThrough} /></> : 'No part of this period is confirmed'}</li>
        <li>Accepted events not stored yet: {atMost(coverage.pendingCount)}</li>
        <li>Accepted events lost before they were stored: {atMost(coverage.lostCount)}</li>
        <li>{events(coverage.setAside)} set aside and {coverage.setAside === 1 ? 'is' : 'are'} not stored</li>
        {coverage.setAsideUndated > 0 && (
          <li>{events(coverage.setAsideUndated, ' without a readable time')} set aside, possibly from this period</li>
        )}
        <li>Left out because another event has the same ID: {coverage.conflictCount.toLocaleString()}</li>
        {coverage.conflictsUndated > 0 && (
          <li>Left out for the same reason at an unknown time, possibly in this period: {coverage.conflictsUndated.toLocaleString()}</li>
        )}
        {coverage.expiredBefore && (
          <li>Past retention: evidence from before <Utc at={coverage.expiredBefore} /> may have been removed</li>
        )}
        {coverage.interruptions.map(({ to, reason }) => (
          <li key={to + reason}>Any time up to <Utc at={to} />: {inWords(reason)}</li>
        ))}
        <NotListed count={coverage.interruptionCount - coverage.interruptions.length} what="interruptions" />
        {coverage.sourceCount === 0 && <li>No source was enrolled in this period</li>}
        <NotListed count={coverage.gapCount - gaps.length} what="gaps" />
        <NotListed count={coverage.sourceCount - coverage.sources.length} what="sources" />
      </ul>
      {gaps.length > 0 && (
        <div className="table-card">
          <table aria-label="Collection gaps">
            <thead>
              <tr><th scope="col">Source</th><th scope="col">Gap from</th><th scope="col">Gap to</th><th scope="col">Reason</th></tr>
            </thead>
            <tbody>
              {gaps.map((gap, i) => (
                <tr key={i}>
                  <th scope="row"><code>{gap.sourceId}</code></th>
                  <td><Utc at={gap.from} /></td>
                  <td><Utc at={gap.to} /></td>
                  <td>{inWords(gap.reason)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {coverage.sources.length > 0 && (
        <div className="table-card">
          <table aria-label="Sources">
            <thead>
              <tr><th scope="col">Source</th><th scope="col">Kind</th><th scope="col">Status</th><th scope="col">Proven coverage</th></tr>
            </thead>
            <tbody>
              {coverage.sources.map((source) => (
                <tr key={source.sourceId}>
                  <th scope="row"><code>{source.sourceId}</code></th>
                  <td>{source.kind === 'mysql' ? 'MySQL' : 'API'}</td>
                  <td>{humanize(source.status)}</td>
                  <td>{source.coveredFrom && source.coveredThrough
                    ? <><Utc at={source.coveredFrom} /> – <Utc at={source.coveredThrough} /></> : 'No part of this period'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

/** A page that is still open can meet a gateway that knows more reasons. */
function inWords(reason: GapReason | InterruptionReason): string {
  return REASONS[reason] ?? reason;
}

function atMost(count: number) {
  return count === 0 ? '0' : `up to ${count.toLocaleString()}`;
}

function events(count: number, which = '') {
  return `${count.toLocaleString()} ${count === 1 ? 'event' : 'events'}${which} ${count === 1 ? 'was' : 'were'}`;
}

function NotListed({ count, what }: { count: number; what: string }) {
  return count > 0 ? <li>{count.toLocaleString()} more {what} are not listed</li> : null;
}

function Utc({ at }: { at: string }) {
  return <time dateTime={at}>{formatDateTime(at)}</time>;
}

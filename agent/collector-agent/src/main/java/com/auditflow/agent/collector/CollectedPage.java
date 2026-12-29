package com.auditflow.agent.collector;

import com.auditflow.agent.collector.CoverageClaim.Reason;
import com.auditflow.common.model.AuditEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * One page of the log, and what may be claimed once it is delivered.
 *
 * @param events     what happened, by the rows of the page
 * @param from       how far the log was settled before it
 * @param end        how far it is once the page is delivered
 * @param behind     whether more rows were waiting
 * @param breaks     why the page does not continue what was proven before it. Empty when it does
 * @param brokenFrom where the losses behind {@code breaks} can start, null without any. Only matters when it is
 *                   before what is confirmed
 * @param forgotten  the registry has less than the checkpoint, or nothing. It was restored from a backup
 * @param readBy     by the clock of the database, a time after the last row of the page was written
 */
record CollectedPage(List<AuditEvent> events, Checkpoint from, Checkpoint end, boolean behind, List<Reason> breaks,
                     Instant brokenFrom, boolean forgotten, Instant readBy) {

    /** See {@link CommittableCollector#coverage}. */
    List<CoverageClaim> coverage(List<Instant> refused) {
        Instant since = end.since();
        boolean recording = end.log().recording();
        boolean first = breaks.contains(Reason.FIRST_ENROLLMENT);
        List<CoverageClaim> claims = new ArrayList<>();
        if (forgotten) {
            // First what the registry lost, up to the checkpoint. It must not pass for a part of the break
            claims.add(new CoverageClaim(from.since(), from.since(), null));
        }
        for (Reason reason : breaks) {
            // Repeated after a refusal, a first enrollment would read as a loss
            if (reason != Reason.FIRST_ENROLLMENT || refused.isEmpty()) {
                claims.add(new CoverageClaim(brokenFrom, since, reason));
            }
        }
        if (!recording) {
            // The same time until it is on again, so the registry sees one gap that is still open
            claims.add(new CoverageClaim(since, since, Reason.RECORDING_OFF));
        } else if (breaks.isEmpty() && (!behind || !refused.isEmpty())) {
            // A page of a backlog proves nothing yet, and intake limits how often a source may claim.
            // The clock of a server can step back
            Instant start = since.isBefore(from.since()) ? since : from.since();
            claims.add(new CoverageClaim(start, refused.isEmpty() ? since : start, null));
        }
        if (!refused.isEmpty()) {
            // The gaps before these two enclose all the others. A time after
            // the page was read comes from the time zone of a session. The
            // event is not from the future, and the registry takes no such time.
            List<Instant> times = refused.stream().map(at -> at.isAfter(readBy) ? readBy : at).sorted().toList();
            Instant earliest = times.get(0);
            Instant latest = times.get(times.size() - 1);
            if (earliest.isBefore(latest)) {
                claims.add(new CoverageClaim(earliest, earliest, Reason.EVENTS_REFUSED));
            }
            // Nothing is proven while the log is off, nor before a first enrollment
            boolean proven = recording && !first && since.isAfter(latest);
            claims.add(new CoverageClaim(latest, proven ? since : latest, Reason.EVENTS_REFUSED));
        }
        return claims;
    }
}

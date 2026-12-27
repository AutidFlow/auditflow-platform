package com.auditflow.gateway.api;

import java.time.Instant;
import java.util.List;

/**
 * What can be proven about a report's own period. All of it is about this
 * customer, except for the interruptions and the retention.
 *
 * @param confirmedThrough nothing in the period is known to be missing or unproven before this time;
 *                         null when that cannot be said of any part of it
 * @param expiredBefore    evidence from before this time may have been removed under retention; null when
 *                         that does not reach into the period
 * @param pendingCount     accepted events that are not stored yet, at most. They are counted in the groups in
 *                         which they arrived, and one that reaches into the period counts as a whole
 * @param lostCount        accepted events that were lost before they were stored, counted in the same way
 * @param setAside         events in the period that could not be processed and are still not stored
 * @param setAsideUndated  the same without a readable time and received outside the period, which they may
 *                         belong to
 * @param conflictCount    events in the period that are not in the report because another one has the same ID
 * @param conflictsUndated the same without a known time, which may belong to the period
 * @param interruptions    what this deployment as a whole lost, the latest first
 * @param interruptionCount how many there are; more than are listed when the list was cut
 * @param gapCount         the gaps of all sources, listed or not
 * @param sources          those that were enrolled during the period, delivered events from it or have a gap in it,
 *                         the worst first
 * @param sourceCount      how many there are; more than are listed when the list was cut
 */
public record ReportCoverage(Status status, Instant confirmedThrough, Instant expiredBefore,
                             long pendingCount, long lostCount, long setAside, long setAsideUndated,
                             long conflictCount, long conflictsUndated,
                             List<Interruption> interruptions, int interruptionCount, int gapCount,
                             List<Source> sources, int sourceCount) {

    /** From the best to the worst. */
    public enum Status { COMPLETE, UNVERIFIED, INCOMPLETE }

    /**
     * @param coveredFrom    where proven coverage first begins within the period, null for none
     * @param coveredThrough where it last ends; there can be gaps in between
     * @param gaps           the earliest gaps in the period
     * @param gapCount       how many there are; more than are listed when the list was cut
     */
    public record Source(String sourceId, String kind, Status status, Instant coveredFrom, Instant coveredThrough,
                         List<Gap> gaps, int gapCount) {
    }

    /**
     * Activity from this time to that may be missing, both included. The
     * two are equal when nobody can date the loss, or while recording is
     * still off.
     *
     * @param reason what opened the next span of {@code source_coverage}
     */
    public record Gap(Instant from, Instant to, String reason) {
    }

    /**
     * Accepted activity from any time up to this one may not be stored.
     * It could have been any customer's, so every customer is told alike.
     */
    public record Interruption(Instant to, String reason) {
    }
}

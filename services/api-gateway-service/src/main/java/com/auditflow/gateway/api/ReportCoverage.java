package com.auditflow.gateway.api;

import java.time.Instant;
import java.util.List;

/**
 * What can be proven about a report's own period.
 *
 * @param confirmedThrough nothing in the period is known to be missing or unproven before this time;
 *                         null when that cannot be said of any part of it
 * @param processedThrough everything accepted by this time is stored or set aside, for the deployment as a whole;
 *                         null when that was never confirmed. An event accepted later can belong to any period
 * @param expiredBefore    evidence from before this time may have been removed under retention; null when
 *                         that does not reach into the period
 * @param setAside         events in the period that could not be processed and are still not stored
 * @param setAsideUndated  the same without a readable time and received outside the period, which they may
 *                         belong to
 * @param interruptions    what this deployment as a whole lost or could not attribute, the worst first
 * @param interruptionCount how many there are; more than are listed when the list was cut
 * @param sources          those that were enrolled during the period or have a gap in it, the worst first
 * @param sourceCount      how many there are; more than are listed when the list was cut
 */
public record ReportCoverage(Status status, Instant confirmedThrough, Instant processedThrough,
                             Instant expiredBefore, long setAside, long setAsideUndated,
                             List<Interruption> interruptions, int interruptionCount,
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
     * two are equal when nobody can date the loss.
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

package com.auditflow.agent.collector;

import java.time.Instant;

/**
 * A period that a collector proves it delivered, by the clock of the source
 * database.
 *
 * @param from   where the proof starts
 * @param to     where it ends
 * @param reason why it does not continue what came before, or null when it does
 */
public record CoverageClaim(Instant from, Instant to, Reason reason) {

    public enum Reason {
        FIRST_ENROLLMENT,
        /** The registry has history and the disk has none, or nothing that proves what follows it. */
        CHECKPOINT_LOST,
        /** The last row read is not where it was. */
        LOG_REPLACED,
        /**
         * The log was off, or unreadable, or was perhaps off between two polls or before a restart. Or a session can
         * have left it. The claim has no length while that lasts.
         */
        RECORDING_OFF,
        /** Intake will never take an event, so it exists only in quarantine. */
        EVENTS_REFUSED,
        /** A row was, or can have been, dated with another time than when it was written. Its event is in another period. */
        TIMES_UNCERTAIN
    }
}

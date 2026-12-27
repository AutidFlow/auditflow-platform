package com.auditflow.agent.collector;

import java.time.Duration;
import java.time.Instant;

/**
 * What the log shows of statements that change how a session is logged.
 *
 * @param logOff   of taking sessions out of the log, with {@code sql_log_off}
 * @param timeZone of setting the time zone in which a session dates its rows
 */
record Traces(Trace logOff, Trace timeZone) {

    static final Traces NONE = new Traces(Trace.NONE, Trace.NONE);

    /** A row says when it was written in the time zone of its session. From +14:00 to -13:59 is the most it can be off. */
    static final Duration ZONES = Duration.ofHours(28);

    /** @param startedAt when the server started, null when it does not say */
    static Traces of(LogRow row, StatementClassifier.Finding found, Instant startedAt) {
        // If in doubt, the row is from this run
        boolean thisRun = startedAt == null || row.time().isAfter(startedAt.minus(ZONES));
        Instant run = !thisRun ? null : startedAt == null ? Instant.EPOCH : startedAt;
        return new Traces(new Trace(found.silence() ? run : null, found.lasting()),
                new Trace(row.zoned() ? run : null, row.zoned() && (row.defines() || found.defines())));
    }

    /** Together with what was found since. That can be from a later run, if the server does not say when it started. */
    Traces and(Traces later) {
        return new Traces(logOff.and(later.logOff), timeZone.and(later.timeZone));
    }

    /** What is left of them on the run that started then, null when the server does not say. */
    Traces on(Instant startedAt) {
        return new Traces(logOff.on(startedAt), timeZone.on(startedAt));
    }

    /**
     * @param run     when the server started on which a session can have done it, {@link Instant#EPOCH} when that is not
     *                known; null when none did. Only the end of that run is sure to end the session
     * @param lasting whether a routine, trigger or event can do it. A restart does not remove it
     */
    record Trace(Instant run, boolean lasting) {

        private static final Trace NONE = new Trace(null, false);

        private Trace and(Trace later) {
            return new Trace(later.run == null ? run : later.run, lasting || later.lasting);
        }

        private Trace on(Instant startedAt) {
            if (run == null || startedAt == null || run.equals(startedAt)) {
                return this;
            }
            return new Trace(run.equals(Instant.EPOCH) ? startedAt : null, lasting);
        }

        /** Whether a session can have done it. */
        boolean possible() {
            return run != null || lasting;
        }
    }
}

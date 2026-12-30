package com.auditflow.ingestion.intake;

import org.jspecify.annotations.Nullable;

/**
 * A request that is refused as a whole: none of its events count as stored.
 * The message is written for the source and is sent to it. Whatever the
 * source should not see is logged where it happened.
 */
public final class RefusedException extends RuntimeException {

    public enum Reason {
        /** Not the JSON this endpoint takes. */
        MALFORMED,
        TOO_LARGE,
        /** An event claims another tenant than the one the token belongs to. */
        TENANT_MISMATCH,
        /** More events than one tenant may send. */
        RATE_LIMITED,
        /** Kafka or the ledger did not take them all, or too many requests were waiting for Kafka already. */
        NOT_STORED
    }

    /** Which limit refused a valid request. The source is not told, so it says nothing about the others. */
    public enum Limit {
        /** This customer sent more events than one may. */
        CUSTOMER_RATE,
        /** Too many events wait in the partition that this customer shares with others, or it waits for room already. */
        PARTITION_ROOM,
        /** For ten seconds nobody could read how many wait. */
        NO_MEASUREMENT,
        /** The database that all copies of intake count in did not answer. */
        NO_COORDINATION,
        /** This customer has its part of the requests that one copy takes on at once. */
        CUSTOMER_IN_FLIGHT,
        /** All customers together have. */
        IN_FLIGHT,
        /** The threads of one copy that one customer, or all together, may keep. */
        THREADS
    }

    private final Reason reason;
    private final @Nullable Limit limit;
    private final int events;
    private final long retryAfterSeconds;

    /**
     * @param events            how many events are refused; 1 when the request was not read far enough to tell
     * @param retryAfterSeconds when the same request is worth sending again, or 0 when it never is
     */
    public RefusedException(Reason reason, int events, long retryAfterSeconds, String message) {
        this(reason, null, events, retryAfterSeconds, message);
    }

    private RefusedException(Reason reason, @Nullable Limit limit, int events, long retryAfterSeconds, String message) {
        super(message);
        this.reason = reason;
        this.limit = limit;
        this.events = events;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    /**
     * The one refusal that is our fault, and over as soon as Kafka is back.
     *
     * @param limit null when nothing was full and storing failed
     */
    public static RefusedException notStored(@Nullable Limit limit, int events, String message) {
        return new RefusedException(Reason.NOT_STORED, limit, events, 5, message);
    }

    /** Says the same whichever limit it was. */
    static RefusedException tooMany(Limit limit, int events, long retryAfterSeconds) {
        return new RefusedException(Reason.RATE_LIMITED, limit, events, retryAfterSeconds,
                "too many events; try again in " + retryAfterSeconds + " s");
    }

    public Reason reason() {
        return reason;
    }

    public @Nullable Limit limit() {
        return limit;
    }

    public int events() {
        return events;
    }

    public long retryAfterSeconds() {
        return retryAfterSeconds;
    }
}

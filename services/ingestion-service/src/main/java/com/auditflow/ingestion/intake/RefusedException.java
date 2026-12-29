package com.auditflow.ingestion.intake;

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

    private final Reason reason;
    private final int events;
    private final long retryAfterSeconds;

    /**
     * @param events            how many events are refused; 1 when the request was not read far enough to tell
     * @param retryAfterSeconds when the same request is worth sending again, or 0 when it never is
     */
    public RefusedException(Reason reason, int events, long retryAfterSeconds, String message) {
        super(message);
        this.reason = reason;
        this.events = events;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    /** The one refusal that is our fault, and over as soon as Kafka is back. */
    public static RefusedException notStored(int events, String message) {
        return new RefusedException(Reason.NOT_STORED, events, 5, message);
    }

    public Reason reason() {
        return reason;
    }

    public int events() {
        return events;
    }

    public long retryAfterSeconds() {
        return retryAfterSeconds;
    }
}

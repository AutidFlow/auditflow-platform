package com.auditflow.alerting.delivery;

import java.time.Duration;

/**
 * How one attempt to reach a customer through one channel ended.
 *
 * @param reason    why it did not get through, for the log: never a webhook, an address or the other side's own words
 * @param notBefore how long the other side asked us to wait; zero when it did not
 */
record Outcome(Result result, String reason, Duration notBefore) {

    enum Result {
        SENT,
        /** It may work later. */
        RETRY,
        /** It will not work, however often we ask. */
        REFUSED,
        /** Nobody has said where this customer's alerts go. */
        NO_DESTINATION
    }

    static final Outcome SENT = new Outcome(Result.SENT, "", Duration.ZERO);
    static final Outcome NO_DESTINATION = new Outcome(Result.NO_DESTINATION, "no destination configured", Duration.ZERO);

    static Outcome retry(String reason) {
        return retry(reason, Duration.ZERO);
    }

    static Outcome retry(String reason, Duration notBefore) {
        return new Outcome(Result.RETRY, reason, notBefore);
    }

    static Outcome refused(String reason) {
        return new Outcome(Result.REFUSED, reason, Duration.ZERO);
    }
}

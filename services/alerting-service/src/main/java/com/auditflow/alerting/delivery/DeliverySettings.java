package com.auditflow.alerting.delivery;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * How hard to try.
 *
 * @param workers      alerts being sent at the same time
 * @param lease        how long a claimed alert and its customer's turn are ours; if we die, the time until somebody else sends
 * @param pollInterval how often to look for alerts that became due without anyone saying so
 * @param maxAttempts  after this many the alert is given up on
 * @param retryWindow  the time between the first and the last of them
 */
@ConfigurationProperties("audit.alerting.delivery")
record DeliverySettings(int workers, Duration lease, Duration pollInterval, int maxAttempts, Duration retryWindow) {

    DeliverySettings {
        if (lease == null || lease.toMillis() < 1) {
            throw new IllegalArgumentException("Delivery lease must be at least one millisecond");
        }
        if (maxAttempts < 1 || maxAttempts > Short.MAX_VALUE) {
            throw new IllegalArgumentException("Delivery attempt limit must fit a positive smallint");
        }
    }

    /**
     * How many workers customers may use whose last attempt was slow. The others are left to everybody else,
     * however many receivers hang. A single worker is divided by time, see {@link AlertDispatcher}.
     */
    int slowWorkers() {
        return Math.max(1, workers / 2);
    }

    /** Each wait is three times the one before it, and all of them together are the retry window. */
    Duration backOff(int attempt) {
        double share = 2 * Math.pow(3, attempt - 1) / (Math.pow(3, maxAttempts - 1) - 1);
        return Duration.ofMillis(Math.round(retryWindow.toMillis() * share));
    }
}

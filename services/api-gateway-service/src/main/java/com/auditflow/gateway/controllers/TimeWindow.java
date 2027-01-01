package com.auditflow.gateway.controllers;

import java.time.Duration;
import java.time.Instant;

/**
 * A half-open window {@code [from, to)} from two optional query
 * parameters: {@code to} defaults to now, {@code from} to a default length
 * before it. A window that is inverted or too long is a 400: the caller
 * gets told, rather than an empty answer or an endless one.
 */
public record TimeWindow(Instant from, Instant to) {

    /** The longest window that is answered with a number per day. */
    public static final Duration MAX_LENGTH = Duration.ofDays(366);

    /**
     * @param maxLength the longest window accepted, or null for no cap
     */
    public static TimeWindow resolve(Instant from, Instant to, Duration defaultLength, Duration maxLength) {
        Instant end = to != null ? to : Instant.now();
        Instant start = from != null ? from : end.minus(defaultLength);
        requireOrder(start, end);
        if (maxLength != null && Duration.between(start, end).compareTo(maxLength) > 0) {
            throw Params.badRequest("window is longer than " + maxLength.toDays() + " days; narrow it");
        }
        return new TimeWindow(start, end);
    }

    /** Either may be null, for no limit on that side. */
    static void requireOrder(Instant from, Instant to) {
        if (from != null && to != null && !from.isBefore(to)) {
            throw Params.badRequest("from must be before to");
        }
    }
}

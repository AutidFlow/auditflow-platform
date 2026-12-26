package com.auditflow.gateway.api;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

/**
 * Everything the dashboard shows, in one response, for one customer and
 * one time window. Counts are over {@code [from, to)}; {@code previous}
 * covers the window of the same length just before it, for deltas.
 *
 * @param perDay       one bucket per UTC day in the window, zero-filled, oldest first
 * @param perHour      the same per hour, for a window of up to three days; empty for a longer one
 * @param byRisk       events per risk level (every level present, zero when none)
 * @param byControl    events per {@code FRAMEWORK:CONTROL}, most frequent first
 * @param byHourOfWeek events by UTC weekday and hour: seven lists of 24, Monday first
 */
public record Stats(Window window, Totals totals, Totals previous, List<DayBucket> perDay, List<HourBucket> perHour,
                    Map<String, Long> byType, Map<String, Long> byRisk, Map<String, Long> byControl,
                    List<NameCount> topUsers, List<NameCount> topResources, List<List<Long>> byHourOfWeek) {

    public record Window(Instant from, Instant to) {
    }

    /**
     * @param undelivered alerts closed without confirmation for every configured channel
     * @param users       distinct user ids seen in the window
     */
    public record Totals(long events, long alerts, long undelivered, long critical, long anomalous, long users) {
    }

    /**
     * @param byRisk events that day per risk level, every level present
     */
    public record DayBucket(LocalDate day, long events, long alerts, long anomalous, Map<String, Long> byRisk) {
    }

    /** @param hour when it starts */
    public record HourBucket(Instant hour, long events, long alerts, long anomalous, Map<String, Long> byRisk) {
    }

    public record NameCount(String name, long count) {
    }
}

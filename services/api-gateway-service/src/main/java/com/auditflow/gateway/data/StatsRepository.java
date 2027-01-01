package com.auditflow.gateway.data;

import com.auditflow.common.enums.RiskLevel;
import com.auditflow.gateway.api.Stats;
import com.auditflow.gateway.data.EventCounts.Dimension;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The dashboard's numbers for one customer and one window, all from the
 * same moment. Event numbers come from {@link EventCounts}, so a year of a
 * busy customer costs about as much as a day of a quiet one. Days and hours
 * are UTC, and one without events is a zero rather than missing.
 */
@Repository
public class StatsRepository {

    private static final int TOP_N = 10;

    /** A window up to this long also comes by the hour: "the last 24 hours" is two days, and two bars say little. */
    private static final Duration HOURLY_UP_TO = Duration.ofDays(3);

    private final TenantJdbc tenant;
    private final HeavyWork heavy;

    public StatsRepository(TenantJdbc tenant, HeavyWork heavy) {
        this.tenant = tenant;
        this.heavy = heavy;
    }

    public Stats stats(String customerId, Instant from, Instant to) {
        Instant before = from.minus(Duration.between(from, to));
        return heavy.lookUp(customerId, place -> tenant.read(customerId, place, jdbc -> {
            EventCounts events = EventCounts.of(jdbc, customerId, from, to);
            EventCounts earlier = EventCounts.of(jdbc, customerId, before, from);
            Map<String, Long> byRisk = events.by(Dimension.RISK);
            EventCounts.Top users = events.top(Dimension.USER, TOP_N);
            Alerts alerts = Alerts.read(jdbc, customerId, from, to);

            return new Stats(
                    new Stats.Window(from, to),
                    totals(byRisk, events, users, alerts),
                    totals(earlier.by(Dimension.RISK), earlier, earlier.top(Dimension.USER, 1),
                            Alerts.read(jdbc, customerId, before, from)),
                    timeline(ChronoUnit.DAYS, from, to, events, alerts, (start, all, fired, anomalous, risks) ->
                            new Stats.DayBucket(LocalDate.ofInstant(start, ZoneOffset.UTC), all, fired, anomalous, risks)),
                    Duration.between(from, to).compareTo(HOURLY_UP_TO) > 0 ? List.of()
                            : timeline(ChronoUnit.HOURS, from, to, events, alerts, Stats.HourBucket::new),
                    events.by(Dimension.TYPE),
                    withEveryRisk(byRisk),
                    events.by(Dimension.CONTROL),
                    ranked(users),
                    ranked(events.top(Dimension.RESOURCE, TOP_N)),
                    events.byHourOfWeek());
        }));
    }

    private static Stats.Totals totals(Map<String, Long> byRisk, EventCounts events, EventCounts.Top users, Alerts alerts) {
        return new Stats.Totals(sum(byRisk), alerts.count, alerts.undelivered,
                byRisk.getOrDefault(RiskLevel.CRITICAL.name(), 0L),
                sum(events.by(Dimension.ANOMALOUS)), users.distinct());
    }

    private interface Bucket<T> {
        T of(Instant start, long events, long alerts, long anomalous, Map<String, Long> byRisk);
    }

    private static <T> List<T> timeline(ChronoUnit unit, Instant from, Instant to, EventCounts events, Alerts alerts,
                                        Bucket<T> bucket) {
        Map<Instant, Map<String, Long>> byRisk = events.per(unit, Dimension.RISK);
        Map<Instant, Map<String, Long>> anomalous = events.per(unit, Dimension.ANOMALOUS);
        Map<Instant, Long> fired = alerts.per(unit);
        return every(unit, from, to).stream().map(start -> {
            Map<String, Long> risks = withEveryRisk(byRisk.getOrDefault(start, Map.of()));
            return bucket.of(start, sum(risks), fired.getOrDefault(start, 0L),
                    sum(anomalous.getOrDefault(start, Map.of())), risks);
        }).toList();
    }

    private static final class Alerts {
        private long count;
        private long undelivered;
        private final Map<Instant, Long> byHour = new HashMap<>();

        /** Counted from the alerts themselves: there is one for many thousands of events. */
        private static Alerts read(JdbcOperations jdbc, String customerId, Instant from, Instant to) {
            Alerts alerts = new Alerts();
            jdbc.query("""
                    SELECT date_trunc('hour', triggered_at, 'UTC') AS hour, count(*) AS n,
                           count(*) FILTER (WHERE delivery IN ('FAILED', 'PARTIAL')) AS undelivered
                    FROM alert_history
                    WHERE customer_id = ? AND triggered_at >= ? AND triggered_at < ?
                    GROUP BY hour""",
                    rs -> {
                        alerts.count += rs.getLong("n");
                        alerts.undelivered += rs.getLong("undelivered");
                        alerts.byHour.put(rs.getTimestamp("hour").toInstant(), rs.getLong("n"));
                    }, customerId, Timestamp.from(EventCounts.windowBound(from)), Timestamp.from(EventCounts.windowBound(to)));
            return alerts;
        }

        private Map<Instant, Long> per(ChronoUnit unit) {
            return byHour.entrySet().stream().collect(Collectors.groupingBy(
                    hour -> hour.getKey().truncatedTo(unit), Collectors.summingLong(Map.Entry::getValue)));
        }
    }

    private static List<Stats.NameCount> ranked(EventCounts.Top top) {
        return top.most().entrySet().stream().map(e -> new Stats.NameCount(e.getKey(), e.getValue())).toList();
    }

    private static long sum(Map<String, Long> counts) {
        return counts.values().stream().mapToLong(Long::longValue).sum();
    }

    /** The start of every UTC hour or day the window touches, oldest first. One that ends at midnight does not touch the next day. */
    static List<Instant> every(ChronoUnit unit, Instant from, Instant to) {
        return Stream.iterate(from.truncatedTo(unit), start -> start.isBefore(to), start -> start.plus(1, unit)).toList();
    }

    /** LOW to CRITICAL always present, in order, so the chart's stack never changes shape. */
    static Map<String, Long> withEveryRisk(Map<String, Long> counts) {
        Map<String, Long> full = new LinkedHashMap<>();
        for (RiskLevel level : RiskLevel.values()) {
            full.put(level.name(), counts.getOrDefault(level.name(), 0L));
        }
        counts.forEach(full::putIfAbsent);
        return full;
    }
}

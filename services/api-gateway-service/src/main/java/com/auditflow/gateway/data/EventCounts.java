package com.auditflow.gateway.data;

import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * How many events there were in a window, by one thing or another, without
 * reading the events.
 *
 * <p>The numbers come from {@code audit_event_counts}, which a trigger
 * keeps in step with the events (see {@code V3__event_counts.sql}). It
 * holds one count per hour, or per day for users and resources. A window
 * rarely starts and ends on the hour, so the part-buckets at its two ends
 * are counted from the events themselves. The answer is therefore exact
 * for any window, and what it costs depends on the length of the window
 * and not on how many events are in it.
 *
 * <p>All days and hours are UTC.
 */
public final class EventCounts {

    /** What events can be counted by. */
    public enum Dimension {
        /** Whose they are. For one customer this is simply how many. */
        CUSTOMER("total", ChronoUnit.HOURS, "(VALUES (e.customer_id))"),
        TYPE("type", ChronoUnit.HOURS, "(VALUES (e.event_type))"),
        RISK("risk", ChronoUnit.HOURS, "(VALUES (coalesce(e.risk_level, 'UNKNOWN')))"),
        ANOMALOUS("anomalous", ChronoUnit.HOURS, "(VALUES (CASE WHEN e.anomalous THEN 'true' END))"),
        /** {@code SOC2:CC6.1}. An event counts once for each control it is evidence for. */
        CONTROL("control", ChronoUnit.HOURS, dimensionsOf("control")),
        /** {@code SOC2:HIGH}. An event counts once for each framework, however many of its controls it touches. */
        FRAMEWORK_RISK("framework_risk", ChronoUnit.HOURS, dimensionsOf("framework_risk")),
        /** {@code SOC2:AUTH_EVENT}, likewise. */
        FRAMEWORK_TYPE("framework_type", ChronoUnit.HOURS, dimensionsOf("framework_type")),
        USER("user", ChronoUnit.DAYS, "(VALUES (e.user_id))"),
        RESOURCE("resource", ChronoUnit.DAYS, "(VALUES (e.resource))");

        private final String stored;
        private final ChronoUnit bucket;
        /**
         * What one event {@code e} counts towards, for the part-buckets. The
         * same as the database's {@code audit_event_dimensions()}, which is
         * only asked where a plain column will not do: it works out every
         * dimension at once and takes seventy times as long.
         */
        private final String ofOneEvent;

        Dimension(String stored, ChronoUnit bucket, String ofOneEvent) {
            this.stored = stored;
            this.bucket = bucket;
            this.ofOneEvent = ofOneEvent;
        }

        private static String dimensionsOf(String stored) {
            return """
                    (SELECT d.value FROM audit_event_dimensions(
                        e.event_type, e.risk_level, e.anomalous, e.controls, e.user_id, e.resource) d
                     WHERE d.dimension = '%s')""".formatted(stored);
        }
    }

    /**
     * @param most     the most frequent values and their counts, most frequent first
     * @param distinct how many different values there were in all
     */
    public record Top(Map<String, Long> most, long distinct) {
    }

    private final NamedParameterJdbcTemplate jdbc;
    private final String customerId;
    private final Instant from;
    private final Instant to;

    private EventCounts(JdbcOperations jdbc, String customerId, Instant from, Instant to) {
        this.jdbc = new NamedParameterJdbcTemplate(jdbc);
        this.customerId = customerId;
        this.from = windowBound(from);
        this.to = windowBound(to);
    }

    /**
     * PostgreSQL timestamps are whole microseconds. For either comparison
     * in [from, to), round the bound up to the first representable instant
     * at or after it. Letting the driver round to nearest changes the set.
     */
    public static Instant windowBound(Instant instant) {
        return ceiling(instant, ChronoUnit.MICROS);
    }

    /** One customer's events in {@code [from, to)}. */
    public static EventCounts of(JdbcOperations jdbc, String customerId, Instant from, Instant to) {
        return new EventCounts(jdbc, customerId, from, to);
    }

    /** Everyone's, for the operators' view. */
    static EventCounts ofEveryCustomer(JdbcOperations jdbc, Instant from, Instant to) {
        return new EventCounts(jdbc, null, from, to);
    }

    public long total() {
        return by(Dimension.CUSTOMER).values().stream().mapToLong(Long::longValue).sum();
    }

    /** Every value that occurred and how often, most frequent first. */
    public Map<String, Long> by(Dimension dimension) {
        Map<String, Long> counts = new LinkedHashMap<>();
        query(dimension, "SELECT value, sum(n) AS n FROM counted GROUP BY value HAVING sum(n) <> 0 ORDER BY 2 DESC, 1",
                Map.of(), rs -> {
                    counts.put(rs.getString("value"), rs.getLong("n"));
                });
        return counts;
    }

    /** As {@link #by}, for a dimension that may have thousands of values. */
    public Top top(Dimension dimension, int limit) {
        Map<String, Long> most = new LinkedHashMap<>();
        long[] distinct = {0};
        query(dimension, """
                SELECT value, sum(n) AS n, count(*) OVER () AS distinct_values
                FROM counted GROUP BY value HAVING sum(n) <> 0 ORDER BY 2 DESC, 1 LIMIT :limit""",
                Map.of("limit", limit), rs -> {
                    most.put(rs.getString("value"), rs.getLong("n"));
                    distinct[0] = rs.getLong("distinct_values");
                });
        return new Top(most, distinct[0]);
    }

    /**
     * {@link #by} for every hour or every day, under the moment it starts.
     * One without events is not in the map.
     */
    public Map<Instant, Map<String, Long>> per(ChronoUnit unit, Dimension dimension) {
        if (unit.compareTo(dimension.bucket) < 0) {
            throw new IllegalArgumentException(dimension + " is not counted per " + unit);
        }
        Map<Instant, Map<String, Long>> counts = new TreeMap<>();
        query(dimension, """
                SELECT date_trunc('%s', bucket, 'UTC') AS starts, value, sum(n) AS n
                FROM counted GROUP BY 1, 2 HAVING sum(n) <> 0""".formatted(name(unit)),
                Map.of(), rs -> {
                    counts.computeIfAbsent(rs.getTimestamp("starts").toInstant(), start -> new LinkedHashMap<>())
                            .put(rs.getString("value"), rs.getLong("n"));
                });
        return counts;
    }

    /** What Postgres calls it. */
    private static String name(ChronoUnit unit) {
        return switch (unit) {
            case HOURS -> "hour";
            case DAYS -> "day";
            default -> throw new IllegalArgumentException("not counted per " + unit);
        };
    }

    /** Seven lists of 24: Monday first, midnight first. */
    public List<List<Long>> byHourOfWeek() {
        List<List<Long>> week = new ArrayList<>();
        for (int day = 0; day < 7; day++) {
            week.add(new ArrayList<>(Collections.nCopies(24, 0L)));
        }
        query(Dimension.CUSTOMER, """
                SELECT extract(isodow FROM bucket AT TIME ZONE 'UTC')::int AS day,
                       extract(hour FROM bucket AT TIME ZONE 'UTC')::int AS hour, sum(n) AS n
                FROM counted GROUP BY 1, 2""",
                Map.of(), rs -> {
                    week.get(rs.getInt("day") - 1).set(rs.getInt("hour"), rs.getLong("n"));
                });
        return week;
    }

    /**
     * {@code counted(bucket, value, n)}: the buckets from the one that
     * starts at or after {@code from} up to the one {@code to} falls in;
     * plus the events before the first of them; minus those from {@code to}
     * to the end of the last.
     */
    private void query(Dimension dimension, String select, Map<String, ?> more, RowCallbackHandler row) {
        if (customerId == null) {
            if (dimension != Dimension.CUSTOMER) {
                throw new IllegalArgumentException("only customer totals are available to operators");
            }
            Map<String, Object> parameters = new HashMap<>(more);
            parameters.put("from", Timestamp.from(from));
            parameters.put("to", Timestamp.from(to));
            jdbc.query("WITH counted AS (SELECT * FROM operator_event_totals(:from, :to)) " + select, parameters, row);
            return;
        }
        String whose = "customer_id = :customer AND ";
        String events = """
                SELECT date_trunc('%s', e.occurred_at, 'UTC'), v.value, %%s
                FROM audit_events e CROSS JOIN LATERAL %s AS v (value)
                WHERE %s v.value IS NOT NULL AND e.occurred_at >= %%s AND e.occurred_at < %%s"""
                .formatted(name(dimension.bucket), dimension.ofOneEvent,
                        whose.replace("customer_id", "e.customer_id"));
        String counted = """
                WITH counted (bucket, value, n) AS (
                    SELECT bucket, %s, n FROM audit_event_counts
                    WHERE %s dimension = '%s' AND bucket >= :firstWhole AND bucket < :end
                    UNION ALL %s
                    UNION ALL %s
                )
                """.formatted(dimension == Dimension.CUSTOMER ? "customer_id" : "value", whose, dimension.stored,
                events.formatted("1", ":from", ":firstWhole"), events.formatted("-1", ":to", ":end"));

        Map<String, Object> parameters = new HashMap<>(more);
        parameters.put("customer", customerId);
        parameters.put("from", Timestamp.from(from));
        parameters.put("firstWhole", Timestamp.from(ceiling(from, dimension.bucket)));
        parameters.put("to", Timestamp.from(to));
        parameters.put("end", Timestamp.from(ceiling(to, dimension.bucket)));
        jdbc.query(counted + select, parameters, row);
    }

    private static Instant ceiling(Instant instant, ChronoUnit bucket) {
        Instant floor = instant.truncatedTo(bucket);
        return floor.equals(instant) ? instant : floor.plus(1, bucket);
    }
}

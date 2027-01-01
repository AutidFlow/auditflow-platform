package com.auditflow.gateway.data;

import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.data.EventCounts.Dimension;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The counts must be what you get by counting. A few hundred events are
 * kept here in a list and written to the database, some are purged again,
 * and for many windows every number is worked out both ways.
 */
class EventCountsTest extends DatabaseTest {

    private static final Instant START = Instant.parse("2026-09-01T00:00:00Z");
    private static final int DAYS = 9;

    private record Sent(String id, String customer, Instant at, String type, String risk, boolean anomalous,
                        String user, String resource, String controls) {
    }

    @Autowired
    private TenantJdbc tenant;

    /** The seed is fixed: a failure can be looked into. */
    private final Random random = new Random(20260901);

    @Test
    void everyNumberIsWhatCountingTheEventsGives() {
        List<Sent> events = new ArrayList<>();
        for (int i = 0; i < 700; i++) {
            events.add(any(i));
        }
        events.forEach(e -> event(e.id, e.customer, e.at, "event_type", e.type, "risk_level", e.risk, "anomalous", e.anomalous,
                "user_id", e.user, "resource", e.resource, "controls", e.controls));
        // retention, and the same event arriving twice
        jdbc.update("DELETE FROM audit_events WHERE event_id LIKE '%7'");
        events.removeIf(e -> e.id.endsWith("7"));
        jdbc.update("INSERT INTO audit_events SELECT * FROM audit_events ON CONFLICT DO NOTHING");

        for (int i = 0; i < 60; i++) {
            Instant from = i == 0 ? START : anyInstant();
            Instant to = i == 0 ? START.plus(Duration.ofDays(DAYS))
                    // from a fraction of an hour to several days
                    : from.plus(Duration.ofMillis(1 + (long) (random.nextDouble() * Duration.ofDays(i % 3 == 0 ? 6 : 1).toMillis() / (1 + i % 7 * 8))));
            compare("acme", events, from, to);
        }
        compare("nobody", events, START, START.plus(Duration.ofDays(DAYS)));
        compareEveryone(events, START.plusSeconds(1000), START.plus(Duration.ofDays(5)).minusSeconds(1));
    }

    private void compare(String customer, List<Sent> events, Instant from, Instant to) {
        List<Sent> in = events.stream().filter(e -> e.customer.equals(customer)).filter(within(from, to)).toList();
        tenant.read(customer, scope -> {
            EventCounts counts = EventCounts.of(scope, customer, from, to);
            String window = from + " to " + to;
            assertThat(counts.total()).as(window).isEqualTo(in.size());
            for (Dimension dimension : Dimension.values()) {
                Map<String, Long> expected = count(in, dimension);
                assertThat(counts.by(dimension)).as("%s, %s", dimension, window).isEqualTo(expected);
                assertThat(List.copyOf(counts.by(dimension).values())).as("most frequent first").isSortedAccordingTo(Collections.reverseOrder());

                EventCounts.Top top = counts.top(dimension, 3);
                assertThat(top.distinct()).as("%s, %s", dimension, window).isEqualTo(expected.size());
                assertThat(top.most().values()).containsExactlyElementsOf(
                        expected.values().stream().sorted(Collections.reverseOrder()).limit(3).toList());
                assertThat(counts.per(ChronoUnit.DAYS, dimension)).as("%s per day, %s", dimension, window)
                        .isEqualTo(per(ChronoUnit.DAYS, in, dimension));
                if (dimension == Dimension.USER || dimension == Dimension.RESOURCE) {
                    assertThatThrownBy(() -> counts.per(ChronoUnit.HOURS, dimension)).hasMessageContaining("not counted per Hours");
                } else {
                    assertThat(counts.per(ChronoUnit.HOURS, dimension)).as("%s per hour, %s", dimension, window)
                            .isEqualTo(per(ChronoUnit.HOURS, in, dimension));
                }
            }
            assertThat(counts.byHourOfWeek()).as(window).isEqualTo(byHourOfWeek(in));
            return null;
        });
    }

    private void compareEveryone(List<Sent> events, Instant from, Instant to) {
        EventCounts counts = EventCounts.ofEveryCustomer(jdbc, from, to);
        assertThat(counts.by(Dimension.CUSTOMER)).isEqualTo(events.stream().filter(within(from, to))
                .collect(Collectors.groupingBy(Sent::customer, Collectors.counting()))).hasSize(3);
    }

    private static Predicate<Sent> within(Instant from, Instant to) {
        return e -> !e.at.isBefore(from) && e.at.isBefore(to);
    }

    private static Map<Instant, Map<String, Long>> per(ChronoUnit unit, List<Sent> events, Dimension dimension) {
        return events.stream().collect(Collectors.groupingBy(e -> e.at.truncatedTo(unit)))
                .entrySet().stream().filter(bucket -> !count(bucket.getValue(), dimension).isEmpty())
                .collect(Collectors.toMap(Map.Entry::getKey, bucket -> count(bucket.getValue(), dimension)));
    }

    private static Map<String, Long> count(List<Sent> events, Dimension dimension) {
        Function<Sent, Stream<String>> values = switch (dimension) {
            case CUSTOMER -> e -> Stream.of(e.customer);
            case TYPE -> e -> Stream.of(e.type);
            case RISK -> e -> Stream.of(risk(e));
            case ANOMALOUS -> e -> e.anomalous ? Stream.of("true") : Stream.empty();
            case CONTROL -> e -> controls(e);
            case FRAMEWORK_RISK -> e -> controls(e).map(c -> c.split(":")[0] + ":" + risk(e)).distinct();
            case FRAMEWORK_TYPE -> e -> controls(e).map(c -> c.split(":")[0] + ":" + e.type).distinct();
            case USER -> e -> Stream.ofNullable(e.user);
            case RESOURCE -> e -> Stream.ofNullable(e.resource);
        };
        return new HashMap<>(events.stream().flatMap(values).collect(Collectors.groupingBy(v -> v, Collectors.counting())));
    }

    private static String risk(Sent e) {
        return e.risk == null ? "UNKNOWN" : e.risk;
    }

    private static Stream<String> controls(Sent e) {
        return e.controls == null ? Stream.empty() : Arrays.stream(e.controls.split(","));
    }

    private static List<List<Long>> byHourOfWeek(List<Sent> events) {
        List<List<Long>> week = new ArrayList<>();
        for (int day = 1; day <= 7; day++) {
            for (int hour = 0; hour < 24; hour++) {
                if (hour == 0) {
                    week.add(new ArrayList<>());
                }
                int d = day;
                int h = hour;
                week.get(day - 1).add(events.stream().map(e -> e.at.atZone(ZoneOffset.UTC))
                        .filter(at -> at.get(ChronoField.DAY_OF_WEEK) == d && at.getHour() == h).count());
            }
        }
        return week;
    }

    private Sent any(int i) {
        return new Sent("evt-" + i, one("acme", "acme", "acme", "globex", "initech"),
                // many exactly on the hour, where off-by-one mistakes live
                i % 5 == 0 ? anyInstant().truncatedTo(ChronoUnit.HOURS) : anyInstant(),
                one("AUTH_EVENT", "DATA_EXPORT", "API_CALL"), one("LOW", "MEDIUM", "HIGH", "CRITICAL", null), random.nextInt(4) == 0,
                one("ada", "boris", "chen", null), one("customers", "invoices", null),
                one("SOC2:CC6.1", "SOC2:CC6.1,SOC2:CC7.2", "HIPAA:164.312(d),SOC2:CC6.1", "GDPR:Art-30", null));
    }

    private Instant anyInstant() {
        return START.plus(random.nextLong(Duration.ofDays(DAYS).toMillis() * 1000), ChronoUnit.MICROS);
    }

    private String one(String... choices) {
        return choices[random.nextInt(choices.length)];
    }
}

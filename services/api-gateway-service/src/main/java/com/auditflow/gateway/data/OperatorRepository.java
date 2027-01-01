package com.auditflow.gateway.data;

import com.auditflow.gateway.api.OperatorCustomer;
import com.auditflow.gateway.api.PlatformStats;
import com.auditflow.gateway.api.Stats;
import com.auditflow.gateway.data.EventCounts.Dimension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The platform operators' view across every customer: how much there is
 * and whether it is arriving, never what is in it. The one place in the
 * gateway that reads outside a customer's scope, reachable only through
 * {@code /api/v1/operator/**}, which takes the operator role.
 */
@Repository
public class OperatorRepository {

    private final JdbcTemplate service;
    private final TransactionTemplate snapshot;

    public OperatorRepository(JdbcTemplate service, PlatformTransactionManager transactions) {
        this.service = service;
        this.snapshot = new TransactionTemplate(transactions);
        this.snapshot.setReadOnly(true);
        this.snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    }

    /**
     * Every customer anything mentions, busiest first. One that was never
     * registered in {@code customers} still shows up, without a name, the
     * moment a source sends an event for it.
     *
     * <p>The customers that have ever sent one are found by asking the
     * primary key for the next id after the last, once per customer.
     * Postgres would otherwise read every event to list them.
     */
    public List<OperatorCustomer> customers(Instant now) {
        return snapshot.execute(status -> {
            Map<String, Long> day = EventCounts.ofEveryCustomer(service, now.minus(Duration.ofDays(1)), now)
                    .by(Dimension.CUSTOMER);
            Map<String, Long> week = EventCounts.ofEveryCustomer(service, now.minus(Duration.ofDays(7)), now)
                    .by(Dimension.CUSTOMER);
            List<OperatorCustomer> customers = service.query("SELECT * FROM operator_directory(?)",
                    (rs, i) -> {
                        String id = rs.getString("customer_id");
                        Timestamp lastEventAt = rs.getTimestamp("last_event_at");
                        return new OperatorCustomer(id, rs.getString("name"),
                                day.getOrDefault(id, 0L), week.getOrDefault(id, 0L),
                                rs.getLong("alerts_7d"), rs.getLong("rules"),
                                lastEventAt == null ? null : lastEventAt.toInstant());
                    }, Timestamp.from(EventCounts.windowBound(now.minus(Duration.ofDays(7)))));
            customers.sort(Comparator.comparingLong(OperatorCustomer::events7d).reversed()
                    .thenComparing(OperatorCustomer::customerId));
            return customers;
        });
    }

    public PlatformStats stats(Instant from, Instant to) {
        return snapshot.execute(status -> {
            Map<String, String> names = new HashMap<>();
            service.query("SELECT * FROM operator_names()", rs -> {
                names.put(rs.getString("customer_id"), rs.getString("name"));
            });

            EventCounts events = EventCounts.ofEveryCustomer(service, from, to);
            Map<Instant, Map<String, Long>> eventsByDay = events.per(ChronoUnit.DAYS, Dimension.CUSTOMER);
            Map<String, Long> eventsByCustomer = events.by(Dimension.CUSTOMER);

            Map<Instant, Long> alertsByDay = new HashMap<>();
            Map<String, Long> alertsByCustomer = new HashMap<>();
            service.query("SELECT * FROM operator_alert_totals(?, ?)",
                    rs -> {
                        long n = rs.getLong("n");
                        alertsByDay.merge(rs.getTimestamp("day").toInstant(), n, Long::sum);
                        alertsByCustomer.merge(rs.getString("customer_id"), n, Long::sum);
                    }, Timestamp.from(EventCounts.windowBound(from)), Timestamp.from(EventCounts.windowBound(to)));

            List<PlatformStats.DayBucket> perDay = new ArrayList<>();
            for (Instant day : StatsRepository.every(ChronoUnit.DAYS, from, to)) {
                Map<String, Long> byCustomer = eventsByDay.getOrDefault(day, Map.of());
                perDay.add(new PlatformStats.DayBucket(LocalDate.ofInstant(day, ZoneOffset.UTC), sum(byCustomer),
                        alertsByDay.getOrDefault(day, 0L), byCustomer));
            }
            // by() is busiest first, and so is everything made from it
            List<PlatformStats.CustomerCount> ranked = eventsByCustomer.entrySet().stream()
                    .map(e -> new PlatformStats.CustomerCount(e.getKey(), names.get(e.getKey()), e.getValue(),
                            alertsByCustomer.getOrDefault(e.getKey(), 0L)))
                    .toList();
            Map<String, String> legend = new LinkedHashMap<>();
            eventsByCustomer.keySet().forEach(id -> legend.put(id, names.get(id)));
            return new PlatformStats(new Stats.Window(from, to),
                    new PlatformStats.Totals(sum(eventsByCustomer), sum(alertsByCustomer), eventsByCustomer.size()),
                    perDay, ranked, legend);
        });
    }

    private static long sum(Map<String, Long> counts) {
        return counts.values().stream().mapToLong(Long::longValue).sum();
    }
}

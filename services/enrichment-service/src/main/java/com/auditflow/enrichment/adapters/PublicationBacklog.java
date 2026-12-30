package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaRetries;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * What is stored and waits for publication, and how much more may be.
 *
 * <p>All copies store into the same table, so each asks the database.
 * One customer gets at most {@code perCustomer} events, and never more than there would be
 * left for one more customer. So the last places are for those who have nothing waiting yet.
 * Whoever has more than that anyway takes no more than this share of the total.
 *
 * <p>A customer with a batch that failed its check is another matter. Nothing of it can be published
 * until somebody repairs the evidence, and its partition is shared. Its events do not
 * count, and it can go on to {@code batchesAfterFailedCheck}, also while it catches up later.
 * That lasts until its backlog is within the limits again, because more is stored meanwhile. Only
 * this is remembered here. Without it, a copy that starts later applies the limits earlier.
 */
@Component
class PublicationBacklog {

    private static final Logger log = LoggerFactory.getLogger(PublicationBacklog.class);

    /** @param events 0 for a customer with a failed batch or catching up after it, because they do not count */
    record Waiting(int batches, long events, Duration oldest, boolean failed) {
        private static final Waiting NOTHING = new Waiting(0, 0, Duration.ZERO, false);
    }

    /** At one time, for all customers that have something waiting. */
    final class Snapshot {
        private final Map<String, Waiting> customers;
        private long total;

        private Snapshot(Map<String, Waiting> customers) {
            this.customers = customers;
            this.total = customers.values().stream().mapToLong(waiting -> Math.min(perCustomer, waiting.events())).sum();
        }

        /** Counts one more event, if there is room for it. */
        boolean admit(String customer) {
            if (room(customer) < 1) {
                return false;
            }
            Waiting now = customers.getOrDefault(customer, Waiting.NOTHING);
            if (!now.failed()) {
                customers.put(customer, new Waiting(now.batches(), now.events() + 1, now.oldest(), false));
                total++;
            }
            return true;
        }

        /** Whether it is worth reading on. A place or two would make a batch, and an evidence object, for each. */
        boolean hasRoomAgain(String customer) {
            return room(customer) >= (customers.getOrDefault(customer, Waiting.NOTHING).failed() ? 1 : Math.max(1, perCustomer / 20));
        }

        private long room(String customer) {
            Waiting now = customers.getOrDefault(customer, Waiting.NOTHING);
            if (now.failed()) {
                return batchesAfterFailedCheck - now.batches();
            }
            return now.oldest().compareTo(maxAge) >= 0 ? 0 : Math.min(perCustomer, inTotal - total) - now.events();
        }
    }

    private record Report(double events, double oldest, double unverified) {
    }

    private final JdbcTemplate jdbc;
    private final long perCustomer;
    private final long inTotal;
    private final Duration maxAge;
    private final int batchesAfterFailedCheck;
    private final Set<String> catchingUp = ConcurrentHashMap.newKeySet();
    private volatile Report report = new Report(Double.NaN, Double.NaN, Double.NaN);

    PublicationBacklog(JdbcTemplate jdbc, MeterRegistry registry,
                       @Value("${audit.enrichment.publication.max-waiting-per-customer:20000}") long perCustomer,
                       @Value("${audit.enrichment.publication.max-waiting:100000}") long inTotal,
                       @Value("${audit.enrichment.publication.max-age:15s}") Duration maxAge,
                       @Value("${audit.enrichment.publication.max-batches-after-failed-check:10000}") int batchesAfterFailedCheck) {
        if (perCustomer < 1 || inTotal < 2 * perCustomer || maxAge.toMillis() < 1000 || batchesAfterFailedCheck < 1) {
            throw new IllegalArgumentException("audit.enrichment.publication: the total must be at least twice the events of one"
                    + " customer, the age at least a second, and nothing may be zero");
        }
        this.jdbc = jdbc;
        this.perCustomer = perCustomer;
        this.inTotal = inTotal;
        this.maxAge = maxAge;
        this.batchesAfterFailedCheck = batchesAfterFailedCheck;
        Gauge.builder("auditflow.enrichment.publication.waiting", () -> report.events())
                .description("Stored events that wait for publication, without those of customers with a batch that failed its check until they caught up")
                .register(registry);
        Gauge.builder("auditflow.enrichment.publication.oldest", () -> report.oldest())
                .description("Seconds that the oldest of them has waited").baseUnit("seconds")
                .register(registry);
        Gauge.builder("auditflow.enrichment.publication.unverified", () -> report.unverified())
                .description("Batches that wait because their stored evidence did not match")
                .register(registry);
    }

    Snapshot now() {
        Map<String, Waiting> customers = new HashMap<>();
        jdbc.query("""
                WITH failed AS MATERIALIZED (
                    SELECT DISTINCT f.customer_id FROM event_publications f
                     WHERE f.refused_at IS NOT NULL
                       AND (f.acknowledged_at IS NULL
                            -- Repaired, but what came meanwhile still waits
                            OR f.acknowledged_at > (SELECT w.created_at FROM event_publications w
                                                     WHERE w.customer_id = f.customer_id AND w.acknowledged_at IS NULL
                                                     ORDER BY w.id LIMIT 1))
                )
                SELECT p.customer_id, count(*), coalesce(sum(cardinality(p.event_ids)), 0),
                       extract(epoch FROM clock_timestamp() - min(p.created_at)), false
                  FROM event_publications p
                 WHERE p.acknowledged_at IS NULL AND p.customer_id NOT IN (SELECT customer_id FROM failed)
                 GROUP BY p.customer_id
                UNION ALL
                SELECT f.customer_id, (SELECT count(*) FROM event_publications p
                                        WHERE p.customer_id = f.customer_id AND p.acknowledged_at IS NULL), 0, 0, true
                  FROM failed f
                """, row -> {
            String customer = row.getString(1);
            Waiting waiting = new Waiting(row.getInt(2), row.getLong(3),
                    Duration.ofMillis((long) (row.getDouble(4) * 1000)), row.getBoolean(5));
            if (waiting.failed()) {
                catchingUp.add(customer);
            } else if (waiting.events() <= perCustomer && waiting.oldest().compareTo(maxAge) < 0) {
                catchingUp.remove(customer);
            } else if (catchingUp.contains(customer)) {
                waiting = new Waiting(waiting.batches(), 0, Duration.ZERO, true);
            }
            customers.put(customer, waiting);
        });
        catchingUp.retainAll(customers.keySet());
        return new Snapshot(customers);
    }

    @Scheduled(fixedDelayString = "${audit.enrichment.publication.report-interval:15s}")
    void report() {
        try {
            Snapshot now = now();
            report = new Report(now.customers.values().stream().mapToLong(Waiting::events).sum(),
                    now.customers.values().stream().mapToLong(waiting -> waiting.oldest().toMillis()).max().orElse(0) / 1000.0,
                    jdbc.queryForObject("SELECT count(*) FROM event_publications WHERE refused_at IS NOT NULL AND acknowledged_at IS NULL",
                            Integer.class));
        } catch (RuntimeException e) {
            // No figure is better than an old one
            report = new Report(Double.NaN, Double.NaN, Double.NaN);
            log.warn("Publication backlog not known: {}", KafkaRetries.cause(e));
        }
    }
}

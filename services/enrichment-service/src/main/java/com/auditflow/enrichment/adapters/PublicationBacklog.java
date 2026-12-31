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
import java.util.Collection;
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
 * until somebody repairs the evidence, and its partition is shared. So such customers take no room from
 * the others. They have much higher limits of their own, for their events and batches, but none for the age,
 * and share them in the same way. This also holds while one catches up later, until its backlog
 * is within the usual limits again, because more is stored meanwhile. Only
 * this is remembered here. Without it, a copy that starts later applies the limits earlier.
 */
@Component
class PublicationBacklog {

    private static final Logger log = LoggerFactory.getLogger(PublicationBacklog.class);

    /** @param failed whether a batch of the customer failed its check, or it still catches up after that */
    record Waiting(int batches, long events, Duration oldest, boolean failed) {
        private static final Waiting NOTHING = new Waiting(0, 0, Duration.ZERO, false);
    }

    /** How many events may wait. */
    private record Limits(long perCustomer, long inTotal) {
        /** The last places are for those who have nothing waiting yet. */
        long room(long events, long total) {
            return Math.min(perCustomer, inTotal - total) - events;
        }
    }

    /** At one time, for all customers that have something waiting. */
    final class Snapshot {
        private final Map<String, Waiting> customers;
        private long total;
        private long totalFailed;

        private Snapshot(Map<String, Waiting> customers) {
            this.customers = customers;
            customers.values().forEach(waiting -> count(waiting.failed(), Math.min(limits(waiting).perCustomer(), waiting.events())));
        }

        private void count(boolean failed, long events) {
            if (failed) {
                totalFailed += events;
            } else {
                total += events;
            }
        }

        /** Counts one more event, if there is room for it. */
        boolean admit(String customer) {
            if (room(customer) < 1) {
                return false;
            }
            Waiting now = customers.getOrDefault(customer, Waiting.NOTHING);
            customers.put(customer, new Waiting(now.batches(), now.events() + 1, now.oldest(), now.failed()));
            count(now.failed(), 1);
            return true;
        }

        /** Whether it is worth reading on. A place or two would make a batch, and an evidence object, for each. */
        boolean hasRoomAgain(String customer) {
            return room(customer) >= Math.max(1, usual.perCustomer() / 20);
        }

        private long room(String customer) {
            Waiting now = customers.getOrDefault(customer, Waiting.NOTHING);
            if (now.failed() ? now.batches() >= batchesAfterFailedCheck : now.oldest().compareTo(maxAge) >= 0) {
                return 0;
            }
            return limits(now).room(now.events(), now.failed() ? totalFailed : total);
        }
    }

    private Limits limits(Waiting waiting) {
        return waiting.failed() ? afterFailedCheck : usual;
    }

    private record Report(double events, double oldest, double blocked, double oldestBlocked, double unverified) {
        private static final Report UNKNOWN = new Report(Double.NaN, Double.NaN, Double.NaN, Double.NaN, Double.NaN);
    }

    private final JdbcTemplate jdbc;
    private final Limits usual;
    private final Limits afterFailedCheck;
    private final Duration maxAge;
    private final int batchesAfterFailedCheck;
    private final Set<String> catchingUp = ConcurrentHashMap.newKeySet();
    private volatile Report report = Report.UNKNOWN;

    PublicationBacklog(JdbcTemplate jdbc, MeterRegistry registry,
                       @Value("${audit.enrichment.publication.max-waiting-per-customer:20000}") long perCustomer,
                       @Value("${audit.enrichment.publication.max-waiting:100000}") long inTotal,
                       @Value("${audit.enrichment.publication.max-age:15s}") Duration maxAge,
                       @Value("${audit.enrichment.publication.max-batches-after-failed-check:10000}") int batchesAfterFailedCheck,
                       @Value("${audit.enrichment.publication.max-waiting-per-customer-after-failed-check:5000000}") long perCustomerAfterFailedCheck,
                       @Value("${audit.enrichment.publication.max-waiting-after-failed-check:10000000}") long inTotalAfterFailedCheck) {
        if (perCustomer < 1 || inTotal < 2 * perCustomer || maxAge.toMillis() < 1000 || batchesAfterFailedCheck < 1
                || perCustomerAfterFailedCheck < perCustomer || inTotalAfterFailedCheck < 2 * perCustomerAfterFailedCheck) {
            throw new IllegalArgumentException("audit.enrichment.publication: each total must be at least twice the events of one"
                    + " customer, those after a failed check at least the usual ones, the age at least a second, and nothing may be zero");
        }
        this.jdbc = jdbc;
        this.usual = new Limits(perCustomer, inTotal);
        this.afterFailedCheck = new Limits(perCustomerAfterFailedCheck, inTotalAfterFailedCheck);
        this.maxAge = maxAge;
        this.batchesAfterFailedCheck = batchesAfterFailedCheck;
        Gauge.builder("auditflow.enrichment.publication.waiting", () -> report.events())
                .description("Stored events that wait for publication, without those of customers with a batch that failed its check until they caught up")
                .register(registry);
        Gauge.builder("auditflow.enrichment.publication.oldest", () -> report.oldest())
                .description("Seconds that the oldest of them has waited").baseUnit("seconds")
                .register(registry);
        Gauge.builder("auditflow.enrichment.publication.blocked", () -> report.blocked())
                .description("Stored events of customers with a batch that failed its check, until they caught up")
                .register(registry);
        Gauge.builder("auditflow.enrichment.publication.blocked.oldest", () -> report.oldestBlocked())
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
                SELECT p.customer_id, count(*), sum(coalesce(p.event_count, cardinality(p.event_ids))),
                       extract(epoch FROM clock_timestamp() - min(p.created_at)),
                       p.customer_id IN (SELECT customer_id FROM failed)
                  FROM event_publications p
                 WHERE p.acknowledged_at IS NULL
                 GROUP BY p.customer_id
                """, row -> {
            String customer = row.getString(1);
            Waiting waiting = new Waiting(row.getInt(2), row.getLong(3),
                    Duration.ofMillis((long) (row.getDouble(4) * 1000)), row.getBoolean(5));
            if (waiting.failed()) {
                catchingUp.add(customer);
            } else if (waiting.events() <= usual.perCustomer() && waiting.oldest().compareTo(maxAge) < 0) {
                catchingUp.remove(customer);
            } else if (catchingUp.contains(customer)) {
                waiting = new Waiting(waiting.batches(), waiting.events(), waiting.oldest(), true);
            }
            customers.put(customer, waiting);
        });
        catchingUp.retainAll(customers.keySet());
        return new Snapshot(customers);
    }

    @Scheduled(fixedDelayString = "${audit.enrichment.publication.report-interval:15s}")
    void report() {
        try {
            Collection<Waiting> now = now().customers.values();
            report = new Report(events(now, false), oldest(now, false), events(now, true), oldest(now, true),
                    jdbc.queryForObject("SELECT count(*) FROM event_publications WHERE refused_at IS NOT NULL AND acknowledged_at IS NULL",
                            Integer.class));
        } catch (RuntimeException e) {
            // No figure is better than an old one
            report = Report.UNKNOWN;
            log.warn("Publication backlog not known: {}", KafkaRetries.cause(e));
        }
    }

    private static long events(Collection<Waiting> all, boolean failed) {
        return all.stream().filter(waiting -> waiting.failed() == failed).mapToLong(Waiting::events).sum();
    }

    private static double oldest(Collection<Waiting> all, boolean failed) {
        return all.stream().filter(waiting -> waiting.failed() == failed).mapToLong(waiting -> waiting.oldest().toMillis()).max().orElse(0) / 1000.0;
    }
}

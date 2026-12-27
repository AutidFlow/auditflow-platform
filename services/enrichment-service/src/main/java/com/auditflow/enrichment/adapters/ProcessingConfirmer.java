package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaRetries;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.util.Map;

/**
 * Publishes the time through which everything intake accepted is stored or
 * set aside.
 *
 * <p>The order proves it. First the database's clock, then the end of every
 * partition: whatever was acknowledged by that time is below those ends.
 * Once storage has reached all of them, that time is confirmed. Under
 * steady load storage never catches up with the newest end, so one snapshot
 * is kept until it is reached. The time is for operators and in no report,
 * because it moves with everybody's traffic.
 *
 * <p>It also empties the ledger of accepted events behind storage. No
 * report waits for that.
 *
 * <p>Every replica does both. The database never lets the time go back.
 */
@Component
class ProcessingConfirmer {

    private static final Logger log = LoggerFactory.getLogger(ProcessingConfirmer.class);
    private static final int SWEEP = 500;

    private record Snapshot(Timestamp taken, RawTopic.Ends ends) {
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final ProcessingProgress progress;
    private final RawTopic topic;
    private final Counter disputed;
    private Snapshot pending;

    ProcessingConfirmer(JdbcTemplate jdbc, ProcessingProgress progress, RawTopic topic, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        this.progress = progress;
        this.topic = topic;
        this.disputed = Counter.builder("auditflow.enrichment.disputed")
                .description("Accepted batches that claim a record of another customer. Neither is believed")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${audit.enrichment.confirm-interval:5s}")
    synchronized void confirm() {
        try {
            if (pending == null) {
                Timestamp now = jdbc.queryForObject("SELECT clock_timestamp()", Timestamp.class);
                pending = new Snapshot(now, topic.ends());
            }
            // Asked after the ends. If it is the same topic now, they were its ends.
            String topicId = topic.id();
            // In one transaction, so on one database. A restored one could not vouch for the other's progress.
            if (Boolean.TRUE.equals(transaction.execute(status -> confirmed(pending, topicId)))) {
                pending = null;
            }
        } catch (RuntimeException e) {
            pending = null;
            log.warn("Processing not confirmed: {}", e instanceof KafkaRetries.Held ? e.getMessage() : KafkaRetries.cause(e));
        }
    }

    /** In small transactions, because intake writes there and reports read there. */
    @Scheduled(fixedDelayString = "${audit.enrichment.confirm-interval:5s}")
    void sweep() {
        try {
            int swept;
            do {
                Map<String, Object> batches = jdbc.queryForMap("SELECT settled, contested FROM settle_accepted_batches(?)", SWEEP);
                int contested = (int) batches.get("contested");
                if (contested > 0) {
                    disputed.increment(contested);
                    log.error("{} accepted batches claim a set-aside record that is or may be another customer's", contested);
                }
                swept = (int) batches.get("settled") + contested;
            } while (swept == SWEEP);
        } catch (RuntimeException e) {
            log.warn("Accepted batches not settled: {}", KafkaRetries.cause(e));
        }
    }

    private boolean confirmed(Snapshot snapshot, String topicId) {
        Map<Integer, Long> stored = progress.stored(topicId);
        Map<Integer, Long> ends = snapshot.ends().offsets();
        if (!topicId.equals(snapshot.ends().topicId())) {
            throw new KafkaRetries.Held("The topic was replaced meanwhile");
        }
        if (isAhead(stored, ends) && isAhead(stored, topic.ends().offsets())) {
            throw new KafkaRetries.Held("Storage is beyond the end of " + topic.name());
        }
        if (isAhead(ends, stored)) {
            return false;
        }
        jdbc.queryForObject("SELECT confirm_processing(?)", Timestamp.class, snapshot.taken());
        return true;
    }

    /** Whether any partition is further in the first than in the second. One that is absent is at the start. */
    private static boolean isAhead(Map<Integer, Long> first, Map<Integer, Long> second) {
        return first.entrySet().stream().anyMatch(entry -> entry.getValue() > second.getOrDefault(entry.getKey(), 0L));
    }
}

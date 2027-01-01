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
 * <p>Each time it also has every position compared with the broker's log.
 * Reports wait for that: an accepted event is pending until it is stored
 * and this has found the log intact since.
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
                .description("Accepted batches that claim a position that another one claims too, or a damaged record that may be another's")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${audit.enrichment.confirm-interval:1s}")
    synchronized void confirm() {
        try {
            Timestamp now = jdbc.queryForObject("SELECT clock_timestamp()", Timestamp.class);
            RawTopic.Ends ends = progress.verify(now);
            if (pending == null) {
                pending = new Snapshot(now, ends);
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
    @Scheduled(fixedDelayString = "${audit.enrichment.confirm-interval:1s}")
    void sweep() {
        try {
            int swept;
            do {
                Map<String, Object> batches = jdbc.queryForMap("SELECT settled, contested FROM settle_accepted_batches(?)", SWEEP);
                int contested = (int) batches.get("contested");
                if (contested > 0) {
                    disputed.increment(contested);
                    log.error("{} accepted batches claim a position that another one claims too, or a damaged record that may be another's", contested);
                }
                swept = (int) batches.get("settled") + contested;
            } while (swept == SWEEP);
        } catch (RuntimeException e) {
            log.warn("Accepted batches not settled: {}", KafkaRetries.cause(e));
        }
    }

    private boolean confirmed(Snapshot snapshot, String topicId) {
        Map<Integer, RawTopic.Position> stored = progress.stored(topicId);
        if (!topicId.equals(snapshot.ends().topicId())) {
            throw new KafkaRetries.Held("The topic was replaced meanwhile");
        }
        // A partition without a position is at the start
        if (snapshot.ends().offsets().entrySet().stream().anyMatch(end -> end.getValue()
                > (stored.containsKey(end.getKey()) ? stored.get(end.getKey()).next() : 0))) {
            return false;
        }
        jdbc.queryForObject("SELECT confirm_processing(?)", Timestamp.class, snapshot.taken());
        return true;
    }
}

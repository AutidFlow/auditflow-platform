package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Publishes the time through which everything intake accepted is stored or
 * set aside.
 *
 * <p>The order proves it. First the database's clock, then the end of every
 * partition: whatever was acknowledged by that time is below those ends.
 * Once storage has reached all of them, that time is confirmed. Under
 * steady load storage never catches up with the newest end, so one snapshot
 * is kept until it is reached.
 *
 * <p>Every replica does this. The database never lets the time go back.
 */
@Component
class ProcessingConfirmer {

    private static final Logger log = LoggerFactory.getLogger(ProcessingConfirmer.class);
    private static final long TIMEOUT_SECONDS = 5;

    private record Snapshot(Timestamp taken, Map<Integer, Long> ends) {
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final ProcessingProgress progress;
    private final KafkaConnection kafka;
    private final String topic;
    private Admin admin;
    private Snapshot pending;

    ProcessingConfirmer(JdbcTemplate jdbc, ProcessingProgress progress, KafkaConnection kafka,
                        @Value("${audit.ingestion.topic}") String topic) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        this.progress = progress;
        this.kafka = kafka;
        this.topic = topic;
    }

    @Scheduled(fixedDelayString = "${audit.enrichment.confirm-interval:5s}")
    synchronized void confirm() {
        try {
            if (pending == null) {
                Timestamp now = jdbc.queryForObject("SELECT clock_timestamp()", Timestamp.class);
                pending = new Snapshot(now, ends());
            }
            // In one transaction, so on one database. A restored one could not vouch for the other's progress.
            if (Boolean.TRUE.equals(transaction.execute(status -> confirmed(pending)))) {
                pending = null;
            }
        } catch (RuntimeException e) {
            pending = null;
            close();
            log.warn("Processing not confirmed: {}", e instanceof KafkaRetries.Held ? e.getMessage() : KafkaRetries.cause(e));
        }
    }

    private boolean confirmed(Snapshot snapshot) {
        Map<Integer, Long> stored = progress.stored();
        if (isAhead(stored, snapshot.ends()) && isAhead(stored, ends())) {
            throw new KafkaRetries.Held("Storage is beyond the end of " + topic);
        }
        if (isAhead(snapshot.ends(), stored)) {
            return false;
        }
        jdbc.queryForObject("SELECT confirm_processing(?)", Timestamp.class, snapshot.taken());
        return true;
    }

    /** Whether any partition is further in the first than in the second. One that is absent is at the start. */
    private static boolean isAhead(Map<Integer, Long> first, Map<Integer, Long> second) {
        return first.entrySet().stream().anyMatch(entry -> entry.getValue() > second.getOrDefault(entry.getKey(), 0L));
    }

    private Map<Integer, Long> ends() {
        try {
            if (admin == null) {
                admin = Admin.create(kafka.adminProperties());
            }
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
            admin.describeTopics(List.of(topic)).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).get(topic).partitions()
                    .forEach(partition -> latest.put(new TopicPartition(topic, partition.partition()), OffsetSpec.latest()));
            Map<Integer, Long> ends = new HashMap<>();
            admin.listOffsets(latest).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .forEach((partition, end) -> ends.put(partition.partition(), end.offset()));
            return ends;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading the end of the topic", e);
        } catch (Exception e) {
            throw new IllegalStateException("End of the topic unknown", e);
        }
    }

    /** Left alone without a broker, an admin client spins. The next attempt starts with a new one. */
    @PreDestroy
    synchronized void close() {
        if (admin != null) {
            admin.close(Duration.ZERO);
            admin = null;
        }
    }
}

package com.auditflow.ingestion.intake;

import com.auditflow.common.kafka.KafkaConnection;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Puts on record what a customer is about to be told is accepted, so that a
 * report on the period can wait for it. A position says nothing without the
 * topic it is in: one that was deleted and made again starts over at 0. So
 * this also keeps the topic's ID, read again every second.
 *
 * <p>Synthetic local sources have no registry and no ledger.
 */
@Component
@EnableScheduling
@Profile("!local")
public class AcceptedLedger {

    /** The database side of it, behind the credential. */
    public interface Registry {
        void recordAccepted(String credential, String topic, String topicId, AcceptedBatch batch) throws SQLException;
    }

    private static final Logger log = LoggerFactory.getLogger(AcceptedLedger.class);
    private static final long MAX_AGE = Duration.ofSeconds(10).toNanos();

    /** @param id null when the broker gave none */
    private record Reading(@Nullable String id, long at) {
    }

    private final KafkaConnection kafka;
    private final String topic;
    private final Registry registry;
    private volatile @Nullable Reading latest;
    private @Nullable Reading asked;
    private @Nullable Admin admin;
    private boolean failed;

    AcceptedLedger(KafkaConnection kafka, @Value("${audit.ingestion.topic}") String topic, Registry registry) {
        this.kafka = kafka;
        this.topic = topic;
        this.registry = registry;
    }

    /** @return the ID to record events under, or null while nothing can be accepted */
    public @Nullable String topicId() {
        Reading reading = latest;
        return reading == null || System.nanoTime() - reading.at() > MAX_AGE ? null : reading.id();
    }

    /**
     * @param topicId what {@link #topicId()} was before Kafka got the events
     * @return whether every batch is on record. When not, the source must not hear that it is accepted
     */
    boolean record(String credential, String topicId, List<AcceptedBatch> batches) {
        if (!topicId.equals(topicIdNow())) {
            log.warn("Kafka has the events of a request, but not certainly in the topic they were sent to");
            return false;
        }
        try {
            for (AcceptedBatch batch : batches) {
                registry.recordAccepted(credential, topic, topicId, batch);
            }
            return true;
        } catch (SQLException e) {
            log.warn("Kafka has the events of a request that could not be put on record. SQL state {}", e.getSQLState());
            return false;
        }
    }

    /** From the broker, asked after this call. Requests that wait together share an answer, also when there is none. */
    private @Nullable String topicIdNow() {
        long now = System.nanoTime();
        synchronized (this) {
            if (asked == null || asked.at() - now < 0) {
                readTopicId();
            }
            return asked.id();
        }
    }

    @Scheduled(fixedDelay = 1_000)
    synchronized void readTopicId() {
        long now = System.nanoTime();
        asked = new Reading(null, now);
        try {
            if (admin == null) {
                admin = Admin.create(kafka.adminProperties());
            }
            Uuid id = admin.describeTopics(List.of(topic)).allTopicNames().get(2, TimeUnit.SECONDS).get(topic).topicId();
            if (Uuid.ZERO_UUID.equals(id)) {
                throw new IllegalStateException("The broker gives topics no ID");
            }
            asked = latest = new Reading(id.toString(), now);
            failed = false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            Throwable cause = NestedExceptionUtils.getMostSpecificCause(e);
            if (cause instanceof UnknownTopicOrPartitionException) {
                latest = null;
            }
            if (!failed) {
                log.warn("Cannot read the ID of topic {}. Without one no events are accepted. {}", topic, cause.toString());
            }
            failed = true;
            // Such a client does not find brokers that moved. The next attempt starts a new one.
            close();
        }
    }

    @PreDestroy
    synchronized void close() {
        if (admin != null) {
            admin.close(Duration.ZERO);
            admin = null;
        }
    }
}

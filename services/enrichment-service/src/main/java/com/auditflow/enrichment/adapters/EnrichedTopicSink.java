package com.auditflow.enrichment.adapters;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.Identifiers;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Republishes each event with its risk, controls and tags to the topic
 * alerting-service consumes. Without the raw log line: no rule can use it,
 * and Kafka is not where it is kept.
 *
 * <p>Everything is handed to the producer first and waited for once, so a
 * batch costs about one round trip. An event Kafka does not acknowledge
 * throws, and the publisher does the batch again: a second alert is caught
 * further on, a missing one is not.
 */
// Never register as a raw-batch sink. Only committed publication records may be sent.
@Component
class EnrichedTopicSink {

    /** Only exact, already minimized evidence can reach the byte-array producer. */
    static final class Line {
        private final String customerId;
        private final byte[] bytes;

        Line(String customerId, String eventId, String digest, byte[] bytes) {
            this.customerId = customerId;
            this.bytes = bytes.clone();
            if (!Identifiers.isValid(customerId) || !EvidenceJson.sha256(this.bytes).equals(digest)) {
                throw invalid();
            }
            try {
                var event = AuditJson.mapper().readValue(this.bytes, AuditEvent.class);
                if (customerId.equals(event.getCustomerId()) && event.getEventId().equals(eventId)
                        && Arrays.equals(this.bytes, EvidenceJson.line(event))) {
                    return;
                }
            } catch (RuntimeException ignored) {
                // Parser exceptions may quote private data. Report only the integrity failure.
            }
            throw invalid();
        }

        static IllegalStateException invalid() {
            return new IllegalStateException("Invalid publication evidence");
        }
    }

    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final String topic;
    private final Duration ackTimeout;

    EnrichedTopicSink(KafkaTemplate<String, byte[]> enrichedEventKafkaTemplate,
                      @Value("${audit.enrichment.enriched-topic:audit-events-enriched}") String topic,
                      @Value("${audit.enrichment.ack-timeout:10s}") Duration ackTimeout) {
        this.kafkaTemplate = enrichedEventKafkaTemplate;
        this.topic = topic;
        this.ackTimeout = ackTimeout;
    }

    /** How long {@link #write} waits for all acknowledgements together. */
    Duration ackTimeout() {
        return ackTimeout;
    }

    void write(List<Line> events) {
        long start = System.nanoTime();
        List<CompletableFuture<?>> sends = new ArrayList<>(events.size());
        try {
            for (Line event : events) {
                // After a standstill another copy may have sent these events, and later ones too
                if (System.nanoTime() - start >= ackTimeout.toNanos()) {
                    throw new TimeoutException();
                }
                sends.add(kafkaTemplate.send(topic, event.customerId, event.bytes));
            }
            CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new))
                    .get(Math.max(0, ackTimeout.toNanos() - (System.nanoTime() - start)), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while republishing", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("not acknowledged by Kafka", e.getCause());
        } catch (TimeoutException e) {
            throw new IllegalStateException("not acknowledged by Kafka within " + ackTimeout, e);
        }
    }
}

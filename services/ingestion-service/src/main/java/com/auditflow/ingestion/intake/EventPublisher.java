package com.auditflow.ingestion.intake;

import com.auditflow.common.model.AuditEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Appends events to the topic enrichment reads, and does not return before
 * the brokers have them. A "stored" that is said any earlier is a promise
 * about records that may still be in this process when it dies.
 */
@Component
class EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(EventPublisher.class);

    private final KafkaTemplate<String, AuditEvent> kafka;
    private final Duration ackTimeout;

    EventPublisher(KafkaTemplate<String, AuditEvent> kafka,
                   @Value("${audit.ingestion.ack-timeout:10s}") Duration ackTimeout) {
        this.kafka = kafka;
        this.ackTimeout = ackTimeout;
    }

    /**
     * Sends all of them and then waits once, so a batch costs one round trip
     * and not one for every event.
     *
     * @return whether every one was acknowledged. When not, some of them may
     *         be stored all the same; sending them again is harmless
     */
    boolean append(List<AuditEvent> events) {
        long deadline = System.nanoTime() + ackTimeout.toNanos();
        List<CompletableFuture<?>> sent = new ArrayList<>(events.size());
        Throwable cause;
        try {
            for (AuditEvent event : events) {
                // Without a broker a send blocks until it gives up. Five
                // hundred in a row must not each have their turn at that.
                if (System.nanoTime() - deadline > 0) {
                    throw new TimeoutException("sent " + sent.size() + " in that time");
                }
                sent.add(kafka.sendDefault(event.getCustomerId(), event));
            }
            CompletableFuture.allOf(sent.toArray(CompletableFuture[]::new))
                    .get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            cause = e;
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            cause = NestedExceptionUtils.getMostSpecificCause(e);
        }
        log.warn("Kafka did not acknowledge {} event(s) within {}: {}", events.size(), ackTimeout, cause.toString());
        return false;
    }
}

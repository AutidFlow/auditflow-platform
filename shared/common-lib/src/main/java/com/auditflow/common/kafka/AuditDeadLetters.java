package com.auditflow.common.kafka;

import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.EventPrivacy;
import com.auditflow.common.model.Identifiers;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A DLT is another data sink. Rebuild each record from approved fields. In particular
 * never forward arbitrary bytes, incoming headers, exception messages or stack traces.
 * Unreadable or misrouted messages have only a recovery coordinate and require
 * reconciliation with the original source. The marker is intentionally not replayable.
 */
public final class AuditDeadLetters {

    private final KafkaTemplate<Object, Object> template;
    private final String topic;
    private final Duration timeout;

    public AuditDeadLetters(KafkaTemplate<Object, Object> template, String topic, Duration timeout) {
        this.template = template;
        this.topic = topic;
        this.timeout = timeout;
    }

    public void publish(ConsumerRecord<?, ?> record) {
        String key = record.key() instanceof String id && Identifiers.isValid(id) ? id : null;
        Object value = "{\"replayable\":false}".getBytes(StandardCharsets.UTF_8);
        if (key != null && record.value() instanceof AuditEvent event && key.equals(event.getCustomerId())
                && Identifiers.isValid(event.getEventId())
                && (event.getSourceId() == null || Identifiers.isValid(event.getSourceId()))) {
            value = EventPrivacy.minimize(event);
        }
        ProducerRecord<Object, Object> safe = new ProducerRecord<>(topic, record.partition(), key, value);
        safe.headers().add("kafka_dlt-original-topic", record.topic().getBytes(StandardCharsets.UTF_8))
                .add("kafka_dlt-original-partition", ByteBuffer.allocate(4).putInt(record.partition()).array())
                .add("kafka_dlt-original-offset", ByteBuffer.allocate(8).putLong(record.offset()).array());
        try {
            template.send(safe).get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while dead-lettering");
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Dead letter not acknowledged");
        }
    }
}

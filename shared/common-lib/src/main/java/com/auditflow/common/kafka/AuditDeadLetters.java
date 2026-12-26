package com.auditflow.common.kafka;

import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.EventPrivacy;
import com.auditflow.common.model.Identifiers;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * A DLT is another data sink. Rebuild each record from approved fields. In particular
 * never forward arbitrary bytes, incoming headers, exception messages or stack traces.
 * Unreadable or misrouted messages have only a recovery coordinate and require
 * reconciliation with the original source. The marker is intentionally not replayable.
 *
 * <p>Kafka forgets a dead letter after a while. The receipt in set_aside_events stays.
 * It is inserted first and committed last, with the dead letter in between: a receipt
 * without a dead letter cannot exist, and without a database nothing is set aside.
 * After a crash in between, the record comes again and leaves a second, equal dead letter.
 */
public final class AuditDeadLetters {

    private static final Instant FIRST = Instant.parse("0001-01-01T00:00:00Z");
    private static final Instant LAST = Instant.parse("9999-12-31T00:00:00Z");

    private final KafkaTemplate<Object, Object> template;
    private final String topic;
    private final Duration timeout;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final String consumer;
    private final Consumer<ConsumerRecord<?, ?>> withReceipt;

    /**
     * @param consumer    whose receipts these are, {@code enrichment} or {@code alerting}
     * @param withReceipt what else to write in the receipt's transaction
     */
    public AuditDeadLetters(KafkaTemplate<Object, Object> template, String topic, Duration timeout,
                            JdbcTemplate jdbc, String consumer, Consumer<ConsumerRecord<?, ?>> withReceipt) {
        this.template = template;
        this.topic = topic;
        this.timeout = timeout;
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        this.consumer = consumer;
        this.withReceipt = withReceipt;
    }

    /** Returns once the dead letter is acknowledged and its receipt committed. The offset may pass then. */
    public void setAside(ConsumerRecord<?, ?> record) {
        // Only an event that agrees with its key proves whose it is
        AuditEvent proven = record.key() instanceof String key && Identifiers.isValid(key)
                && record.value() instanceof AuditEvent event && key.equals(event.getCustomerId()) ? event : null;
        transaction.executeWithoutResult(status -> {
            insertReceipt(record, proven);
            withReceipt.accept(record);
            publish(record, proven);
        });
    }

    private void insertReceipt(ConsumerRecord<?, ?> record, AuditEvent proven) {
        jdbc.update("""
                INSERT INTO set_aside_events (consumer, topic, partition, record_offset,
                                              customer_id, event_id, source_id, occurred_at, broker_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?::timestamptz, coalesce(?::timestamptz, clock_timestamp()))
                ON CONFLICT DO NOTHING
                """, consumer, record.topic(), record.partition(), record.offset(),
                proven == null ? null : proven.getCustomerId(),
                proven == null ? null : validOrNull(proven.getEventId()),
                proven == null ? null : validOrNull(proven.getSourceId()),
                proven == null ? null : timeOrNull(proven.getTimestamp()),
                // Negative when the record has none
                record.timestamp() < 0 ? null : timeOrNull(Instant.ofEpochMilli(record.timestamp())));
    }

    private static String validOrNull(String id) {
        return Identifiers.isValid(id) ? id : null;
    }

    /** Rounded like the stored event. Postgres reads no other years in this form, and a refused receipt would hold the offset. */
    private static String timeOrNull(Instant time) {
        return time.isBefore(FIRST) || time.isAfter(LAST) ? null
                : time.plusNanos(500).truncatedTo(ChronoUnit.MICROS).toString();
    }

    private void publish(ConsumerRecord<?, ?> record, AuditEvent proven) {
        String key = record.key() instanceof String id && Identifiers.isValid(id) ? id : null;
        Object value = "{\"replayable\":false}".getBytes(StandardCharsets.UTF_8);
        if (proven != null && Identifiers.isValid(proven.getEventId())
                && (proven.getSourceId() == null || Identifiers.isValid(proven.getSourceId()))) {
            value = EventPrivacy.minimize(proven);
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

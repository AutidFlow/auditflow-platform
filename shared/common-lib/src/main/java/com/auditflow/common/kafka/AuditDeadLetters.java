package com.auditflow.common.kafka;

import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.EventPrivacy;
import com.auditflow.common.model.Identifiers;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
import java.util.function.Supplier;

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
 * If the receipt at its position is of another record, neither passes for the other: the
 * offset is held.
 *
 * <p>The receipt of a damaged record names no event. Only intake's ledger says whose the
 * record is, and it knows only the raw topic. Without its word the receipt goes to
 * nobody, which is for operators. The key can be damaged like the rest and proves nothing.
 * A record that proves its customer but has no valid event ID is damaged too. The receipt goes to that
 * customer, and the ledger says whether somebody else can have claimed the record.
 */
public final class AuditDeadLetters {

    private static final Logger log = LoggerFactory.getLogger(AuditDeadLetters.class);

    private static final Instant FIRST = Instant.parse("0001-01-01T00:00:00Z");
    private static final Instant LAST = Instant.parse("9999-12-31T00:00:00Z");

    private final KafkaTemplate<Object, Object> template;
    private final String topic;
    private final Duration timeout;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final String consumer;
    private final Supplier<String> topicId;
    private final Consumer<ConsumerRecord<?, ?>> withReceipt;
    private final Counter unattributed;

    /** Whose a record is. The customer is null if nobody can tell. */
    private record Owner(String customer, String event, String source, String occurredAt) {
    }

    /**
     * @param consumer    whose receipts these are, {@code enrichment} or {@code alerting}
     * @param topicId     of the topic that the record at hand is from
     * @param withReceipt what else to write in the receipt's transaction
     */
    public AuditDeadLetters(KafkaTemplate<Object, Object> template, String topic, Duration timeout,
                            JdbcTemplate jdbc, String consumer, Supplier<String> topicId,
                            Consumer<ConsumerRecord<?, ?>> withReceipt, MeterRegistry registry) {
        this.template = template;
        this.topic = topic;
        this.timeout = timeout;
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        this.consumer = consumer;
        this.topicId = topicId;
        this.withReceipt = withReceipt;
        this.unattributed = Counter.builder("auditflow." + consumer + ".unattributed")
                .description("Records set aside that nobody is known to have sent")
                .register(registry);
    }

    /** Returns once the dead letter is acknowledged and its receipt committed. The offset may pass then. */
    public void setAside(ConsumerRecord<?, ?> record) {
        // Only an event that agrees with its key proves whose it is
        AuditEvent proven = record.key() instanceof String key && Identifiers.isValid(key)
                && record.value() instanceof AuditEvent event && key.equals(event.getCustomerId()) ? event : null;
        AuditEvent replayable = proven != null && Identifiers.isValid(proven.getEventId())
                && (proven.getSourceId() == null || Identifiers.isValid(proven.getSourceId())) ? EventPrivacy.minimize(proven) : null;
        String from = topicId.get();
        // Negative when the record has none
        String sentAt = record.timestamp() < 0 ? null : timeOrNull(Instant.ofEpochMilli(record.timestamp()));
        Owner owner = transaction.execute(status -> {
            // Other sessions are ended after less time without a statement, but this one waits for Kafka
            jdbc.execute("SET LOCAL idle_in_transaction_session_timeout = " + timeout.plusSeconds(5).toMillis());
            Owner known = proven != null && Identifiers.isValid(proven.getEventId()) ? null : ownerOfDamaged(record, from, sentAt);
            Owner found = proven == null ? known
                    : new Owner(proven.getCustomerId(), validOrNull(proven.getEventId()), validOrNull(proven.getSourceId()),
                            timeOrNull(proven.getTimestamp()));
            insertReceipt(record, from, sentAt, found, replayable == null ? null : EvidenceJson.sourceDigest(replayable));
            withReceipt.accept(record);
            publish(record, replayable, found.customer());
            return found;
        });
        if (owner.customer() == null) {
            unattributed.increment();
            log.error("Nobody is known to have sent {}-{}@{}, which was set aside",
                    record.topic(), record.partition(), record.offset());
        }
    }

    private Owner ownerOfDamaged(ConsumerRecord<?, ?> record, String from, String sentAt) {
        return !consumer.equals("enrichment") ? new Owner(null, null, null, null) : jdbc.queryForObject(
                "SELECT customer_id, source_id, occurred_at FROM owner_of_damaged(?, ?, ?, ?, ?::timestamptz)",
                (row, i) -> new Owner(row.getString(1), null, row.getString(2), row.getString(3)),
                record.topic(), from, record.partition(), record.offset(), sentAt);
    }

    private void insertReceipt(ConsumerRecord<?, ?> record, String from, String sentAt, Owner owner, String digest) {
        int inserted = jdbc.update("""
                INSERT INTO set_aside_events (consumer, topic, topic_id, partition, record_offset,
                                              customer_id, event_id, source_id, source_sha256, occurred_at, broker_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?::timestamptz, coalesce(?::timestamptz, clock_timestamp()))
                ON CONFLICT DO NOTHING
                """, consumer, record.topic(), from, record.partition(), record.offset(),
                owner.customer(), owner.event(), owner.source(), digest, owner.occurredAt(), sentAt);
        if (inserted == 0 && !Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT is_receipt_of(?, ?, ?, ?, ?, ?, ?, ?::timestamptz)", Boolean.class, consumer, record.topic(), from,
                record.partition(), record.offset(), owner.customer(), owner.event(), sentAt))) {
            log.error("The receipt at {}-{}@{} is of another record. Holding the offset",
                    record.topic(), record.partition(), record.offset());
            throw new KafkaRetries.Held("The receipt is of another record");
        }
    }

    private static String validOrNull(String id) {
        return Identifiers.isValid(id) ? id : null;
    }

    /** Rounded like the stored event. Postgres reads no other years in this form, and a refused receipt would hold the offset. */
    private static String timeOrNull(Instant time) {
        return time.isBefore(FIRST) || time.isAfter(LAST) ? null
                : time.plusNanos(500).truncatedTo(ChronoUnit.MICROS).toString();
    }

    private void publish(ConsumerRecord<?, ?> record, AuditEvent replayable, String key) {
        Object value = replayable != null ? replayable : "{\"replayable\":false}".getBytes(StandardCharsets.UTF_8);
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

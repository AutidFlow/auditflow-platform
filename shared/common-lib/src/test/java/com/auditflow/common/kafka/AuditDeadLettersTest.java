package com.auditflow.common.kafka;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The services' own tests set records aside with a broker. This one has none. */
@Testcontainers(disabledWithoutDocker = true)
class AuditDeadLettersTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");
    private static final String TOPIC = "AbCdEfGhIjKlMnOpQrStU1";
    private static JdbcTemplate owner;

    @BeforeAll
    static void migrate() {
        var dataSource = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").load().migrate();
        owner = new JdbcTemplate(dataSource);
        owner.execute("CREATE ROLE alerts LOGIN PASSWORD 'local-fixture' IN ROLE auditflow_alerting");
    }

    @Test
    void withoutAnAcknowledgedDeadLetterThereIsNoReceipt() {
        assertThat(passes(record("acme", event("acme", "1"), 5))).as("its insert had succeeded by then").isTrue();
        assertThat(owner.queryForObject("SELECT count(*) FROM set_aside_events", Integer.class)).isZero();
    }

    /** Else a receipt of one customer hides for good that nobody checked the event of another. */
    @Test
    void aReceiptThatIsAlreadyThereCountsOnlyForItsOwnRecord() {
        String receipt = """
                INSERT INTO set_aside_events (consumer, topic, topic_id, partition, record_offset, customer_id, event_id, broker_at)
                VALUES ('alerting', 'events', ?, 0, 7, ?, ?, to_timestamp(5))""";
        try {
            owner.update(receipt, TOPIC, "acme", "1");
            assertThat(passes(record("acme", event("acme", "1"), 9))).as("the same event, sent again").isTrue();
            assertThat(passes(record("other", event("other", "1"), 5))).isFalse();
            assertThat(passes(record("acme", event("acme", "2"), 5))).isFalse();
            assertThat(passes(record("acme", null, 5))).as("damaged").isFalse();

            owner.update("DELETE FROM set_aside_events");
            // It was given to its customer after it was made
            owner.update(receipt, TOPIC, "acme", null);
            assertThat(passes(record("no key", null, 5))).as("the same damaged record").isTrue();
            assertThat(passes(record("acme", null, 6))).isFalse();
            assertThat(passes(record("acme", event("acme", "1"), 5))).isFalse();

            owner.update("UPDATE set_aside_events SET topic_id = ?", "Z".repeat(22));
            assertThat(passes(record("other", event("other", "1"), 5))).as("of another topic").isTrue();
        } finally {
            owner.update("DELETE FROM set_aside_events");
        }
    }

    /** Whether the receipt was good. Without a broker nothing is set aside after it either. */
    private static boolean passes(ConsumerRecord<String, AuditEvent> record) {
        var producers = new KafkaConnection("localhost:1", false).deadLetterProducer(AuditEvent.class, Duration.ofMillis(300));
        var runtime = new JdbcTemplate(new DriverManagerDataSource(POSTGRES.getJdbcUrl(), "alerts", "local-fixture"));
        var reached = new boolean[1];
        var letters = new AuditDeadLetters(new KafkaTemplate<>(producers), "dead", Duration.ofMillis(300),
                runtime, "alerting", () -> TOPIC, passed -> reached[0] = true, new SimpleMeterRegistry());
        try {
            assertThatThrownBy(() -> letters.setAside(record)).isInstanceOf(RuntimeException.class).matches(e -> reached[0] || KafkaRetries.mustHold(e));
        } finally {
            // Left open, it goes on looking for its broker and fills the log that other tests count
            producers.reset();
        }
        return reached[0];
    }

    private static AuditEvent event(String customer, String id) {
        return AuditEvent.builder().eventId(id).customerId(customer).timestamp(Instant.EPOCH).type(EventType.AUTH_EVENT).build();
    }

    private static ConsumerRecord<String, AuditEvent> record(String key, AuditEvent event, long second) {
        return new ConsumerRecord<>("events", 0, 7, second * 1_000, TimestampType.CREATE_TIME, 0, 0, key, event,
                new RecordHeaders(), Optional.empty());
    }
}

package com.auditflow.common.kafka;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The services' own tests set records aside with a broker. This one has none. */
@Testcontainers(disabledWithoutDocker = true)
class AuditDeadLettersTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");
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
        var event = AuditEvent.builder().eventId("1").customerId("acme").timestamp(Instant.EPOCH)
                .type(EventType.AUTH_EVENT).build();
        var producers = new KafkaConnection("localhost:1", false).deadLetterProducer(AuditEvent.class, Duration.ofMillis(300));
        var runtime = new JdbcTemplate(new DriverManagerDataSource(POSTGRES.getJdbcUrl(), "alerts", "local-fixture"));
        var inserted = new int[1];
        var letters = new AuditDeadLetters(new KafkaTemplate<>(producers), "dead", Duration.ofMillis(300),
                runtime, "alerting", () -> "", record -> inserted[0]++, new SimpleMeterRegistry());

        assertThatThrownBy(() -> letters.setAside(new ConsumerRecord<>("events", 0, 7, "acme", event)))
                .isInstanceOf(RuntimeException.class);

        // Its insert had succeeded by then
        assertThat(inserted[0]).isOne();
        assertThat(owner.queryForObject("SELECT count(*) FROM set_aside_events", Integer.class)).isZero();
    }
}

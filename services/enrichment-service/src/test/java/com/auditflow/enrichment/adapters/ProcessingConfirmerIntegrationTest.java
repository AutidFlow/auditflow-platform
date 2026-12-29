package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.enrichment.TestDatabase;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers(disabledWithoutDocker = true)
class ProcessingConfirmerIntegrationTest {

    private static final String RAW = "raw";
    private static final long SENT = System.currentTimeMillis();

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1");

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    @Test
    void anEventAcceptedJustBeforeTheClockIsReadIsStillWaitedFor() throws Exception {
        JdbcTemplate owner = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
        KafkaConnection kafka = new KafkaConnection(KAFKA.getBootstrapServers(), false);
        try (Admin admin = Admin.create(kafka.adminProperties())) {
            admin.createTopics(List.of(KafkaConnection.topic(RAW, 1, Duration.ofDays(1)))).all().get();
        }
        // Had the end of the topic been read by then, it would not include this event, and the time would
        JdbcTemplate jdbc = new JdbcTemplate(TestDatabase.writer(POSTGRES)) {
            @Override
            public <T> T queryForObject(String sql, Class<T> type) {
                if (sql.contains("clock_timestamp")) {
                    accept(kafka);
                }
                return super.queryForObject(sql, type);
            }
        };
        RawTopic topic = new RawTopic(kafka, RAW);
        ProcessingProgress progress = new ProcessingProgress(jdbc, topic, new SimpleMeterRegistry());
        ProcessingConfirmer confirmer = new ProcessingConfirmer(jdbc, progress, topic, new SimpleMeterRegistry());
        try {
            confirmer.confirm();
            assertThat(through(owner)).isEmpty();

            Timestamp accepted = owner.queryForObject("SELECT clock_timestamp()", Timestamp.class);
            progress.follow(topic.id());
            progress.passed(List.of(new ConsumerRecord<>(RAW, 0, 0, SENT, TimestampType.CREATE_TIME,
                    0, 0, "acme", "", new RecordHeaders(), Optional.empty())));
            confirmer.confirm();
            // The time the end was read for, and not the time it was reached
            assertThat(through(owner)).singleElement().satisfies(time -> assertThat(time).isBefore(accepted));
        } finally {
            topic.close();
        }
    }

    private static void accept(KafkaConnection kafka) {
        try (var producer = kafka.evidenceProducer(Duration.ofSeconds(10)).createProducer()) {
            producer.send(new ProducerRecord<>(RAW, 0, SENT, "acme", new byte[0])).get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<Timestamp> through(JdbcTemplate owner) {
        return owner.queryForList("SELECT through FROM processing_confirmed", Timestamp.class);
    }
}

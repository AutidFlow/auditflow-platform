package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.enrichment.TestDatabase;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

@Testcontainers(disabledWithoutDocker = true)
class ProcessingProgressIntegrationTest {

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    private static JdbcTemplate owner;

    @BeforeAll
    static void migrate() {
        owner = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
    }

    @Test
    void aConsumerThatLostThePartitionMovesProgressNeitherBackNorOverAHole() {
        ProcessingProgress stale = new ProcessingProgress(new JdbcTemplate(TestDatabase.writer(POSTGRES)), "raw");
        ProcessingProgress current = new ProcessingProgress(new JdbcTemplate(TestDatabase.writer(POSTGRES)), "raw");

        stale.passed(records(0, 0, 1, 2));
        current.passed(records(0, 3, 4, 5));
        stale.passed(records(0, 1, 2, 3));
        assertThat(current.stored()).isEqualTo(Map.of(0, 6L));

        // The database is restored while the stale one still holds a batch
        owner.update("UPDATE processing_progress SET next_offset = 2 WHERE topic = 'raw'");
        assertThatExceptionOfType(KafkaRetries.Held.class).isThrownBy(() -> stale.passed(records(0, 6, 7)));
        // Neither partition of a batch passes without the other
        assertThatExceptionOfType(KafkaRetries.Held.class).isThrownBy(() -> stale.passed(
                List.of(records(0, 2).get(0), records(1, 5).get(0))));
        assertThat(current.stored()).isEqualTo(Map.of(0, 2L));
    }

    @Test
    void eventsThatDoNotFollowOnWhatStorageHoldsAreNotStoredEither() {
        JdbcTemplate jdbc = new JdbcTemplate(TestDatabase.writer(POSTGRES));
        ProcessingProgress progress = new ProcessingProgress(jdbc, "atomic");
        AuroraWriterAdapter storage = new AuroraWriterAdapter(jdbc, new SimpleMeterRegistry());
        EvidenceBatch evidence = EvidenceBatch.of(List.of(AuditEvent.builder().eventId("1").customerId("acme")
                .timestamp(Instant.parse("2026-09-01T12:00:00Z")).type(EventType.DATABASE_QUERY).action("SELECT").build()));

        assertThatExceptionOfType(KafkaRetries.Held.class)
                .isThrownBy(() -> storage.writeEvidence(evidence, () -> progress.passed(records(7, 1))));
        assertThat(owner.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isZero();
        assertThat(owner.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isZero();

        storage.writeEvidence(evidence, () -> progress.passed(records(7, 0)));
        assertThat(owner.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isOne();
        assertThat(progress.stored()).containsEntry(7, 1L);
    }

    private static List<ConsumerRecord<String, String>> records(int partition, long... offsets) {
        return Arrays.stream(offsets).mapToObj(offset -> new ConsumerRecord<>("raw", partition, offset, "acme", "")).toList();
    }
}

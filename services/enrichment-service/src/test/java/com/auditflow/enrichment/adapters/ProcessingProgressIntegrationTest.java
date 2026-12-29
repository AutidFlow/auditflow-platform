package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.enrichment.TestDatabase;
import com.auditflow.enrichment.adapters.RawTopic.Position;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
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
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers(disabledWithoutDocker = true)
class ProcessingProgressIntegrationTest {

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    private static final String TOPIC = "AbCdEfGhIjKlMnOpQrStU1";
    private static final String ANOTHER = "ZbCdEfGhIjKlMnOpQrStU2";

    private static JdbcTemplate owner;

    @BeforeAll
    static void migrate() {
        owner = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
    }

    @Test
    void aConsumerThatLostThePartitionMovesProgressNeitherBackNorOverAHole() {
        ProcessingProgress stale = progress("raw");
        ProcessingProgress current = progress("raw");

        stale.passed(records(0, 0, 1, 2));
        current.passed(records(0, 3, 4, 5));
        stale.passed(records(0, 1, 2, 3));
        assertThat(current.stored(TOPIC)).isEqualTo(Map.of(0, new Position(6, 4, 1005L)));

        // The database is restored while the stale one still holds a batch
        owner.update("UPDATE processing_progress SET next_offset = 2 WHERE topic = 'raw'");
        assertThatExceptionOfType(KafkaRetries.Held.class).isThrownBy(() -> stale.passed(records(0, 6, 7)));
        // Neither partition of a batch passes without the other
        assertThatExceptionOfType(KafkaRetries.Held.class).isThrownBy(() -> stale.passed(
                List.of(records(0, 2).get(0), records(1, 5).get(0))));
        assertThat(current.stored(TOPIC)).isEqualTo(Map.of(0, new Position(2, 4, 1005L)));
    }

    @Test
    void eventsThatDoNotFollowOnWhatStorageHoldsAreNotStoredEither() {
        JdbcTemplate jdbc = new JdbcTemplate(TestDatabase.writer(POSTGRES));
        ProcessingProgress progress = progress("atomic");
        AuroraWriterAdapter storage = new AuroraWriterAdapter(jdbc, new SimpleMeterRegistry());
        EvidenceBatch evidence = EvidenceBatch.of(List.of(AuditEvent.builder().eventId("1").customerId("acme")
                .timestamp(Instant.parse("2026-09-01T12:00:00Z")).type(EventType.DATABASE_QUERY).action("SELECT").build()));

        assertThatExceptionOfType(KafkaRetries.Held.class)
                .isThrownBy(() -> storage.writeEvidence(evidence, () -> progress.passed(records(7, 1))));
        assertThat(owner.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isZero();
        assertThat(owner.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isZero();

        storage.writeEvidence(evidence, () -> progress.passed(records(7, 0)));
        assertThat(owner.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isOne();
        assertThat(progress.stored(TOPIC)).containsEntry(7, new Position(1, 4, 1000L));
    }

    @Test
    void positionsOfAnotherTopicWithTheNameAreNeitherReadNorMoved() {
        ProcessingProgress before = progress("replaced");
        before.passed(records(0, 0, 1, 2));
        ProcessingProgress after = progress("replaced");

        assertThatExceptionOfType(KafkaRetries.Held.class).isThrownBy(() -> after.stored(ANOTHER));
        assertThatExceptionOfType(KafkaRetries.Held.class).isThrownBy(() -> after.follow(ANOTHER));
        // Nor does it go on with the topic it knew
        assertThatExceptionOfType(KafkaRetries.Held.class).isThrownBy(() -> after.passed(records(0, 3)));

        owner.queryForList("SELECT accept_replaced_topic('replaced', ?, clock_timestamp())", ANOTHER);
        // A batch of the old one that was still on its way. The container holds it like any outage.
        assertThatThrownBy(() -> before.passed(records(0, 3))).matches(KafkaRetries::mustHold);
        assertThat(after.follow(ANOTHER)).isEqualTo(Map.of(0, new Position(0, null, null)));
    }

    /** With a topic already followed, so nothing here asks a broker. */
    private static ProcessingProgress progress(String name) {
        var progress = new ProcessingProgress(new JdbcTemplate(TestDatabase.writer(POSTGRES)),
                new RawTopic(new KafkaConnection("localhost:1", false), name), new SimpleMeterRegistry());
        progress.follow(TOPIC);
        return progress;
    }

    private static List<ConsumerRecord<String, String>> records(int partition, long... offsets) {
        return Arrays.stream(offsets).mapToObj(offset -> new ConsumerRecord<>("raw", partition, offset, 1000 + offset,
                TimestampType.CREATE_TIME, 0, 0, "acme", "", new RecordHeaders(), Optional.of(4))).toList();
    }
}

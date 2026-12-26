package com.auditflow.enrichment;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.sql.SqlRedactor;
import com.auditflow.enrichment.EnrichmentPipelineIntegrationTest.Checkpoint;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.awaitility.Awaitility.await;

/**
 * What the service remembers of the raw topic, and what it does when that
 * and the broker's memory disagree: after an outage, a restored database,
 * an expired log or a record nobody could store.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
        "audit.enrichment.retry.initial-interval=50ms",
        "audit.enrichment.retry.max-interval=100ms",
        "audit.enrichment.retry.max-retries=2",
        "audit.enrichment.confirm-interval=200ms",
        "audit.retention.enabled=false",
        // An outage in a test lasts seconds
        "spring.datasource.hikari.connection-timeout=1000",
        "logging.level.org.apache.kafka=warn"
})
@Import(EnrichmentPipelineIntegrationTest.Checkpoints.class)
@DirtiesContext
@ExtendWith(OutputCaptureExtension.class)
class ProcessingRecoveryIntegrationTest {

    private static final String RAW = "audit-events";
    private static final String DEAD = "audit-events.DLT";

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1");

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    @Container
    static final S3Container S3 = new S3Container();

    private static JdbcTemplate inspector;

    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        inspector = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", () -> "writer");
        registry.add("spring.datasource.password", () -> "local-fixture");
        registry.add("audit.storage.s3.endpoint", S3::endpoint);
    }

    @Autowired
    private Checkpoint afterEvidence;
    @Autowired
    private Checkpoint afterRow;
    @Autowired
    private KafkaListenerEndpointRegistry listeners;
    @Autowired
    private KafkaConnection kafka;

    private final String customer = "customer-" + UUID.randomUUID().toString().substring(0, 8);
    private final String neighbour = customer + "-next";

    @BeforeEach
    void everythingBeforeIsProcessed() {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(progress()).isEqualTo(ends()));
    }

    @Test
    void aRecordThatIsSetAsideLeavesAReceiptAndProgressPassesIt() {
        AuditEvent poison = event(customer, "shared").sourceId("crm").resource("\u0000").build();
        AuditEvent theirs = poison.toBuilder().customerId(neighbour).sourceId("erp").build();
        String misrouted = json(event(neighbour, "misrouted").build());

        List<RecordMetadata> sent = publish(
                record(2, event(customer, "before").build()), record(2, poison), record(2, theirs),
                raw(2, customer, "private-malformed"), raw(2, customer, misrouted),
                record(2, event(customer, "after").build()));

        await().untilAsserted(() -> assertThat(rows(customer)).containsExactly("after", "before"));
        await().untilAsserted(() -> assertThat(progress().get(2)).isEqualTo(sent.get(5).offset() + 1));
        assertThat(receipts(sent.get(0).offset())).containsExactly(
                receipt(sent.get(1), customer, "shared", "crm", poison.getTimestamp()),
                receipt(sent.get(2), neighbour, "shared", "erp", poison.getTimestamp()),
                // Neither the key nor the payload proves whose these are
                receipt(sent.get(3), null, null, null, null),
                receipt(sent.get(4), null, null, null, null));
    }

    @Test
    void anUnavailableDatabaseHoldsTheOffsetAndDeadLettersNothing() throws Exception {
        List<RecordMetadata> sent;
        inspector.execute("ALTER ROLE writer NOLOGIN");
        try {
            inspector.queryForList("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'writer'");
            sent = publish(record(3, event(customer, "1").build()), record(3, event(customer, "2").build()));
            // Far longer than all the retries of a record
            Thread.sleep(12_000);
            assertThat(committed(3)).isLessThanOrEqualTo(sent.get(0).offset());
        } finally {
            inspector.execute("ALTER ROLE writer LOGIN");
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(rows(customer)).containsExactly("1", "2"));
        assertThat(letters(customer)).isEmpty();
        assertThat(receipts(3, sent.get(0).offset())).isEmpty();
    }

    @Test
    void aReceiptThatDoesNotCommitHoldsTheOffsetAndTheDeadLetterIsSentAgain() throws Exception {
        inspector.execute("""
                CREATE FUNCTION refuse_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'connection lost (test)' USING ERRCODE = '08006'; END $$;
                CREATE CONSTRAINT TRIGGER refuse_receipt AFTER INSERT ON set_aside_events
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_receipt()
                """);
        RecordMetadata sent;
        try {
            sent = publish(record(4, event(customer, "poison").resource("\u0000").build())).get(0);
            await().until(() -> letters(customer).size() >= 2);
            assertThat(receipts(4, sent.offset())).isEmpty();
            assertThat(progress().get(4)).isEqualTo(sent.offset());
            assertThat(committed(4)).isLessThanOrEqualTo(sent.offset());
        } finally {
            inspector.execute("DROP FUNCTION refuse_receipt() CASCADE");
        }

        await().untilAsserted(() -> assertThat(receipts(4, sent.offset())).hasSize(1));
        assertThat(progress().get(4)).isEqualTo(sent.offset() + 1);
        assertThat(letters(customer)).extracting(letter -> new String(letter.value(), StandardCharsets.UTF_8))
                .hasSizeGreaterThanOrEqualTo(3).containsOnly(json(event(customer, "poison").resource("\u0000").rawLog(null).build()));
    }

    @Test
    void aRestoredDatabaseGetsTheRetainedEventsBackWhetherOrNotTheWorkerRestarts() {
        for (boolean restart : List.of(true, false)) {
            String tenant = customer + (restart ? "-1" : "-2");
            // One batch, one alone. After a restore the database knows of neither upload.
            List<RecordMetadata> sent = publish(record(1, event(tenant, "a").build()), record(1, event(tenant, "b").build()));
            await().untilAsserted(() -> assertThat(progress().get(1)).isEqualTo(sent.get(1).offset() + 1));
            var stored = inspector.queryForList(DIGESTS, tenant);

            if (restart) {
                listeners.stop();
            }
            restoreTo(tenant, 1, sent.get(0).offset());
            if (restart) {
                listeners.start();
            }

            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(progress().get(1)).isEqualTo(sent.get(1).offset() + 1));
            assertThat(inspector.queryForList(DIGESTS, tenant)).isEqualTo(stored).hasSize(2);
            assertThat(receipts(1, sent.get(0).offset())).isEmpty();
        }
    }

    @Test
    void aDatabaseThatGoesBackRightAfterACommitGetsThoseEventsBack() throws Exception {
        Checkpoint.Stop committed = afterRow.stopAt("a-" + customer);
        List<RecordMetadata> sent = publish(
                record(1, event(customer, "a-" + customer).build()), record(1, event(customer, "b").build()));
        try {
            committed.awaitArrival();
            // A failover to a replica that lacks the last commit. It expects exactly the record that is under way.
            restoreTo(customer, 1, sent.get(0).offset());
        } finally {
            committed.release();
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(progress().get(1)).isEqualTo(sent.get(1).offset() + 1));
        assertThat(rows(customer)).containsExactly("a-" + customer, "b");
        assertThat(receipts(1, sent.get(0).offset())).isEmpty();
    }

    @Test
    void withoutAStoredPositionEverythingRetainedIsReadAgain() {
        publish(record(3, event(neighbour, "stored").build()));
        await().untilAsserted(() -> assertThat(rows(neighbour)).containsExactly("stored"));
        publish(record(3, event(customer, "a").build()), record(3, event(customer, "b").build()));
        await().untilAsserted(() -> assertThat(progress()).isEqualTo(ends()));
        List<Timestamp> interruptions = interruptions();

        listeners.stop();
        // As a backup from before V19 leaves it, once migrated. The broker's committed offset is past all of them.
        restoreTo(customer, 3, 0);
        forgetPosition(3);
        listeners.start();

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(progress()).isEqualTo(ends()));
        assertThat(rows(customer)).containsExactly("a", "b");
        assertThat(rows(neighbour)).containsExactly("stored");
        assertThat(inspector.queryForObject("SELECT count(*) FROM event_conflicts WHERE customer_id IN (?, ?)",
                Integer.class, customer, neighbour)).isZero();
        assertThat(interruptions()).isEqualTo(interruptions);
    }

    @Test
    void anEventWhoseUploadReceiptWasLostIsSetAsideAndNotForgotten() {
        AuditEvent alone = event(customer, "alone").build();
        RecordMetadata sent = publish(record(1, alone)).get(0);
        await().untilAsserted(() -> assertThat(progress().get(1)).isEqualTo(sent.offset() + 1));
        String key = inspector.queryForObject("SELECT evidence_key FROM audit_events WHERE customer_id = ?", String.class, customer);

        restoreTo(customer, 1, sent.offset());

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(receipts(1, sent.offset()))
                .containsExactly(receipt(sent, customer, "alone", null, alone.getTimestamp())));
        assertThat(rows(customer)).isEmpty();
        assertThat(letters(customer)).hasSize(1);

        // What an operator does once the object has been verified. Its name is its digest.
        inspector.update("INSERT INTO evidence_uploads (bucket, evidence_key, object_sha256) VALUES ('auditflow-events', ?, ?)",
                key, key.substring(key.lastIndexOf('/') + 1).replace(".jsonl", ""));
        assertThat(replay("--customer=" + customer, "--execute")).isEqualTo("republished=1 refused=0");
        await().untilAsserted(() -> assertThat(rows(customer)).containsExactly("alone"));
    }

    @Test
    void aReplayTakesOneCustomersReadableLettersAndNothingElse() {
        String id = "set-aside-" + customer;
        AuditEvent mine = event(customer, id).arrivalTimestamp(true).query("SELECT 'private' FROM t").build();
        AuditEvent precise = event(customer, "precise-" + id).timestamp(Instant.parse("2026-09-01T12:00:00.123456789Z"))
                // As intake leaves a long one. Reading it again takes the ellipsis off.
                .query(SqlRedactor.ANY.redact("SELECT " + "a, ".repeat(2_000) + "b FROM t")).build();
        AuditEvent theirs = event(neighbour, id).build();
        afterEvidence.fail(id, Integer.MAX_VALUE);
        afterEvidence.fail(precise.getEventId(), Integer.MAX_VALUE);
        publish(record(2, mine), record(2, precise), record(2, theirs));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(progress()).isEqualTo(ends()));
        afterEvidence.fail(id, 0);
        afterEvidence.fail(precise.getEventId(), 0);
        List<ConsumerRecord<String, byte[]>> genuine = letters(customer);
        assertThat(genuine).hasSize(2);
        assertThat(letters(neighbour)).hasSize(1);

        String minimized = json(event(customer, "other").rawLog(null).build());
        publish(letter(customer, json(event(neighbour, "misrouted").rawLog(null).build()), RAW, 2),
                letter(customer, "{\"replayable\":false}", RAW, 2),
                letter(customer, "private-malformed", RAW, 2),
                letter(customer, minimized, "audit-events-enriched", 2),
                letter(customer, minimized, RAW, 3),
                letter(customer, json(event(customer, "unminimized").build()), RAW, 2),
                letter(customer, json(event(customer, "not an id").rawLog(null).build()), RAW, 2),
                letter(neighbour, minimized, RAW, 2),
                // The same letter twice, as a crash before its receipt leaves it
                letter(customer, new String(genuine.get(0).value(), StandardCharsets.UTF_8), RAW, 2));
        Map<Integer, Long> before = ends();

        assertThat(replay("--customer=" + customer)).isEqualTo("Dry run: replayable=2 refused=7. Add --execute to republish.");
        assertThat(ends()).isEqualTo(before);

        assertThat(replay("--customer=" + customer, "--execute")).isEqualTo("republished=2 refused=7");
        List<ConsumerRecord<String, byte[]>> republished = read(RAW).stream()
                .filter(record -> record.offset() >= before.get(record.partition())).toList();
        assertThat(republished).hasSize(2).allSatisfy(record -> {
            assertThat(record.key()).isEqualTo(customer);
            assertThat(record.headers()).isEmpty();
        });
        assertThat(republished).extracting(ConsumerRecord::value).containsExactly(genuine.get(0).value(), genuine.get(1).value());
        await().untilAsserted(() -> assertThat(rows(customer)).containsExactlyInAnyOrder(id, precise.getEventId()));

        // Again, and the original submissions once more: all of them are the same two events
        assertThat(replay("--customer=" + customer, "--execute")).isEqualTo("republished=2 refused=7");
        publish(record(2, mine.toBuilder().timestamp(Instant.parse("2026-09-01T12:00:07Z")).build()), record(2, precise));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(progress()).isEqualTo(ends()));
        assertThat(rows(customer)).hasSize(2);
        assertThat(inspector.queryForObject("SELECT count(*) FROM event_conflicts WHERE customer_id = ?", Integer.class, customer)).isZero();
        assertThat(rows(neighbour)).isEmpty();
    }

    @Test
    void aReplayWithoutExactlyOneValidCustomerDoesNotStart() {
        for (String[] args : new String[][]{{}, {"--execute"}, {"--customer="}, {"--customer=a/b"}, {"--customer=*"},
                {"--customer=a", "--customer=b"}, {"--customer=a", "--force"}, {"a"}}) {
            assertThatIllegalArgumentException().isThrownBy(() -> replay(args)).withMessageStartingWith("Usage: ");
        }
    }

    private static String replay(String... args) {
        return Replay.run(args, Map.of("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers()));
    }

    /** As {@code AuditDeadLetters} writes one, except for what the test got wrong on purpose. */
    private static ProducerRecord<String, byte[]> letter(String key, String value, String origin, int partition) {
        var letter = new ProducerRecord<>(DEAD, 2, key, value.getBytes(StandardCharsets.UTF_8));
        letter.headers().add("kafka_dlt-original-topic", origin.getBytes(StandardCharsets.UTF_8))
                .add("kafka_dlt-original-partition", ByteBuffer.allocate(4).putInt(partition).array())
                .add("kafka_dlt-original-offset", ByteBuffer.allocate(8).putLong(1).array());
        return letter;
    }

    @Test
    void recordsThatExpiredUnreadAreAnInterruptionAndTheRestIsStored() throws Exception {
        listeners.stop();
        List<RecordMetadata> sent = publish(record(0, event(customer, "lost").build()));
        Thread.sleep(5);
        List<RecordMetadata> kept = publish(record(0, event(customer, "kept").build()));
        expire(0, kept.get(0).offset());
        listeners.start();

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(rows(customer)).containsExactly("kept"));
        assertThat(sent.get(0).timestamp()).isLessThan(kept.get(0).timestamp());
        assertThat(interruptions()).contains(new Timestamp(kept.get(0).timestamp() + 300_000));

        // Nothing retained at all: any time up to now
        listeners.stop();
        publish(record(0, event(customer, "lost-too").build()));
        expire(0, ends().get(0));
        Timestamp before = now();
        listeners.start();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(progress()).isEqualTo(ends()));
        assertThat(interruptions()).anySatisfy(to -> assertThat(to).isAfterOrEqualTo(new Timestamp(before.getTime() + 300_000)));
        assertThat(receipts(0, 0)).isEmpty();
    }

    @Test
    void recordsThatExpiredBeforeTheFirstStartAreAnInterruptionToo() throws Exception {
        listeners.stop();
        publish(record(4, event(customer, "lost").build()));
        Thread.sleep(5);
        RecordMetadata kept = publish(record(4, event(customer, "kept").build())).get(0);
        expire(4, kept.offset());
        forgetPosition(4);
        try (Admin admin = Admin.create(kafka.adminProperties())) {
            admin.deleteConsumerGroupOffsets("enrichment-service", Set.of(new TopicPartition(RAW, 4))).all().get();
        }
        listeners.start();

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(rows(customer)).containsExactly("kept"));
        assertThat(interruptions()).contains(new Timestamp(kept.timestamp() + 300_000));
    }

    @Test
    void storageAheadOfTheBrokerConfirmsNothingAndHoldsWhatArrives(CapturedOutput log) throws Exception {
        inspector.update("UPDATE processing_progress SET next_offset = next_offset + 1000 WHERE topic = ? AND partition = 5", RAW);
        try {
            Timestamp stopped = stalled();
            RecordMetadata sent = publish(record(5, event(customer, "1").build())).get(0);
            await().atMost(Duration.ofSeconds(20)).until(() -> log.getOut().contains("beyond the end of audit-events-5"));
            Thread.sleep(3_000);
            assertThat(through()).isEqualTo(stopped);
            assertThat(rows(customer)).isEmpty();
            assertThat(letters(customer)).isEmpty();
            assertThat(committed(5)).isLessThanOrEqualTo(sent.offset());
        } finally {
            inspector.update("UPDATE processing_progress SET next_offset = next_offset - 1000 WHERE topic = ? AND partition = 5", RAW);
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(rows(customer)).containsExactly("1"));
        Timestamp now = now();
        await().untilAsserted(() -> assertThat(through()).isAfter(now));
    }

    @Test
    void theConfirmedTimeStopsAtOutstandingWorkAndMovesOnAfterIt() throws Exception {
        Timestamp quiet = now();
        await().untilAsserted(() -> assertThat(through()).isAfter(quiet));

        Checkpoint.Stop stuck = afterEvidence.stopAt("stuck-" + customer);
        try {
            publish(record(0, event(customer, "stuck-" + customer).build()));
            Timestamp accepted = now();
            stuck.awaitArrival();
            // Another partition goes on, and does not count for this one
            publish(record(5, event(neighbour, "1").build()));
            await().untilAsserted(() -> assertThat(rows(neighbour)).containsExactly("1"));
            Thread.sleep(1_500);
            assertThat(through()).isBefore(accepted);
        } finally {
            stuck.release();
        }

        await().untilAsserted(() -> assertThat(rows(customer)).hasSize(1));
        Timestamp drained = now();
        await().untilAsserted(() -> assertThat(through()).isAfter(drained));
    }

    @Test
    void replicasThatComeAndGoStoreEveryEventOnceAndLoseNoProgress() {
        String shared = "shared";
        for (int round = 0; round < 3; round++) {
            ProducerRecord<String, byte[]>[] records = burst(round);
            publish(records);
            // The partitions are divided again when it joins and when it leaves, in the middle of the work
            try (var replica = new SpringApplicationBuilder(EnrichmentServiceApplication.class)
                    .run("--server.port=0", "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                            "--spring.datasource.url=" + POSTGRES.getJdbcUrl(), "--spring.datasource.username=writer",
                            "--spring.datasource.password=local-fixture", "--spring.datasource.hikari.maximum-pool-size=5",
                            "--audit.storage.s3.endpoint=" + S3.endpoint(), "--audit.retention.enabled=false",
                            "--audit.enrichment.confirm-interval=200ms", "--logging.level.org.apache.kafka=warn")) {
                assertThat(replica.isRunning()).isTrue();
                publish(burst(round + 10));
            }
        }

        await().atMost(Duration.ofSeconds(90)).untilAsserted(() -> assertThat(progress()).isEqualTo(ends()));
        assertThat(rows(customer)).hasSize(6 * 60 + 1).contains(shared);
        assertThat(rows(neighbour)).hasSize(6 * 60 + 1).contains(shared);
        assertThat(inspector.queryForObject("SELECT count(*) FROM event_conflicts WHERE customer_id IN (?, ?)",
                Integer.class, customer, neighbour)).isZero();
        assertThat(letters(customer)).isEmpty();
        Timestamp now = now();
        await().untilAsserted(() -> assertThat(through()).isAfter(now));
    }

    @SuppressWarnings("unchecked")
    private ProducerRecord<String, byte[]>[] burst(int round) {
        List<ProducerRecord<String, byte[]>> records = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            records.add(record(0, event(customer, round + "-" + i).build()));
            records.add(record(5, event(neighbour, round + "-" + i).build()));
        }
        records.add(record(0, event(customer, "shared").build()));
        records.add(record(5, event(neighbour, "shared").build()));
        return records.toArray(ProducerRecord[]::new);
    }

    /** The time it has stopped at, once it has. */
    private static Timestamp stalled() throws InterruptedException {
        Thread.sleep(1_000);
        return through();
    }

    private static final String DIGESTS = """
            SELECT event_id, source_sha256, evidence_sha256 FROM audit_events WHERE customer_id = ? ORDER BY event_id""";

    /** As a backup from before these events would leave it. The evidence and the broker's offsets are not in one. */
    private static void restoreTo(String customer, int partition, long offset) {
        inspector.execute("SET session_replication_role = replica; "
                + String.join("; ", List.of("event_publications", "event_replays", "event_conflicts", "audit_events").stream()
                        .map(table -> "DELETE FROM " + table + " WHERE customer_id = '" + customer + "'").toList())
                + "; DELETE FROM evidence_uploads WHERE evidence_key LIKE 'customer_id=" + customer + "/%'"
                + "; UPDATE processing_progress SET next_offset = " + offset + " WHERE topic = '" + RAW
                + "' AND partition = " + partition + "; SET session_replication_role = DEFAULT");
    }

    private static void forgetPosition(int partition) {
        inspector.update("DELETE FROM processing_progress WHERE topic = ? AND partition = ?", RAW, partition);
    }

    private void expire(int partition, long before) throws Exception {
        try (Admin admin = Admin.create(kafka.adminProperties())) {
            admin.deleteRecords(Map.of(new TopicPartition(RAW, partition), RecordsToDelete.beforeOffset(before))).all().get();
        }
    }

    private static List<Timestamp> interruptions() {
        return inspector.queryForList("SELECT to_at FROM processing_interruptions WHERE reason = 'RECORDS_EXPIRED'", Timestamp.class);
    }

    private static Timestamp through() {
        return inspector.queryForObject("SELECT max(through) FROM processing_confirmed", Timestamp.class);
    }

    private static Timestamp now() {
        return inspector.queryForObject("SELECT clock_timestamp()", Timestamp.class);
    }

    private static AuditEvent.Builder event(String customer, String id) {
        return AuditEvent.builder().eventId(id).customerId(customer)
                .timestamp(Instant.parse("2026-09-01T12:00:00Z"))
                .type(EventType.DATABASE_QUERY).action("SELECT").rawLog("raw log line");
    }

    private static String json(AuditEvent event) {
        return AuditJson.mapper().writeValueAsString(event);
    }

    private static ProducerRecord<String, byte[]> record(int partition, AuditEvent event) {
        return raw(partition, event.getCustomerId(), json(event));
    }

    private static ProducerRecord<String, byte[]> raw(int partition, String key, String value) {
        return new ProducerRecord<>(RAW, partition, key, value.getBytes(StandardCharsets.UTF_8));
    }

    @SafeVarargs
    private static List<RecordMetadata> publish(ProducerRecord<String, byte[]>... records) {
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringSerializer(), new ByteArraySerializer())) {
            return List.of(records).stream().map(producer::send).toList().stream().map(sent -> {
                try {
                    return sent.get();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }).toList();
        }
    }

    private static List<String> rows(String customer) {
        return inspector.queryForList("SELECT event_id FROM audit_events WHERE customer_id = ? ORDER BY event_id",
                String.class, customer);
    }

    private static Map<Integer, Long> progress() {
        return inspector.query("SELECT partition, next_offset FROM processing_progress WHERE topic = ?", rows -> {
            Map<Integer, Long> stored = new TreeMap<>();
            while (rows.next()) {
                stored.put(rows.getInt(1), rows.getLong(2));
            }
            return stored;
        }, RAW);
    }

    private static List<Map<String, Object>> receipts(long from) {
        return receipts(2, from);
    }

    private static List<Map<String, Object>> receipts(int partition, long from) {
        return inspector.queryForList("""
                SELECT consumer, topic, partition, record_offset, customer_id, event_id, source_id, occurred_at, broker_at
                FROM set_aside_events WHERE partition = ? AND record_offset >= ? ORDER BY record_offset
                """, partition, from);
    }

    private static Map<String, Object> receipt(RecordMetadata sent, String customer, String event, String source, Instant at) {
        Map<String, Object> row = new HashMap<>();
        row.put("consumer", "enrichment");
        row.put("topic", RAW);
        row.put("partition", sent.partition());
        row.put("record_offset", sent.offset());
        row.put("customer_id", customer);
        row.put("event_id", event);
        row.put("source_id", source);
        row.put("occurred_at", at == null ? null : Timestamp.from(at));
        row.put("broker_at", new Timestamp(sent.timestamp()));
        return row;
    }

    private static List<ConsumerRecord<String, byte[]>> letters(String customer) {
        return read(DEAD).stream().filter(letter -> customer.equals(letter.key())).toList();
    }

    private static List<ConsumerRecord<String, byte[]>> read(String topic) {
        try (KafkaConsumer<String, byte[]> consumer = reader()) {
            List<TopicPartition> partitions = partitions(consumer, topic);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
            while (end.entrySet().stream().anyMatch(entry -> consumer.position(entry.getKey()) < entry.getValue())) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            return records;
        }
    }

    private static Map<Integer, Long> ends() {
        try (KafkaConsumer<String, byte[]> consumer = reader()) {
            Map<Integer, Long> ends = new TreeMap<>();
            consumer.endOffsets(partitions(consumer, RAW)).forEach((partition, end) -> ends.put(partition.partition(), end));
            return ends;
        }
    }

    private static KafkaConsumer<String, byte[]> reader() {
        return new KafkaConsumer<>(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()),
                new StringDeserializer(), new ByteArrayDeserializer());
    }

    private static List<TopicPartition> partitions(KafkaConsumer<?, ?> consumer, String topic) {
        return consumer.partitionsFor(topic).stream().map(info -> new TopicPartition(topic, info.partition())).toList();
    }

    private long committed(int partition) throws Exception {
        try (Admin admin = Admin.create(kafka.adminProperties())) {
            var offset = admin.listConsumerGroupOffsets("enrichment-service")
                    .partitionsToOffsetAndMetadata().get().get(new TopicPartition(RAW, partition));
            return offset == null ? 0 : offset.offset();
        }
    }
}

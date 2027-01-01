package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.enrichment.TestDatabase;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.mock.MockProducerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@Testcontainers(disabledWithoutDocker = true)
class PublicationQueueIntegrationTest {

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    private static JdbcTemplate owner;

    private final JdbcTemplate jdbc = new JdbcTemplate(TestDatabase.writer(POSTGRES));
    private final AuroraWriterAdapter storage = new AuroraWriterAdapter(jdbc, new SimpleMeterRegistry());
    private final PublicationQueue queue = new PublicationQueue(jdbc);
    private final MockProducer<String, byte[]> kafka =
            new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
    private final EnrichedTopicSink sink = sink(kafka);

    private static EnrichedTopicSink sink(MockProducer<String, byte[]> producer) {
        return new EnrichedTopicSink(new KafkaTemplate<>(new MockProducerFactory<>(() -> producer)),
                "enriched", Duration.ofSeconds(15));
    }

    @BeforeAll
    static void migrate() {
        owner = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
    }

    @BeforeEach
    void reset() {
        owner.execute("TRUNCATE event_publications, audit_events");
    }

    @Test
    void aSlowAcknowledgementCannotStopAllCustomersInTheSameProcess() {
        storage.write(List.of(event("one", "shared"), event("two", "shared")));
        var paused = new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
        try (var application = new AnnotationConfigApplicationContext()) {
            application.register(Scheduling.class);
            application.registerBean(PublicationPublisher.class, () -> new PublicationPublisher(queue, sink(paused)));
            application.refresh();
            try {
                await().atMost(Duration.ofSeconds(4)).until(() -> paused.history().size() == 2);
                assertThat(paused.history()).extracting(r -> r.key()).containsExactlyInAnyOrder("one", "two");
            } finally {
                while (paused.completeNext()) {
                    // Let all waiting sends finish before shutdown.
                }
            }
            await().until(() -> jdbc.queryForObject("""
                    SELECT count(*) FROM event_publications WHERE acknowledged_at IS NOT NULL
                    """, Integer.class) == 2);
        }
    }

    @Test
    void moreLargeBacklogsThanWorkersDoNotKeepAnotherCustomerWaiting() {
        for (String customer : List.of("one", "two", "three")) {
            for (int i = 0; i < 100; i++) {
                storage.write(List.of(event(customer, "waiting-" + i)));
            }
        }
        storage.write(List.of(event("small", "last")));
        var publisher = new PublicationPublisher(queue, accepting());
        publisher.start();
        try {
            await().until(() -> jdbc.queryForObject("SELECT count(*) = 0 FROM event_publications WHERE acknowledged_at IS NULL", Boolean.class));
        } finally {
            publisher.stop();
        }
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM event_publications
                 WHERE acknowledged_at < (SELECT acknowledged_at FROM event_publications WHERE customer_id = 'small')
                """, Integer.class)).as("batches published before it").isLessThan(30);
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM (SELECT acknowledged_at < lag(acknowledged_at) OVER (PARTITION BY customer_id ORDER BY id) AS early
                                        FROM event_publications) p WHERE early
                """, Integer.class)).as("out of order").isZero();
    }

    @EnableScheduling
    static class Scheduling {
    }

    @Test
    void anUncommittedObligationIsInvisibleEvenWhenPublisherRunsOnTheWritersThread() {
        var worker = new PublicationPublisher(queue, sink);
        var transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        transaction.executeWithoutResult(tx -> {
            storage.write(List.of(event("one", "rollback")));
            worker.publish();
            tx.setRollbackOnly();
        });
        assertThat(kafka.history()).isEmpty();
        assertThat(queue.claim()).isEmpty();
    }

    @Test
    void anActiveSendHoldsOnlyItsOwnClaimUntilTheAcknowledgement() {
        storage.write(List.of(event("one", "shared"), event("two", "shared")));
        var paused = new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
        var worker = new PublicationPublisher(queue, sink(paused));
        var active = CompletableFuture.runAsync(worker::publish);
        try {
            await().until(() -> paused.history().size() == 1);
            assertThat(jdbc.queryForList("""
                    SELECT customer_id FROM event_publications WHERE acknowledged_at IS NULL FOR UPDATE SKIP LOCKED
                    """, String.class)).containsExactly("two");
            assertThat(queue.claim().orElseThrow().customerId()).isEqualTo("two");
        } finally {
            paused.completeNext();
            active.join();
        }
        assertThat(jdbc.queryForList("""
                SELECT customer_id FROM event_publications WHERE acknowledged_at IS NOT NULL
                """, String.class)).containsExactly("one");
    }

    @Test
    void aStaleClaimScanCannotMakeTheWinningPublisherAbandonItsLease() throws Exception {
        storage.write(List.of(event("one", "shared")));
        var contender = new TransactionTemplate(new DataSourceTransactionManager(owner.getDataSource()));
        var sending = contender.execute(tx -> {
            // Open the competing scan before the claim commits, but visit the row afterward.
            // PostgreSQL locks the updated row even though its lease now disqualifies it.
            owner.execute("""
                    DECLARE competing NO SCROLL CURSOR FOR
                    SELECT id FROM event_publications
                     WHERE acknowledged_at IS NULL AND (lease_until IS NULL OR lease_until <= now())
                     ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
                    """);
            var claim = queue.claim().orElseThrow();
            assertThat(owner.queryForList("FETCH NEXT FROM competing", Long.class)).isEmpty();
            assertThat(jdbc.queryForList("SELECT id FROM event_publications FOR UPDATE SKIP LOCKED", Long.class))
                    .isEmpty();
            return publishWhileBlocked(claim);
        });

        assertThat(sending.get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(kafka.history()).hasSize(1);
        assertThat(jdbc.queryForObject("""
                SELECT attempts = 1 AND acknowledged_at IS NOT NULL AND payload IS NULL
                   AND lease_token IS NULL AND lease_until IS NULL FROM event_publications
                """, Boolean.class)).isTrue();
    }

    @Test
    void aLeaseExpiringDuringTheRowLockWaitPreventsTheSend() throws Exception {
        storage.write(List.of(event("one", "shared")));
        // Give the original claim a short lease so the test need not wait the full 30 seconds.
        var claim = jdbc.queryForObject("""
                UPDATE event_publications
                   SET attempts = 1, lease_token = gen_random_uuid(), lease_until = clock_timestamp() + interval '2s'
                RETURNING id, lease_token, customer_id
                """, (row, index) -> new PublicationQueue.Claim(
                        row.getLong(1), row.getObject(2, UUID.class), row.getString(3)));
        var contender = new TransactionTemplate(new DataSourceTransactionManager(owner.getDataSource()));
        var sending = contender.execute(tx -> {
            owner.queryForObject("SELECT id FROM event_publications FOR UPDATE", Long.class);
            var blocked = publishWhileBlocked(claim);
            await().until(() -> jdbc.queryForObject("""
                    SELECT lease_until <= clock_timestamp() FROM event_publications
                    """, Boolean.class));
            return blocked;
        });

        assertThat(sending.get(10, TimeUnit.SECONDS)).isFalse();
        assertThat(kafka.history()).isEmpty();
        var replacement = queue.claim().orElseThrow();
        assertThat(replacement.token()).isNotEqualTo(claim.token());
        assertThat(queue.publish(replacement, sink)).isTrue();
        assertThat(kafka.history()).hasSize(1);
    }

    private CompletableFuture<Boolean> publishWhileBlocked(PublicationQueue.Claim claim) {
        var sending = CompletableFuture.supplyAsync(() -> queue.publish(claim, sink));
        int holder = owner.queryForObject("SELECT pg_backend_pid()", Integer.class);
        await().until(() -> sending.isDone() || jdbc.queryForObject("""
                SELECT EXISTS (SELECT FROM pg_stat_activity
                                WHERE usename = 'writer' AND ? = ANY(pg_blocking_pids(pid)))
                """, Boolean.class, holder));
        assertThat(sending).isNotDone();
        assertThat(kafka.history()).isEmpty();
        return sending;
    }

    @Test
    void aLostCanonicalReferenceAfterClaimPreventsTheSend() {
        storage.write(List.of(event("one", "first"), event("one", "last")));
        var claim = queue.claim().orElseThrow();
        // Only the fixture owner can model loss of a row protected by pending publication.
        owner.update("DELETE FROM audit_events WHERE customer_id = 'one' AND event_id = 'last'");
        assertThatThrownBy(() -> queue.publish(claim, sink))
                .isInstanceOf(IllegalStateException.class).hasMessage("Invalid publication evidence");
        assertThat(kafka.history()).isEmpty();
        assertThat(jdbc.queryForObject("SELECT acknowledged_at IS NULL FROM event_publications", Boolean.class)).isTrue();
    }

    @Test
    void aFailedCheckIsMarkedBlocksItsCustomerAloneAndEndsWithTheRepair() {
        storage.write(List.of(event("one", "first")));
        storage.write(List.of(event("one", "next")));
        storage.write(List.of(event("two", "first")));
        var claim = queue.claim().orElseThrow();
        owner.execute("CREATE TABLE taken AS SELECT * FROM audit_events WHERE customer_id = 'one' AND event_id = 'first'");
        owner.update("DELETE FROM audit_events WHERE customer_id = 'one' AND event_id = 'first'");

        assertThatThrownBy(() -> queue.publish(claim, sink)).isInstanceOf(PublicationQueue.Refused.class);
        assertThat(jdbc.queryForObject("""
                SELECT refused_at IS NOT NULL AND acknowledged_at IS NULL AND payload IS NOT NULL
                   AND lease_until > now() + interval '20 seconds' FROM event_publications WHERE id = ?
                """, Boolean.class, claim.id())).isTrue();
        assertThat(queue.claim().orElseThrow().customerId()).isEqualTo("two");
        assertThat(queue.claim()).as("the next one of this customer waits as well").isEmpty();
        assertThat(kafka.history()).isEmpty();

        owner.execute("INSERT INTO audit_events SELECT * FROM taken");
        owner.execute("DROP TABLE taken");
        release(claim);
        for (String id : List.of("first", "next")) {
            var broker = new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
            assertThat(queue.publish(queue.claim().orElseThrow(), sink(broker))).isTrue();
            assertThat(broker.history()).extracting(record -> AuditJson.mapper().readValue(record.value(), AuditEvent.class).getEventId())
                    .containsExactly(id);
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_publications WHERE refused_at IS NOT NULL", Integer.class))
                .as("the receipt still says so").isOne();
    }

    @Test
    void aBatchThatWasNotSentRestsButOneWhoseSenderDiedDoesNot() {
        storage.write(List.of(event("one", "shared")));
        var claim = queue.claim().orElseThrow();
        assertThat(leaseSeconds()).isBetween(5.0, 10.0);
        var refusing = new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
        refusing.sendException = new org.apache.kafka.common.errors.TimeoutException("not today");
        assertThatThrownBy(() -> queue.publish(claim, sink(refusing))).isNotInstanceOf(PublicationQueue.Refused.class);
        assertThat(leaseSeconds()).as("an earlier send may still arrive").isBetween(25.0, 30.0);
        assertThat(queue.claim()).isEmpty();

        release(claim);
        var paused = new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
        var second = queue.claim().orElseThrow();
        var sending = CompletableFuture.supplyAsync(() -> queue.publish(second, sink(paused)));
        await().until(() -> paused.history().size() == 1);
        owner.queryForList("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'writer' AND state = 'idle in transaction'");
        await().until(() -> jdbc.queryForList("SELECT id FROM event_publications FOR UPDATE SKIP LOCKED", Long.class).size() == 1);
        assertThat(leaseSeconds()).as("the longer lease ended with its holder").isLessThanOrEqualTo(10.0);
        paused.completeNext();
        assertThatThrownBy(sending::join).isNotNull();
        assertThat(jdbc.queryForObject("SELECT acknowledged_at IS NULL FROM event_publications", Boolean.class)).isTrue();
    }

    private double leaseSeconds() {
        return jdbc.queryForObject("SELECT extract(epoch FROM lease_until - clock_timestamp()) FROM event_publications", Double.class);
    }

    private void release(PublicationQueue.Claim claim) {
        jdbc.update("UPDATE event_publications SET lease_token = NULL, lease_until = NULL WHERE id = ? AND lease_token = ?",
                claim.id(), claim.token());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "lease_until = clock_timestamp() + interval '1 hour'", "lease_until = clock_timestamp()",
            "lease_token = gen_random_uuid()", "lease_token = gen_random_uuid(), refused_at = now()", "acknowledged_at = now()",
            "attempts = attempts + 1, lease_token = gen_random_uuid()",
            "lease_token = NULL, lease_until = NULL, refused_at = now()",
            "acknowledged_at = now(), lease_token = NULL, lease_until = NULL, refused_at = now()"})
    void noWriterCanStretchTakeOrRefuseWhatItDoesNotHold(String change) {
        storage.write(List.of(event("one", "shared")));
        assertThatThrownBy(() -> jdbc.update("UPDATE event_publications SET refused_at = now()")).as("without a claim")
                .rootCause().hasMessageContaining("publication");
        queue.claim().orElseThrow();
        assertThatThrownBy(() -> jdbc.update("UPDATE event_publications SET " + change))
                .rootCause().hasMessageContaining("invalid publication");
        jdbc.update("UPDATE event_publications SET refused_at = now()");
        assertThatThrownBy(() -> jdbc.update("UPDATE event_publications SET refused_at = NULL"))
                .rootCause().hasMessageContaining("invalid publication lease");
    }

    /**
     * A new deployment. Its connections prepare every statement while the tables are nearly empty,
     * and nothing has looked at the tables again when they are not.
     */
    @Test
    void aPlanFromTheFirstMinuteDoesNotReadAllEventsOfTheCustomerLater() {
        owner.execute("ALTER TABLE audit_events SET (autovacuum_enabled = off)");
        owner.execute("ALTER TABLE event_publications SET (autovacuum_enabled = off)");
        // What PostgreSQL learned about the rows of earlier tests outlives TRUNCATE. A new database knows nothing
        owner.execute("DELETE FROM pg_statistic WHERE starelid IN ('audit_events'::regclass, 'event_publications'::regclass)");
        var connection = new SingleConnectionDataSource(POSTGRES.getJdbcUrl(), "writer", "local-fixture", true);
        try {
            var session = new JdbcTemplate(connection);
            var kept = new PublicationQueue(session);
            for (int i = 0; i < 20; i++) {
                storage.write(List.of(event("one", "early-" + i)));
                assertThat(kept.publish(kept.claim().orElseThrow(), accepting())).isTrue();
            }
            owner.update("""
                    INSERT INTO audit_events (customer_id, event_id, occurred_at, event_type, evidence_key, evidence_sha256, source_sha256)
                    SELECT 'one', 'bulk-' || i, now(), 'AUTH_EVENT', 'customer_id=one/bulk', repeat('a', 64), repeat('b', 64)
                      FROM generate_series(1, 50000) i
                    """);
            owner.update("""
                    INSERT INTO event_publications (customer_id, event_ids, evidence_keys, evidence_sha256, acknowledged_at)
                    SELECT 'one', ARRAY['bulk-' || i], ARRAY['customer_id=one/bulk'], ARRAY[repeat('a', 64)], now()
                      FROM generate_series(1, 5000) i
                    """);
            storage.write(IntStream.range(0, 500).mapToObj(i -> event("one", "late-" + i)).toList());

            long events = rowsRead(session, "audit_events");
            long batches = rowsRead(session, "event_publications");
            assertThat(kept.publish(kept.claim().orElseThrow(), accepting())).isTrue();
            assertThat(rowsRead(session, "audit_events") - events).isBetween(500L, 2_000L);
            assertThat(rowsRead(session, "event_publications") - batches).isLessThan(100);
        } finally {
            connection.destroy();
            owner.execute("ALTER TABLE audit_events RESET (autovacuum_enabled)");
            owner.execute("ALTER TABLE event_publications RESET (autovacuum_enabled)");
        }
    }

    /** For more than one event. A mocked producer is closed after each send. */
    private static EnrichedTopicSink accepting() {
        return new EnrichedTopicSink(new KafkaTemplate<>(new MockProducerFactory<>(() ->
                new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer()))), "enriched", Duration.ofSeconds(15));
    }

    private static long rowsRead(JdbcTemplate session, String table) {
        session.execute("SELECT pg_stat_force_next_flush()");
        return owner.queryForObject("SELECT seq_tup_read + coalesce(idx_tup_fetch, 0) FROM pg_stat_all_tables WHERE relid = ?::regclass",
                Long.class, table);
    }

    @Test
    void aReplacedClaimCannotPublishOrClearTheCurrentLease() {
        storage.write(List.of(event("one", "shared")));
        var old = queue.claim().orElseThrow();
        jdbc.update("""
                UPDATE event_publications SET lease_token = NULL, lease_until = NULL
                 WHERE id = ? AND lease_token = ?
                """, old.id(), old.token());
        var current = queue.claim().orElseThrow();
        assertThat(current.token()).isNotEqualTo(old.token());
        assertThat(queue.publish(old, sink)).isFalse();
        assertThat(kafka.history()).isEmpty();
        assertThat(jdbc.queryForObject("""
                SELECT lease_token = ? AND attempts = 2 AND acknowledged_at IS NULL AND payload IS NOT NULL
                FROM event_publications
                """, Boolean.class, current.token())).isTrue();
    }

    @Test
    void concurrentPublishersCanClaimOnlyTheFirstBatchOfEachCustomer() {
        storage.write(List.of(event("one", "shared")));
        storage.write(List.of(event("one", "next")));
        storage.write(List.of(event("two", "shared")));
        var other = new PublicationQueue(new JdbcTemplate(TestDatabase.writer(POSTGRES)));

        var first = CompletableFuture.supplyAsync(queue::claim);
        var second = other.claim().orElseThrow();
        var claims = List.of(first.join().orElseThrow(), second);
        assertThat(claims).extracting(PublicationQueue.Claim::customerId)
                .containsExactlyInAnyOrder("one", "two");
        assertThat(queue.claim()).isEmpty();
        for (var claim : claims) {
            var broker = new MockProducer<>(true, null, new StringSerializer(), new ByteArraySerializer());
            var sender = sink(broker);
            assertThat(queue.publish(claim, sender)).isTrue();
            assertThat(queue.publish(claim, sender)).isFalse();
            assertThat(broker.history()).hasSize(1);
        }
        assertThat(other.claim().orElseThrow().customerId()).isEqualTo("one");
    }

    @ParameterizedTest
    @ValueSource(strings = {"customer", "id", "digest", "key", "absent", "raw", "query", "extra", "missing",
            "legacy", "malformed"})
    void aBadSecondReferenceWithholdsTheEntireBatch(String error) {
        var first = event("one", "first");
        var last = event("one", "last");
        byte[] original = EvidenceJson.line(last);
        byte[] sent = switch (error) {
            case "customer" -> EvidenceJson.line(event("two", "last"));
            case "id" -> EvidenceJson.line(event("one", "elsewhere"));
            case "digest" -> EvidenceJson.line(last.toBuilder().action("changed").build());
            case "raw" -> AuditJson.mapper().writeValueAsBytes(last.toBuilder().rawLog("excluded-marker").build());
            case "malformed" -> "excluded-marker".getBytes(StandardCharsets.UTF_8);
            case "query" -> AuditJson.mapper().writeValueAsBytes(last.toBuilder().query("SELECT 'excluded-marker'").build());
            default -> original;
        };
        String digest = EvidenceJson.sha256(error.equals("digest") ? original : sent);
        String key = EvidenceBatch.of(List.of(first, last)).objects().get(0).key();
        String body = new String(EvidenceJson.line(first), StandardCharsets.UTF_8) + "\n";
        if (!error.equals("missing")) {
            body += new String(sent, StandardCharsets.UTF_8) + "\n";
        }
        if (error.equals("extra")) {
            body += body;
        }

        // Model inconsistent receipts even where the recorded digest agrees with unsafe content.
        String insert = """
                INSERT INTO audit_events (customer_id, event_id, occurred_at, event_type, evidence_key, evidence_sha256, source_sha256)
                VALUES ('one', ?, now(), 'AUTH_EVENT', ?, ?, ?)
                """;
        jdbc.update(insert, "first", key, EvidenceJson.digest(first), "a".repeat(64));
        if (!error.equals("absent")) {
            jdbc.update(insert, "last", key, digest, error.equals("legacy") ? null : "b".repeat(64));
        }
        jdbc.update("""
                INSERT INTO event_publications (customer_id, event_ids, evidence_keys, evidence_sha256, payload)
                VALUES ('one', ARRAY['first','last'], ARRAY[?,?], ARRAY[?,?], ?)
                """, key, error.equals("key") ? key + ".other" : key, EvidenceJson.digest(first), digest,
                body.getBytes(StandardCharsets.UTF_8));
        var claim = queue.claim().orElseThrow();
        assertThatThrownBy(() -> queue.publish(claim, sink)).isInstanceOf(IllegalStateException.class)
                .hasMessage("Invalid publication evidence");
        assertThat(kafka.history()).isEmpty();
        assertThat(jdbc.queryForObject("SELECT acknowledged_at IS NULL FROM event_publications", Boolean.class)).isTrue();
    }

    private static AuditEvent event(String customer, String id) {
        return AuditEvent.builder().customerId(customer).eventId(id).type(EventType.AUTH_EVENT)
                .timestamp(Instant.EPOCH).action("VERIFY").build();
    }
}

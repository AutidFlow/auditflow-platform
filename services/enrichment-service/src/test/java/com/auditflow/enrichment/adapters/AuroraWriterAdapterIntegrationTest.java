package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import com.auditflow.common.sql.SqlRedactor;
import com.auditflow.enrichment.TestDatabase;
import com.auditflow.enrichment.adapters.EvidenceBatch.Line;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@Testcontainers(disabledWithoutDocker = true)
@ExtendWith(OutputCaptureExtension.class)
class AuroraWriterAdapterIntegrationTest {

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    private static JdbcTemplate jdbc;

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final JdbcTemplate writer = new JdbcTemplate(TestDatabase.writer(POSTGRES));
    private final AuroraWriterAdapter adapter = new AuroraWriterAdapter(writer, registry);

    @BeforeAll
    static void migrate() {
        jdbc = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
    }

    @BeforeEach
    void empty() {
        jdbc.update("DELETE FROM audit_events");
        jdbc.execute("TRUNCATE event_publications, event_conflicts, event_replays, retired_events");
    }

    @Test
    void everyFieldIsInItsColumnAndTheRawLogIsInNone() {
        AuditEvent event = event("evt-1", "acme")
                .userId("u-1").sessionId("s-1").type(EventType.DATA_EXPORT).resource("customers").action("EXPORT")
                .query("SELECT * FROM customers WHERE name = ?")
                .ipAddress("203.0.113.7").userAgent("curl/8").location("Berlin")
                .riskLevel(RiskLevel.HIGH).anomalous(true)
                .controls(List.of(new ComplianceControl("SOC2", "CC6.7"), new ComplianceControl("GDPR", "Art-30")))
                .tags(Map.of("risk.reason", "Data was exported"))
                .rawLog("the line as the source wrote it").build();

        adapter.write(List.of(event));

        Line evidence = EvidenceBatch.of(List.of(event)).lines().get(0);
        assertThat(row("acme", "evt-1")).isEqualTo(AuditJson.mapper().readValue("""
                {
                  "event_id": "evt-1", "customer_id": "acme", "user_id": "u-1", "session_id": "s-1",
                  "event_type": "DATA_EXPORT", "resource": "customers", "action": "EXPORT",
                  "query": "SELECT * FROM customers WHERE name = ?",
                  "ip_address": "203.0.113.7", "user_agent": "curl/8", "location": "Berlin",
                  "risk_level": "HIGH", "anomalous": true, "controls": "SOC2:CC6.7,GDPR:Art-30",
                  "tags": {"risk.reason": "Data was exported"},
                  "evidence_key": "%s", "evidence_sha256": "%s"
                }""".formatted(evidence.key(), evidence.sha256()), Map.class));
        assertThat(jdbc.queryForObject("SELECT occurred_at FROM audit_events", Timestamp.class).toInstant())
                .isEqualTo(event.getTimestamp());
        assertThat(jdbc.queryForObject("SELECT recorded_at IS NOT NULL FROM audit_events", Boolean.class)).isTrue();
    }

    @ParameterizedTest
    @CsvSource({
            "2026-09-01T10:15:30.123456500Z, 2026-09-01T10:15:30.123457Z",
            "2026-09-01T23:59:59.999999999Z, 2026-09-02T00:00:00Z"
    })
    void roundsOnlyTheQueryableTimeAndKeepsTheOriginalEvidence(Instant source, Instant recorded) {
        var event = event("precise", "acme").timestamp(source).build();
        adapter.write(List.of(event));

        assertThat(jdbc.queryForObject("SELECT occurred_at FROM audit_events", Timestamp.class).toInstant())
                .isEqualTo(recorded);
        String payload = jdbc.queryForObject("SELECT convert_from(payload, 'UTF8') FROM event_publications", String.class);
        assertThat(payload).contains("\"timestamp\":\"" + source + "\"").doesNotContain("recordedTimestamp");
        assertThat(jdbc.queryForObject("SELECT evidence_key FROM audit_events", String.class)).contains("/day=2026-09-01/");
        assertThat(jdbc.queryForObject("SELECT evidence_sha256 FROM audit_events", String.class))
                .isEqualTo(EvidenceJson.digest(event));
    }

    @Test
    void whatTheSourceDidNotSendIsNull() {
        adapter.write(List.of(event("evt-1", "acme").build()));

        assertThat(row("acme", "evt-1")).containsOnlyKeys("event_id", "customer_id", "event_type",
                "risk_level", "anomalous", "tags", "evidence_key", "evidence_sha256");
    }

    @ParameterizedTest
    @ValueSource(strings = {"NULL", "null", "", "{a,b}", "\"quoted\"", "it's", "back\\slash \\N", "caf\u00e9 \u2603", "two\nlines\t"})
    void ordinaryFieldsArePreservedAndSqlLiteralsAreRedacted(String text) {
        adapter.write(List.of(event("evt-1", "acme").query(text).tags(Map.of("note", text)).build()));

        assertThat(row("acme", "evt-1")).containsEntry("query", SqlRedactor.ANY.redact(text))
                .containsEntry("tags", Map.of("note", text));
    }

    @Test
    void aBatchIsOneStatementHoweverManyEventsItHas() {
        adapter.write(IntStream.range(0, 500).mapToObj(i -> event("evt-" + i, "acme").build()).toList());

        assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isEqualTo(500);
        // xmin is the transaction that wrote a row, and here every statement is one
        assertThat(jdbc.queryForObject("SELECT count(DISTINCT xmin::text) FROM audit_events", Integer.class)).isEqualTo(1);
    }

    @Test
    void groupedCountersEqualCountingEachEventAfterReplaysAndAPartialPurge() {
        Instant start = Instant.parse("2026-01-01T22:00:00Z");
        var batch = IntStream.range(0, 500).mapToObj(i ->
                event("evt-" + i / 2, i % 2 == 0 ? "acme" : "globex")
                        .timestamp(start.plusSeconds(i * 20L))
                        .userId(i % 5 == 0 ? null : "u-" + i % 7)
                        .resource(i % 3 == 0 ? null : "r-" + i % 5)
                        .anomalous(i % 11 == 0)
                        .controls(List.of(new ComplianceControl("SOC2", "CC6.7"),
                                new ComplianceControl("SOC2", "CC7.2")))
                        .build()).toList();
        adapter.write(batch);
        adapter.write(batch);
        assertCountsMatchEvents();
        jdbc.update("DELETE FROM audit_events WHERE customer_id = 'acme' AND occurred_at < ?",
                Timestamp.from(start.plusSeconds(5400)));
        assertCountsMatchEvents();
    }

    private void assertCountsMatchEvents() {
        assertThat(jdbc.queryForList("""
                WITH expected AS (
                    SELECT customer_id, d.dimension, date_trunc(d.grain, occurred_at, 'UTC') AS bucket,
                           d.value, count(*) AS n
                    FROM audit_events e CROSS JOIN LATERAL audit_event_dimensions(
                        e.event_type, e.risk_level, e.anomalous, e.controls, e.user_id, e.resource) d
                    GROUP BY 1, 2, 3, 4
                )
                SELECT * FROM expected e FULL JOIN audit_event_counts c USING (customer_id, dimension, bucket, value)
                WHERE e.n IS DISTINCT FROM c.n
                """)).isEmpty();
    }

    @Test
    void twoCustomersCanUseTheSameEventId() {
        // Event ids come from the source - the collector agent hashes
        // (time, thread, statement), so two customers running the same query
        // at the same moment genuinely collide. Keyed on event_id alone the
        // second customer's event was silently swallowed by ON CONFLICT.
        adapter.write(List.of(event("shared", "acme").build(), event("shared", "globex").build()));

        assertThat(jdbc.queryForList("SELECT customer_id FROM audit_events WHERE event_id = 'shared'", String.class))
                .containsExactlyInAnyOrder("acme", "globex");
        assertThat(reusedIds()).isZero();
    }

    @Test
    void aRedeliveredEventIsOneRowAndNothingToReport() {
        AuditEvent event = event("evt-1", "acme").action("SELECT").build();
        adapter.write(List.of(event));

        adapter.write(List.of(event("evt-0", "acme").build(), event, event));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isEqualTo(2);
        assertThat(reusedIds()).isZero();
    }

    @Test
    void theFirstVersionOfAnEventStaysAndALaterOneIsReported(CapturedOutput log) {
        adapter.write(List.of(event("evt-1", "acme").resource("salaries").userId("mallory").build()));
        Map<String, Object> original = row("acme", "evt-1");

        adapter.write(List.of(event("evt-1", "acme").resource("lunch-menu").userId("nobody").build()));

        assertThat(row("acme", "evt-1")).isEqualTo(original);
        assertThat(reusedIds()).isEqualTo(1);
        assertThat(log.getOut()).contains("Quarantined 1 conflicting evidence reference")
                .doesNotContain("evt-1", "acme", "salaries", "mallory", "lunch-menu", "nobody");
    }

    @ParameterizedTest
    @ValueSource(strings = {"sourceId", "userId", "sessionId", "resource", "action", "query", "ipAddress", "userAgent", "location", "tags"})
    void aChangeOfAnythingTheSourceSaidIsReported(String field) {
        adapter.write(List.of(event("evt-1", "acme").build()));

        AuditEvent.Builder changed = event("evt-1", "acme");
        switch (field) {
            case "sourceId" -> changed.sourceId("other");
            case "userId" -> changed.userId("other");
            case "sessionId" -> changed.sessionId("other");
            case "resource" -> changed.resource("other");
            case "action" -> changed.action("other");
            case "query" -> changed.query("other");
            case "ipAddress" -> changed.ipAddress("other");
            case "userAgent" -> changed.userAgent("other");
            case "location" -> changed.location("other");
            default -> changed.tags(Map.of("source", "other"));
        }
        adapter.write(List.of(changed.build()));

        assertThat(reusedIds()).isEqualTo(1);
    }

    @Test
    void aMixedBatchPublishesOnlyFirstCommittedLinesAndQuarantinesDifferentProvenance() {
        AuditEvent first = event("same", "acme").sourceId("one").action("SELECT")
                .query("SELECT 'literal-marker'").rawLog("raw-marker").build();
        AuditEvent replay = first.toBuilder().riskLevel(RiskLevel.HIGH).anomalous(true)
                .tags(Map.of("risk.reason", "classification changed")).query("SELECT 'different value'").build();
        AuditEvent conflict = first.toBuilder().sourceId("two").timestamp(first.getTimestamp().plusSeconds(1)).build();
        AuditEvent other = first.toBuilder().customerId("other").build();
        AuditEvent last = event("another", "acme").sourceId("one").build();
        EvidenceBatch batch = EvidenceBatch.of(List.of(first, other, replay, conflict, conflict, last));
        adapter.writeEvidence(batch);
        adapter.writeEvidence(batch);

        assertThat(jdbc.queryForList("""
                SELECT customer_id || '/' || array_to_string(event_ids, ',')
                FROM event_publications WHERE acknowledged_at IS NULL ORDER BY customer_id
                """, String.class)).containsExactly("acme/same,another", "other/same");
        var winner = batch.lines().get(0);
        var rejected = batch.lines().get(3);
        assertThat(jdbc.queryForMap("""
                SELECT customer_id, event_id, source_id, evidence_key, evidence_sha256, canonical_key, canonical_sha256
                FROM event_conflicts
                """)).isEqualTo(Map.of("customer_id", "acme", "event_id", "same", "source_id", "two",
                "evidence_key", rejected.key(), "evidence_sha256", rejected.sha256(),
                "canonical_key", winner.key(), "canonical_sha256", winner.sha256()));
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM event_publications p
                CROSS JOIN LATERAL unnest(p.event_ids, p.evidence_keys, p.evidence_sha256) AS sent(id, key, digest)
                JOIN audit_events e ON (e.customer_id, e.event_id, e.evidence_key, e.evidence_sha256)
                    = (p.customer_id, sent.id, sent.key, sent.digest)
                WHERE p.xmin = e.xmin
                """, Integer.class)).isEqualTo(3);
        // Its own time, so that the period it is missing from can say so
        assertThat(jdbc.queryForObject("SELECT occurred_at FROM event_conflicts", Timestamp.class).toInstant())
                .isEqualTo(Instant.parse("2026-09-01T10:15:31.123456Z"));
        assertThat(jdbc.queryForObject("SELECT source_sha256 FROM event_conflicts", String.class))
                .isEqualTo(EvidenceJson.sourceDigest(rejected.event()));
        String payload = jdbc.queryForObject("""
                SELECT convert_from(payload, 'UTF8') FROM event_publications WHERE customer_id='acme'
                """, String.class);
        List<String> stored = new String(batch.objects().get(0).content(), java.nio.charset.StandardCharsets.UTF_8)
                .lines().toList();
        assertThat(payload).isEqualTo(stored.get(0) + "\n" + stored.get(4) + "\n")
                .doesNotContain("literal-marker", "raw-marker", "classification changed");
        assertCountsMatchEvents();
    }

    @Test
    void onlyGeneratedTimesCanDifferOnAnEquivalentReplay() {
        var generated = event("arrival", "acme").arrivalTimestamp(true).build();
        var explicit = event("explicit", "acme").build();
        adapter.write(List.of(generated, explicit));
        adapter.write(List.of(generated.toBuilder().timestamp(generated.getTimestamp().plusSeconds(120)).build(),
                generated.toBuilder().arrivalTimestamp(false).build(),
                explicit.toBuilder().timestamp(explicit.getTimestamp().plusNanos(1)).build()));
        assertThat(jdbc.queryForList("SELECT event_id FROM event_replays", String.class)).containsExactly("arrival");
        assertThat(jdbc.queryForList("SELECT event_id FROM event_conflicts", String.class))
                .containsExactlyInAnyOrder("arrival", "explicit");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isOne();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void concurrentSubmissionsSeeTheFirstCommitEvenWhenTheyHadToWait(boolean replay) throws Exception {
        var first = event("simultaneous", "acme").sourceId("verified").action("READ").build();
        var second = replay ? first : first.toBuilder().action("DROP").build();
        var tx = new TransactionTemplate(new DataSourceTransactionManager(writer.getDataSource()));
        CompletableFuture<Void> contender = tx.execute(status -> {
            adapter.write(List.of(first));
            assertThat(jdbc.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isZero();
            var attempt = CompletableFuture.runAsync(() -> adapter.write(List.of(second)));
            await().until(() -> jdbc.queryForObject("""
                    SELECT EXISTS (SELECT FROM pg_stat_activity
                     WHERE usename = 'writer' AND cardinality(pg_blocking_pids(pid)) > 0)
                    """, Boolean.class));
            return attempt;
        });
        contender.get(15, TimeUnit.SECONDS);
        assertThat(jdbc.queryForObject("SELECT action FROM audit_events", String.class)).isEqualTo("READ");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_conflicts", Integer.class)).isEqualTo(replay ? 0 : 1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isOne();
        assertCountsMatchEvents();
    }

    @Test
    void failedEnqueueRollsBackEventsAndCountersAndTheSameEvidenceCanBeRetried() {
        var batch = EvidenceBatch.of(List.of(event("retry", "acme").build()));
        jdbc.execute("ALTER TABLE event_publications ADD CONSTRAINT fail_enqueue CHECK (false)");
        try {
            assertThatThrownBy(() -> adapter.writeEvidence(batch)).isInstanceOf(DataAccessException.class);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isZero();
            assertThat(jdbc.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isZero();
            assertCountsMatchEvents();
        } finally {
            jdbc.execute("ALTER TABLE event_publications DROP CONSTRAINT fail_enqueue");
        }
        adapter.writeEvidence(batch);
        assertThat(row("acme", "retry")).containsEntry("evidence_key", batch.lines().get(0).key());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isOne();
    }

    @Test
    void retentionWaitsForPublicationAndDoesNotFreeAnIdentityForReuse() {
        var old = event("old", "acme").timestamp(Instant.now().minusSeconds(4 * 86400)).build();
        adapter.write(List.of(old));
        String purge = "SELECT purge_expired_events(now() - interval '2 days', 10)";
        assertThat(writer.queryForObject(purge, Integer.class)).isZero();
        assertThatThrownBy(() -> writer.update("UPDATE event_publications SET payload = NULL"))
                .isInstanceOf(DataAccessException.class);
        writer.update("""
                UPDATE event_publications SET attempts=1, lease_token=gen_random_uuid(),
                       lease_until=now()+interval '1 minute'
                """);
        writer.update("UPDATE event_publications SET acknowledged_at=now(), lease_token=NULL, lease_until=NULL");
        assertThat(writer.queryForObject("SELECT payload IS NULL FROM event_publications", Boolean.class)).isTrue();
        assertThat(writer.update("UPDATE event_publications SET acknowledged_at=NULL")).isZero();
        assertThat(writer.queryForObject(purge, Integer.class)).isOne();
        adapter.write(List.of(old, old.toBuilder().timestamp(Instant.now()).build()));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isOne();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_conflicts", Integer.class)).isOne();
        assertCountsMatchEvents();
    }

    @Test
    void reconciliationIsReadOnlyAndScopedToOneCustomer() {
        jdbc.execute("CREATE ROLE reconciler LOGIN PASSWORD 'local-fixture' IN ROLE auditflow_reconciliation");
        var reader = new JdbcTemplate(new DriverManagerDataSource(POSTGRES.getJdbcUrl(), "reconciler", "local-fixture"));
        for (String customer : List.of("acme", "other")) {
            var first = event("same", customer).build();
            adapter.write(List.of(first, first.toBuilder().sourceId("different").build(),
                    first.toBuilder().anomalous(true).build()));
        }
        assertThatThrownBy(() -> writer.queryForList("SELECT * FROM event_conflicts")).isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> reader.queryForList("SELECT payload FROM event_publications"))
                .isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> reader.update("DELETE FROM event_conflicts")).isInstanceOf(DataAccessException.class);
        for (String table : List.of("event_conflicts", "event_replays", "event_publications")) {
            String read = "SELECT customer_id FROM " + table;
            assertThat(reader.queryForList(read)).isEmpty();
            for (String customer : List.of("acme", "other", "unknown")) {
                new TransactionTemplate(new DataSourceTransactionManager(reader.getDataSource())).executeWithoutResult(tx -> {
                    reader.queryForObject("SELECT set_config('auditflow.customer_id', ?, true)", String.class, customer);
                    assertThat(reader.queryForList(read, String.class)).isEqualTo(
                            customer.equals("unknown") ? List.of() : List.of(customer));
                });
            }
        }
    }

    @Test
    void withinOneBatchTheFirstVersionWinsAsWell() {
        adapter.write(List.of(
                event("evt-1", "acme").action("DROP").build(),
                event("evt-1", "acme").action("SELECT").build(),
                event("evt-2", "acme").build()));

        assertThat(row("acme", "evt-1")).containsEntry("action", "DROP");
        assertThat(row("acme", "evt-2")).isNotNull();
        assertThat(reusedIds()).isEqualTo(1);
    }

    @Test
    void anEventThatIsOnlyJudgedDifferentlyIsNotADifferentEvent() {
        // the same event, sent again after an edit to the risk table
        adapter.write(List.of(event("evt-1", "acme").build()));

        adapter.write(List.of(event("evt-1", "acme").riskLevel(RiskLevel.HIGH).anomalous(true)
                .tags(Map.of("risk.reason", "A row that is new")).build()));

        assertThat(row("acme", "evt-1")).containsEntry("risk_level", "LOW");
        assertThat(reusedIds()).isZero();
    }

    @Test
    void aCollisionWithUnverifiableHistoryStaysUnpublishedAndUnattributed() {
        jdbc.update("INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type) VALUES ('evt-1', 'acme', now(), 'API_CALL')");

        adapter.write(List.of(event("evt-1", "acme").build()));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM event_publications", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM event_conflicts WHERE canonical_key IS NULL AND canonical_sha256 IS NULL
                """, Integer.class)).isOne();
    }

    @ParameterizedTest
    @ValueSource(strings = {"\u0000", "too long"})
    void aValuePostgresHasNoPlaceForIsAnIntegrityViolation(String text) {
        // which the error handler does not retry; see KafkaConsumerConfig
        AuditEvent event = event("evt-1", "acme").resource(text.equals("too long") ? "x".repeat(513) : text).build();

        assertThatThrownBy(() -> adapter.write(List.of(event))).isInstanceOf(DataIntegrityViolationException.class);
    }

    private static AuditEvent.Builder event(String eventId, String customerId) {
        return AuditEvent.builder().eventId(eventId).customerId(customerId)
                .timestamp(Instant.parse("2026-09-01T10:15:30.123456Z")).type(EventType.DATABASE_QUERY);
    }

    /** The columns that are not null, apart from the two timestamps. */
    private static Map<String, Object> row(String customerId, String eventId) {
        String json = jdbc.queryForObject("""
                SELECT jsonb_strip_nulls(to_jsonb(e) - 'occurred_at' - 'recorded_at' - 'source_sha256')::text
                FROM audit_events e
                WHERE customer_id = ? AND event_id = ?""", String.class, customerId, eventId);
        return AuditJson.mapper().readValue(json, Map.class);
    }

    private double reusedIds() {
        return registry.get(AuroraWriterAdapter.REUSED_IDS).counter().count();
    }
}

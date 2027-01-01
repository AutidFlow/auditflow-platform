package com.auditflow.enrichment;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.interfaces.DataSink;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import com.auditflow.enrichment.processors.ControlClassifier;
import com.auditflow.enrichment.processors.RiskTable;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.Ordered;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The whole service, from the raw topic to the evidence, the row and the
 * enriched topic, with a real Kafka, a real Postgres and an S3 that
 * enforces what the evidence relies on. Order, retries, offsets and
 * dead-lettering are what the pieces do together, so they are tested
 * together.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        // seconds, not the production ~40, so the suite stays quick
        "audit.enrichment.retry.initial-interval=50ms",
        "audit.enrichment.retry.max-interval=100ms",
        "audit.enrichment.retry.max-retries=2",
        "audit.retention.enabled=false",
        // a page of settings for every client the tests open
        "logging.level.org.apache.kafka=warn"
})
@Import(EnrichmentPipelineIntegrationTest.Checkpoints.class)
@DirtiesContext // Stop publication workers before Testcontainers removes their database.
@AutoConfigureMockMvc
@ExtendWith(OutputCaptureExtension.class)
class EnrichmentPipelineIntegrationTest {

    private static final String RAW = "audit-events";
    private static final String ENRICHED = "audit-events-enriched";
    private static final String DEAD = "audit-events.DLT";
    private static final String BUCKET = "auditflow-events";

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

    /**
     * A sink that can be told to fail on an event or to stop at one. There
     * is one between S3 and Postgres and one between Postgres and the
     * enriched topic, so a test can look around when an event is exactly
     * that far.
     */
    static class Checkpoint implements DataSink, Ordered {

        private final int order;
        private final Map<String, Integer> writes = new ConcurrentHashMap<>();
        private final Map<String, Integer> failures = new ConcurrentHashMap<>();
        private final Map<String, Stop> stops = new ConcurrentHashMap<>();

        Checkpoint(int order) {
            this.order = order;
        }

        record Stop(CountDownLatch reached, CountDownLatch released) {

            void awaitArrival() throws InterruptedException {
                assertThat(reached.await(30, TimeUnit.SECONDS)).isTrue();
            }

            void release() {
                released.countDown();
            }
        }

        Stop stopAt(String eventId) {
            Stop stop = new Stop(new CountDownLatch(1), new CountDownLatch(1));
            stops.put(eventId, stop);
            return stop;
        }

        void fail(String eventId, int times) {
            failures.put(eventId, times);
        }

        int writesOf(String eventId) {
            return writes.getOrDefault(eventId, 0);
        }

        @Override
        public void write(List<AuditEvent> events) {
            boolean failing = false;
            for (AuditEvent event : events) {
                writes.merge(event.getEventId(), 1, Integer::sum);
                Stop stop = stops.get(event.getEventId());
                if (stop != null) {
                    stop.reached().countDown();
                    try {
                        stop.released().await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                Integer left = failures.computeIfPresent(event.getEventId(), (id, times) -> times - 1);
                failing |= left != null && left >= 0;
            }
            if (failing) {
                throw new IllegalStateException("sink is unavailable (test)");
            }
        }

        @Override
        public String sinkName() {
            return "checkpoint-" + order;
        }

        @Override
        public int getOrder() {
            return order;
        }
    }

    @TestConfiguration
    static class Checkpoints {

        /** As ingestion-service declares it. */
        @Bean
        NewTopic declaredRawTopic() {
            return KafkaConnection.topic(RAW, 6, Duration.ofDays(1));
        }

        @Bean
        Checkpoint afterEvidence() {
            return new Checkpoint(15);
        }

        @Bean
        Checkpoint afterRow() {
            return new Checkpoint(25);
        }
    }

    @Autowired
    private Checkpoint afterEvidence;
    @Autowired
    private Checkpoint afterRow;
    @Autowired
    private JdbcTemplate jdbc;
    @Autowired
    private S3Client s3;
    @Autowired
    private KafkaConnection kafka;
    @Autowired
    private MeterRegistry meters;
    @LocalServerPort
    private int port;
    @Autowired
    private MockMvc mockMvc;
    @Autowired
    @Qualifier("publicationPublisher")
    private SmartLifecycle publisher;

    /** Every test has its own, so none of them sees another's events. */
    private final String customer = "customer-" + UUID.randomUUID().toString().substring(0, 8);

    @Test
    void uploadPrecedesAtomicPublicationAndTheOffsetAdvancesOnlyAfterAllSinksReturn() throws Exception {
        Checkpoint.Stop beforeRow = afterEvidence.stopAt(customer + "-1");
        Checkpoint.Stop beforeTopic = afterRow.stopAt(customer + "-1");

        RecordMetadata sent = publish(event("1").build()).get(0);

        beforeRow.awaitArrival();
        assertThat(evidence()).hasSize(1);
        assertThat(rows()).isEmpty();
        assertThat(inspector.queryForList("SELECT id FROM event_publications WHERE customer_id=?", customer)).isEmpty();
        assertThat(enriched()).isEmpty();
        beforeRow.release();

        beforeTopic.awaitArrival();
        assertThat(rows()).containsExactly(customer + "-1");
        // Dispatch can start as soon as the storage transaction commits.
        assertThat(inspector.queryForList("""
                SELECT unnest(event_ids) FROM event_publications WHERE customer_id=?
                """, String.class, customer)).containsExactly(customer + "-1");
        assertThat(committed(sent)).isLessThanOrEqualTo(sent.offset());
        beforeTopic.release();

        await().untilAsserted(() -> assertThat(enriched()).hasSize(1));
        await().untilAsserted(() -> assertThat(committed(sent)).isGreaterThan(sent.offset()));
        // The topic was new and nothing in it has expired
        assertThat(inspector.queryForList("SELECT to_at FROM processing_interruptions WHERE reason = 'RECORDS_EXPIRED'")).isEmpty();
    }

    @Test
    void restartBeforeSendAndAfterBrokerAcknowledgementPreservesTheFirstVersionAndOrder() throws Exception {
        String another = customer + "-other";
        var first = event("shared").resource("first").build();
        var other = first.toBuilder().customerId(another).resource("other").build();
        var later = event("later").build();
        publisher.stop();
        try {
            RecordMetadata raw = publish(first).get(0);
            await().until(() -> committed(raw) > raw.offset());
            publish(first, first.toBuilder().resource("changed").build(), other, later);
            await().until(() -> rows().size() == 2 && inspector.queryForObject("""
                    SELECT count(*) FROM event_conflicts WHERE customer_id = ?
                    """, Integer.class, customer) == 1);
            assertThat(everythingOn(ENRICHED)).isEmpty();
            assertThat(inspector.queryForList("""
                    SELECT attempts FROM event_publications WHERE customer_id = ? ORDER BY id
                    """, Integer.class, customer)).containsExactly(0, 0);

            // Refuse only this synthetic customer's receipt commit, after Kafka has answered.
            inspector.execute("""
                    ALTER TABLE event_publications ADD CONSTRAINT interrupt_settlement
                    CHECK (acknowledged_at IS NULL OR customer_id <> '%s') NOT VALID
                    """.formatted(customer));
            try {
                publisher.start();
                await().until(() -> everythingOn(ENRICHED).size() == 1 && everythingOn(ENRICHED, another).size() == 1);
                publisher.stop();
                assertThat(inspector.queryForList("""
                        SELECT attempts FROM event_publications
                        WHERE customer_id = ? AND acknowledged_at IS NULL AND payload IS NOT NULL ORDER BY id
                        """, Integer.class, customer)).containsExactly(1, 0);
            } finally {
                inspector.execute("ALTER TABLE event_publications DROP CONSTRAINT interrupt_settlement");
            }
        } finally {
            if (!publisher.isRunning()) {
                publisher.start();
            }
        }

        // Wait through a real lease expiry. The second batch must stay behind the interrupted first one.
        await().atMost(Duration.ofSeconds(45)).until(() -> inspector.queryForObject("""
                SELECT count(*) FROM event_publications WHERE customer_id IN (?, ?)
                  AND acknowledged_at IS NOT NULL AND payload IS NULL AND lease_token IS NULL
                """, Integer.class, customer, another) == 3);
        assertThat(inspector.queryForList("""
                SELECT attempts FROM event_publications WHERE customer_id = ? ORDER BY id
                """, Integer.class, customer)).containsExactly(2, 1);
        publisher.stop();
        publisher.start();
        assertThat(enriched()).extracting(AuditEvent::getEventId)
                .containsExactly(first.getEventId(), first.getEventId(), later.getEventId());
        var mine = everythingOn(ENRICHED);
        var theirs = everythingOn(ENRICHED, another);
        assertThat(theirs).hasSize(1);
        assertThat(mine.get(0).value()).isEqualTo(mine.get(1).value());
        assertThat(AuditJson.mapper().readValue(mine.get(0).value(), AuditEvent.class).getResource()).isEqualTo("first");
        for (var record : List.of(mine.get(0), mine.get(1), mine.get(2), theirs.get(0))) {
            var event = AuditJson.mapper().readValue(record.value(), AuditEvent.class);
            assertThat(event.getCustomerId()).isEqualTo(record.key());
            String key = inspector.queryForObject("""
                    SELECT evidence_key FROM audit_events WHERE customer_id = ? AND event_id = ?
                    """, String.class, record.key(), event.getEventId());
            String stored = s3.getObjectAsBytes(r -> r.bucket(BUCKET).key(key)).asUtf8String();
            assertThat(stored.lines()).contains(new String(record.value(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void anUnprovenObjectCollisionNeverCommitsOrPublishesTheIntendedLine() {
        var raw = event("collision").build();
        var expected = new ControlClassifier().process(new RiskTable().process(raw));
        String line = new String(EvidenceJson.line(expected), StandardCharsets.UTF_8);
        String key = "customer_id=" + customer + "/day=2026-09-01/"
                + EvidenceJson.sha256((line + "\n").getBytes(StandardCharsets.UTF_8)) + ".jsonl";
        s3.putObject(r -> r.bucket(BUCKET).key(key), RequestBody.fromString("unrelated bytes"));
        publish(raw);
        await().untilAsserted(() -> assertThat(deadLettered()).hasSize(1));
        assertThat(evidence()).singleElement().extracting(Evidence::content).isEqualTo("unrelated bytes");
        assertThat(rows()).isEmpty();
        assertThat(inspector.queryForList("SELECT id FROM event_publications WHERE customer_id=?", customer)).isEmpty();
        assertThat(enriched()).isEmpty();
    }

    @Test
    void onlyTheCommittedLineIsAcknowledgedEvenAfterRawReplay() {
        var tags = new LinkedHashMap<String, String>();
        tags.put("z", "caf\u00e9");
        tags.put("a", "multi\nline");
        AuditEvent first = event("1").tags(tags).query("SELECT 'private-marker'").build();
        afterRow.fail(first.getEventId(), 1);
        publish(first);
        await().untilAsserted(() -> assertThat(afterRow.writesOf(first.getEventId())).isGreaterThan(1));
        await().untilAsserted(() -> assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM event_publications
                WHERE customer_id = ? AND acknowledged_at IS NOT NULL AND payload IS NULL
                  AND attempts = 1 AND lease_token IS NULL AND lease_until IS NULL
                """, Integer.class, customer)).isOne());

        var records = everythingOn(ENRICHED);
        assertThat(records).hasSize(1);
        assertThat(records.get(0).headers().toArray()).isEmpty();
        String sent = new String(records.get(0).value(), StandardCharsets.UTF_8);
        assertThat(sent).doesNotContain("raw log line", "private-marker");
        assertThat(evidence()).singleElement().extracting(Evidence::content).isEqualTo(sent + "\n");
    }

    @Test
    void legacyRawLogsAndSqlLiteralsStayOutOfEverySinkWhileSourceIdentitySurvives(CapturedOutput log) {
        publish(event("1").sourceId("approved-source").query("SELECT 'literal-marker', doc #>> '{key,\nliteral-marker}'")
                .type(EventType.DATA_EXPORT).action("EXPORT").tags(Map.of("source", "crm")).build());

        AuditEvent enriched = await().until(this::enriched, events -> events.size() == 1).get(0);
        assertThat(enriched.getRiskLevel()).isEqualTo(RiskLevel.HIGH);
        assertThat(enriched.isAnomalous()).isTrue();
        assertThat(enriched.getTags()).isEqualTo(Map.of("source", "crm", "risk.reason", "Data was exported"));
        // the second of these only because the risk table had already called it anomalous
        assertThat(enriched.getControls())
                .contains(new ComplianceControl("SOC2", "CC6.7"), new ComplianceControl("SOC2", "CC7.2"));
        assertThat(enriched.getRawLog()).isNull();
        assertThat(enriched.getQuery()).isEqualTo("SELECT ?, doc ?");
        assertThat(enriched.getSourceId()).isEqualTo("approved-source");

        String row = inspector.queryForObject("SELECT to_jsonb(e)::text FROM audit_events e WHERE customer_id = ?", String.class, customer);
        assertThat(row).contains("HIGH", "Data was exported", "SOC2:CC7.2", "approved-source", "SELECT ?")
                .doesNotContain("raw log line", "literal-marker");
        assertThat(evidence().get(0).content()).contains("Data was exported", "approved-source", "SELECT ?")
                .doesNotContain("raw log line", "literal-marker");
        assertThat(log.getAll()).doesNotContain("raw log line", "literal-marker");
    }

    @Test
    void aRowNamesTheObjectAndTheLineThatProveIt() throws Exception {
        // two days, so two objects, and more than one line in each
        List<AuditEvent> events = IntStream.range(0, 10).mapToObj(i -> event(String.valueOf(i))
                .timestamp(Instant.parse("2026-09-01T12:00:00Z").plus(Duration.ofDays(i % 2)))
                .query("SELECT 'caf\u00e9' \\ \"" + i + "\"").build()).toList();
        publish(events.toArray(AuditEvent[]::new));
        await().untilAsserted(() -> assertThat(rows()).hasSize(10));

        for (Map<String, Object> row : jdbc.queryForList(
                "SELECT event_id, evidence_key, evidence_sha256 FROM audit_events WHERE customer_id = ?", customer)) {
            String key = (String) row.get("evidence_key");
            byte[] object = s3.getObjectAsBytes(request -> request.bucket(BUCKET).key(key)).asByteArray();

            // as EvidenceBatch tells an auditor to do it
            POSTGRES.copyFileToContainer(Transferable.of(object), "/tmp/object.jsonl");
            ExecResult result = POSTGRES.execInContainer("sh", "-c", """
                    cd /tmp
                    sha256sum object.jsonl
                    while IFS= read -r line; do printf '%s' "$line" | sha256sum; done < object.jsonl
                    """);
            List<String> digests = result.getStdout().lines().map(line -> line.substring(0, 64)).toList();

            assertThat(key).endsWith("/" + digests.get(0) + ".jsonl");
            int line = digests.subList(1, digests.size()).indexOf((String) row.get("evidence_sha256"));
            assertThat(new String(object, StandardCharsets.UTF_8).lines().toList().get(line))
                    .contains("\"eventId\":\"" + row.get("event_id") + "\"");
        }
    }

    @Test
    void anIdThatIsPostedAgainWithOtherContentChangesNeitherTheRowNorItsEvidence(CapturedOutput log) {
        publish(event("1").resource("salaries").build());
        await().untilAsserted(() -> assertThat(enriched()).hasSize(1));
        Map<String, Object> row = inspector.queryForMap("SELECT * FROM audit_events WHERE customer_id = ?", customer);
        List<Evidence> evidence = evidence();

        publish(event("1").resource("lunch-menu").build(), event("1").resource("salaries").build());
        await().untilAsserted(() -> assertThat(inspector.queryForObject("""
                SELECT count(*) FROM event_conflicts WHERE customer_id=?
                """, Integer.class, customer)).isOne());
        assertThat(inspector.queryForList("""
                SELECT unnest(event_ids) FROM event_publications WHERE customer_id=?
                """, String.class, customer)).containsExactly(customer + "-1");
        assertThat(enriched()).extracting(AuditEvent::getResource).containsExactly("salaries");
        assertThat(inspector.queryForMap("SELECT * FROM audit_events WHERE customer_id = ?", customer)).isEqualTo(row);
        // the second version is kept as well, next to the first
        assertThat(evidence()).hasSizeGreaterThanOrEqualTo(2).containsAll(evidence);
        await().untilAsserted(() -> assertThat(log.getOut()).contains("Quarantined 1 conflicting evidence reference"));
    }

    @Test
    void whatCannotBeStoredIsDeadLetteredAndEverythingAroundItArrivesInOrder() {
        List<ProducerRecord<String, byte[]>> records = new ArrayList<>();
        List<String> good = new ArrayList<>();
        for (int i = 0; i < 400; i++) {
            if (i == 100) {
                records.add(new ProducerRecord<>(RAW, customer, "private-malformed".getBytes(StandardCharsets.UTF_8)));
            } else if (i == 250) {
                // A NUL in an ordinary field survives SQL redaction but cannot enter Postgres.
                records.add(record(event("poison").resource("\u0000")
                        .query("SELECT doc #>> '{key,\nliteral-marker}'").build()));
            } else {
                records.add(record(event(String.valueOf(i)).build()));
                good.add(customer + "-" + i);
            }
        }

        records.get(250).headers().add("private-header", "private-content".getBytes(StandardCharsets.UTF_8));
        RecordMetadata malformed = publish(records).get(100);

        await().untilAsserted(() -> assertThat(enriched()).hasSize(398));
        assertThat(enriched()).extracting(AuditEvent::getEventId).isEqualTo(good);
        assertThat(rows()).containsExactlyInAnyOrderElementsOf(good);
        await().untilAsserted(() -> assertThat(deadLettered()).hasSize(1));
        // Its key names the customer, and that proves nothing
        ConsumerRecord<String, byte[]> nobodys = everythingOn(DEAD, null).stream()
                .filter(letter -> letter.partition() == malformed.partition()
                        && ByteBuffer.wrap(letter.headers().lastHeader("kafka_dlt-original-offset").value()).getLong() == malformed.offset())
                .findFirst().orElseThrow();
        List<ConsumerRecord<String, byte[]>> letters = List.of(nobodys, deadLettered().get(0));
        assertThat(new String(letters.get(0).value(), StandardCharsets.UTF_8)).isEqualTo("{\"replayable\":false}");
        assertThat(new String(letters.get(1).value(), StandardCharsets.UTF_8))
                .contains(customer + "-poison", "SELECT doc ?");
        for (ConsumerRecord<String, byte[]> letter : letters) {
            assertThat(new String(letter.value(), StandardCharsets.UTF_8))
                    .doesNotContain("raw log line", "private-content", "private-malformed", "literal-marker");
            assertThat(header(letter, "kafka_dlt-original-topic")).isEqualTo(RAW);
            assertThat(letter.headers()).extracting(h -> h.key()).containsExactly(
                    "kafka_dlt-original-topic", "kafka_dlt-original-partition", "kafka_dlt-original-offset");
        }
        // hundreds of events, and nothing like as many objects
        assertThat(evidence()).hasSizeLessThan(60).allSatisfy(object ->
                assertThat(object.content()).doesNotContain("raw log line", "private-content", "literal-marker"));
    }

    @Test
    void whatPostgresWillNeverTakeIsTriedOnceAndNotQuotedInTheLog(CapturedOutput log) {
        publish(event("1").tags(Map.of("note", "secret of " + customer + "\u0000")).build());

        await().untilAsserted(() -> assertThat(deadLettered()).hasSize(1));
        assertThat(afterEvidence.writesOf(customer + "-1")).isEqualTo(1);
        assertThat(log.getOut()).contains("Dead-lettering audit-events-").doesNotContain("secret of " + customer);
    }

    @Test
    void aSinkThatFailsTwiceAndThenWorksLosesNothing() {
        afterEvidence.fail(customer + "-50", 2);

        publish(IntStream.range(0, 100).mapToObj(i -> event(String.valueOf(i)).build()).toArray(AuditEvent[]::new));

        await().untilAsserted(() -> assertThat(rows()).hasSize(100));
        await().untilAsserted(() -> assertThat(enriched()).hasSize(100));
        assertThat(deadLettered()).isEmpty();
    }

    @Test
    void anEventASinkNeverTakesIsRetriedThenDeadLetteredAndHoldsUpNoOther(CapturedOutput log) {
        afterEvidence.fail(customer + "-1", Integer.MAX_VALUE);

        String truncated = "SELECT 'it\\'s private_marker";
        String mixed = "SELECT E'it\\'s', 'C:\\', 'private_marker'";
        publish(event("0").query(truncated).build(), event("1").query(mixed).build(), event("2").query(mixed).build());

        await().untilAsserted(() -> assertThat(deadLettered()).hasSize(1));
        assertThat(new String(deadLettered().get(0).value(), StandardCharsets.UTF_8))
                .contains(customer + "-1", "SELECT ?").doesNotContain("private_marker");
        await().untilAsserted(() -> assertThat(rows()).containsExactlyInAnyOrder(customer + "-0", customer + "-2"));
        assertThat(inspector.queryForObject("SELECT query FROM audit_events WHERE customer_id=? AND event_id=?",
                String.class, customer, customer + "-0")).isEqualTo("SELECT ?");
        assertThat(inspector.queryForObject("SELECT query FROM audit_events WHERE customer_id=? AND event_id=?",
                String.class, customer, customer + "-2")).isEqualTo("SELECT ?");
        assertThat(evidence()).isNotEmpty().allSatisfy(object ->
                assertThat(object.content()).doesNotContain("private_marker"));
        assertThat(log.getAll()).doesNotContain("private_marker");
        // at least the first attempt and both retries
        assertThat(afterEvidence.writesOf(customer + "-1")).isGreaterThanOrEqualTo(3);
        assertThat(meters.get("auditflow.enrichment.events").tag("result", "dead_lettered").counter().count()).isPositive();
    }

    /**
     * What a source may send can cost more than an ordinary batch, but never
     * so much that the partition stops: a batch that misses its deadline is
     * not given up on. Every day is an object of its own.
     */
    @Test
    void theWidestBatchThatIntakeAcceptsLetsTheNextCustomerThrough() {
        String longest = "\ud83d\ude00".repeat(2000);
        Instant now = Instant.now();
        List<ProducerRecord<String, byte[]>> batch = new ArrayList<>(IntStream.range(0, 500).mapToObj(i -> record(0,
                event(String.valueOf(i)).timestamp(now.minus(Duration.ofDays(i % 399))).query(longest).rawLog(null)
                        .resource(longest.substring(0, 512)).userAgent(longest.substring(0, 512)).action(longest.substring(0, 128))
                        .userId(longest.substring(0, 64)).sessionId(longest.substring(0, 64)).build())).toList());
        String next = customer + "-next";
        batch.add(record(0, event("next").customerId(next).build()));
        publish(batch);

        await().untilAsserted(() -> assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM audit_events WHERE customer_id = ?", Integer.class, next)).isEqualTo(1));
        assertThat(rows()).hasSize(500);
        assertThat(deadLettered()).isEmpty();
    }

    @Test
    void anEventThatIsStuckHoldsUpOnlyTheConsumerThatHasIt() throws Exception {
        String other = customer + "-elsewhere";
        Checkpoint.Stop stuck = afterEvidence.stopAt(customer + "-1");
        publish(List.of(record(0, event("1").build())));
        stuck.awaitArrival();

        // the first and the last of 6 partitions belong to different consumers
        publish(List.of(record(5, event("2").customerId(other).build())));

        await().untilAsserted(() -> assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM audit_events WHERE customer_id = ?", Integer.class, other)).isEqualTo(1));
        assertThat(rows()).isEmpty();
        stuck.release();
        await().untilAsserted(() -> assertThat(rows()).hasSize(1));
    }

    @Test
    void theDashboardsCountersAgreeWithTheRowsWhateverHappenedOnTheWay() {
        afterRow.fail(customer + "-3", 1);
        publish(event("1").build(), event("1").build(), event("1").action("OTHER").build(),
                event("2").type(EventType.DATA_EXPORT).userId("u-1").resource("customers").build(),
                event("3").type(EventType.PERMISSION_CHANGE).action("AUDIT_CONFIG_CHANGE").build(),
                event("4").resource("\u0000").build());
        await().untilAsserted(() -> assertThat(rows()).hasSize(3));
        await().untilAsserted(() -> assertThat(deadLettered()).hasSize(1));

        String fromRows = """
                SELECT d.dimension, date_trunc(d.grain, e.occurred_at, 'UTC'), d.value, count(*)
                FROM audit_events e CROSS JOIN LATERAL audit_event_dimensions(
                    e.event_type, e.risk_level, e.anomalous, e.controls, e.user_id, e.resource) d
                WHERE e.customer_id = ? GROUP BY 1, 2, 3""";
        String counters = "SELECT dimension, bucket, value, n FROM audit_event_counts WHERE customer_id = ?";

        assertThat(inspector.queryForList(counters, customer)).hasSizeGreaterThan(10);
        assertThat(inspector.queryForList("(" + counters + ") EXCEPT (" + fromRows + ")", customer, customer)).isEmpty();
        assertThat(inspector.queryForList("(" + fromRows + ") EXCEPT (" + counters + ")", customer, customer)).isEmpty();
    }

    @Test
    void theBacklogAlarmHasSomethingToRead() {
        publish(event("1").build());

        await().untilAsserted(() -> assertThat(meters.get("kafka.consumer.fetch.manager.records.lag.max")
                .tag("consumer.group", "enrichment-service").gauge().value()).isNotNaN());
    }

    /**
     * The probes as ECS and the on-call human will see them: listeners
     * running and both dependencies reachable, so liveness and readiness
     * are UP - and say nothing else, because show-details is never.
     */
    @Test
    void livenessAndReadinessAreUpWhileListenersRunAndDependenciesAnswer() throws Exception {
        mockMvc.perform(get("/actuator/health/liveness"))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"status\":\"UP\"}", true));
        // It can still tell of an outage in the test before
        await().untilAsserted(() -> mockMvc.perform(get("/actuator/health/readiness"))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"status\":\"UP\"}", true)));
    }

    /** Anybody who reaches the port can send these. Here there is nothing to take but the thread of the next probe. */
    @ParameterizedTest
    @CsvSource({"GET, /actuator/health/readiness, application/json", "POST, /actuator, multipart/form-data; boundary=b",
            "POST, /x, multipart/form-data; boundary=b", "PUT, /x, application/x-www-form-urlencoded"})
    void bodiesThatNeverEndDoNotKeepTheNextProbeWaiting(String method, String path, String type) throws Exception {
        List<Socket> open = new ArrayList<>();
        try {
            for (int i = 0; i < 300; i++) {
                Socket socket = new Socket("localhost", port);
                open.add(socket);
                socket.getOutputStream().write((method + " " + path + " HTTP/1.1\r\nHost: localhost\r\n"
                        + "Content-Type: " + type + "\r\nContent-Length: 500\r\n\r\n{").getBytes(StandardCharsets.US_ASCII));
            }
            Thread.sleep(1_000);
            var liveness = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/liveness"))
                    .timeout(Duration.ofSeconds(3)).build();
            assertThat(HttpClient.newHttpClient().send(liveness, HttpResponse.BodyHandlers.discarding()).statusCode())
                    .isEqualTo(200);
        } finally {
            for (Socket socket : open) {
                socket.close();
            }
        }
    }

    private AuditEvent.Builder event(String suffix) {
        return AuditEvent.builder().eventId(customer + "-" + suffix).customerId(customer)
                .timestamp(Instant.parse("2026-09-01T12:00:00Z"))
                .type(EventType.DATABASE_QUERY).action("SELECT").rawLog("raw log line");
    }

    private static ProducerRecord<String, byte[]> record(AuditEvent event) {
        return record(null, event);
    }

    private static ProducerRecord<String, byte[]> record(Integer partition, AuditEvent event) {
        return new ProducerRecord<>(RAW, partition, event.getCustomerId(), AuditJson.mapper().writeValueAsBytes(event));
    }

    private List<RecordMetadata> publish(AuditEvent... events) {
        return publish(List.of(events).stream().map(EnrichmentPipelineIntegrationTest::record).toList());
    }

    private static List<RecordMetadata> publish(List<ProducerRecord<String, byte[]>> records) {
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringSerializer(), new ByteArraySerializer())) {
            return records.stream().map(producer::send).toList().stream().map(sent -> {
                try {
                    return sent.get();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }).toList();
        }
    }

    private List<String> rows() {
        return jdbc.queryForList("SELECT event_id FROM audit_events WHERE customer_id = ?", String.class, customer);
    }

    record Evidence(S3Object object, String content) {
    }

    private List<Evidence> evidence() {
        return s3.listObjectsV2(request -> request.bucket(BUCKET).prefix("customer_id=" + customer + "/")).contents().stream()
                .map(object -> new Evidence(object,
                        s3.getObjectAsBytes(request -> request.bucket(BUCKET).key(object.key())).asUtf8String()))
                .toList();
    }

    private List<AuditEvent> enriched() {
        return everythingOn(ENRICHED).stream()
                .map(record -> AuditJson.mapper().readValue(record.value(), AuditEvent.class))
                .toList();
    }

    private List<ConsumerRecord<String, byte[]>> deadLettered() {
        return everythingOn(DEAD);
    }

    /** What this test's customer has on a topic by now. */
    private List<ConsumerRecord<String, byte[]>> everythingOn(String topic) {
        return everythingOn(topic, customer);
    }

    private List<ConsumerRecord<String, byte[]>> everythingOn(String topic, String tenant) {
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(info -> new TopicPartition(info.topic(), info.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
            while (end.entrySet().stream().anyMatch(entry -> consumer.position(entry.getKey()) < entry.getValue())) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            return records.stream().filter(record -> Objects.equals(tenant, record.key())).toList();
        }
    }

    /** The offset the service would start from if it were restarted now. */
    private long committed(RecordMetadata record) throws Exception {
        try (Admin admin = Admin.create(kafka.adminProperties())) {
            OffsetAndMetadata offset = admin.listConsumerGroupOffsets("enrichment-service")
                    .partitionsToOffsetAndMetadata().get().get(new TopicPartition(RAW, record.partition()));
            return offset == null ? 0 : offset.offset();
        }
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}

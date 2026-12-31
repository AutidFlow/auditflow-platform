package com.auditflow.enrichment;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * How many stored events may wait for publication, and what happens to the
 * next ones: they stay on the raw topic, where intake counts them and
 * refuses more before it accepts them.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
        "audit.enrichment.publication.max-waiting-per-customer=10",
        "audit.enrichment.publication.max-waiting=25",
        "audit.enrichment.publication.max-age=1h",
        "audit.enrichment.publication.max-batches-after-failed-check=12",
        "audit.enrichment.publication.max-waiting-per-customer-after-failed-check=60",
        "audit.enrichment.publication.max-waiting-after-failed-check=120",
        "audit.enrichment.publication.report-interval=200ms",
        "audit.enrichment.retry.initial-interval=50ms",
        "audit.enrichment.retry.max-interval=100ms",
        "audit.enrichment.retry.max-retries=2",
        "audit.retention.enabled=false",
        "logging.level.org.apache.kafka=warn"
})
@Import(EnrichmentPipelineIntegrationTest.Checkpoints.class)
@DirtiesContext
@ExtendWith(OutputCaptureExtension.class)
class PublicationLimitsIntegrationTest {

    private static final String RAW = "audit-events";
    private static final String ENRICHED = "audit-events-enriched";
    private static final int CONSUMERS = 2;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1");

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    @Container
    static final S3Container S3 = new S3Container();

    private static JdbcTemplate owner;

    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        owner = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", () -> "writer");
        registry.add("spring.datasource.password", () -> "local-fixture");
        registry.add("audit.storage.s3.endpoint", S3::endpoint);
    }

    @Autowired
    @Qualifier("publicationPublisher")
    private SmartLifecycle publisher;
    @Autowired
    private KafkaConnection kafka;
    @Autowired
    private MeterRegistry meters;

    /** Every test has its own customers. */
    private final String run = UUID.randomUUID().toString().substring(0, 8);
    private final String large = "large-" + run;
    private final String small = "small-" + run;

    @AfterEach
    void publishTheRest() {
        repair();
        if (!publisher.isRunning()) {
            publisher.start();
        }
        // What one test leaves on the raw topic would take the room of the next
        await().atMost(Duration.ofSeconds(60)).until(() -> everythingIsRead() && waitingInTotal() == 0);
    }

    @Test
    void theEventsBeyondACustomersLimitStayOnTheRawTopicAndNobodyElsesPartitionIsHeld() throws Exception {
        String neighbour = "neighbour-" + run;
        publisher.stop();
        List<RecordMetadata> sent = send(0, events(large, 0, 30));
        send(0, events(neighbour, 0, 1));
        // The same consumer reads this partition
        send(1, events(small, 0, 5));

        await().until(() -> stored(small) == 5);
        await().until(() -> stored(large) == 10);
        await().untilAsserted(() -> assertThat(held()).isEqualTo(1));
        send(1, events(small, 5, 2));
        await().until(() -> stored(small) == 7);
        // Several checks later nothing more was stored, and intake can see what is left
        Thread.sleep(1_500);
        assertThat(stored(large)).isEqualTo(10);
        assertThat(stored(neighbour)).as("it shares the partition and comes later").isZero();
        assertThat(committed(0)).isEqualTo(sent.get(10).offset());
        assertThat(waiting()).isEqualTo(17);

        publisher.start();
        await().atMost(Duration.ofSeconds(30)).until(() -> stored(large) == 30 && stored(neighbour) == 1);
        await().untilAsserted(() -> assertThat(published(large)).containsExactlyElementsOf(ids(0, 30)));
        await().untilAsserted(() -> assertThat(held()).isZero());
        assertThat(owner.queryForObject("SELECT count(*) FROM set_aside_events", Integer.class)).isZero();
    }

    @Test
    void allCustomersTogetherStayWithinTheTotalAndEachGetsAShare() throws Exception {
        publisher.stop();
        for (int partition = 0; partition < 6; partition++) {
            send(partition, events(run + "-" + partition, 0, 30));
        }

        // A partition is held before the events that were admitted with it are stored
        await().untilAsserted(() -> assertThat(held()).isEqualTo(6));
        await().until(() -> waitingInTotal() >= 20);
        Thread.sleep(1_000);
        // Both consumers can take the same room at the same moment, once
        assertThat(waitingInTotal()).isBetween(20, CONSUMERS * 25);
        assertThat(owner.queryForList("""
                SELECT sum(cardinality(event_ids)) FROM event_publications WHERE acknowledged_at IS NULL GROUP BY customer_id
                """, Integer.class)).allMatch(events -> events <= 10);

        publisher.start();
        await().atMost(Duration.ofSeconds(30)).until(() -> IntStream.range(0, 6).allMatch(i -> stored(run + "-" + i) == 30));
        for (int partition = 0; partition < 6; partition++) {
            String customer = run + "-" + partition;
            await().untilAsserted(() -> assertThat(published(customer)).containsExactlyElementsOf(ids(0, 30)));
        }
    }

    @Test
    void aCustomerWhoseOldestEventWaitsTooLongGetsNoMoreStoredBehindIt() throws Exception {
        publisher.stop();
        send(1, events(large, 0, 1));
        await().until(() -> stored(large) == 1);
        // The guard of the table lets nobody change the time of a batch
        owner.execute("ALTER TABLE event_publications DISABLE TRIGGER protect_publication");
        owner.update("UPDATE event_publications SET created_at = now() - interval '2 hours' WHERE customer_id = ?", large);
        owner.execute("ALTER TABLE event_publications ENABLE TRIGGER protect_publication");

        send(1, events(large, 1, 1));
        send(4, events(small, 0, 1));
        await().until(() -> stored(small) == 1);
        await().untilAsserted(() -> assertThat(held()).isEqualTo(1));
        Thread.sleep(1_000);
        assertThat(stored(large)).isEqualTo(1);
        assertThat(meters.get("auditflow.enrichment.publication.oldest").gauge().value()).isGreaterThan(7_000);

        publisher.start();
        await().until(() -> stored(large) == 2);
        await().untilAsserted(() -> assertThat(published(large)).containsExactlyElementsOf(ids(0, 2)));
    }

    /** Somebody has to repair the evidence. Until then only the customer whose it is may notice. */
    @Test
    void aBatchThatFailsItsCheckStaysVisibleAndHoldsNobodyUp(CapturedOutput log) throws Exception {
        String neighbour = "neighbour-" + run;
        publisher.stop();
        send(2, events(large, 0, 3));
        await().until(() -> stored(large) == 3);
        owner.execute("CREATE TABLE taken AS SELECT * FROM audit_events WHERE customer_id = '" + large + "' AND event_id = '1'");
        owner.update("DELETE FROM audit_events WHERE customer_id = ? AND event_id = '1'", large);
        publisher.start();
        await().untilAsserted(() -> assertThat(meters.get("auditflow.enrichment.publication.unverified").gauge().value()).isEqualTo(1));

        // More than the customer may have waiting otherwise, and more than all may have together
        send(2, events(large, 3, 30));
        send(2, events(neighbour, 0, 1));
        await().until(() -> stored(large) == 32 && stored(neighbour) == 1);
        await().untilAsserted(() -> assertThat(published(neighbour)).containsExactly("0"));
        send(3, events(small, 0, 8));
        await().untilAsserted(() -> assertThat(published(small)).containsExactlyElementsOf(ids(0, 8)));
        assertThat(published(large)).isEmpty();
        assertThat(waiting()).as("they take no room from the others").isLessThanOrEqualTo(8);
        assertThat(log.getOut()).contains("failed its check").doesNotContain("raw log line");

        // Without a repair even this has an end
        int next = 33;
        while (batches(large) < 12) {
            int before = batches(large);
            send(2, events(large, next++, 1));
            await().until(() -> batches(large) > before);
        }
        send(2, events(large, next, 1));
        send(2, events(neighbour, 1, 1));
        await().untilAsserted(() -> assertThat(held()).isEqualTo(1));
        Thread.sleep(1_000);
        assertThat(batches(large)).isEqualTo(12);
        assertThat(stored(neighbour)).isEqualTo(1);
        assertThat(owner.queryForObject("SELECT count(*) FROM event_publications WHERE customer_id = ? AND acknowledged_at IS NOT NULL",
                Integer.class, large)).as("never acknowledged").isZero();

        owner.execute("INSERT INTO audit_events SELECT * FROM taken");
        owner.execute("DROP TABLE taken");
        int last = next;
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(published(large)).containsExactlyElementsOf(ids(0, last + 1)));
        await().until(() -> stored(neighbour) == 2);
        await().untilAsserted(() -> assertThat(meters.get("auditflow.enrichment.publication.unverified").gauge().value()).isZero());
    }

    /** What a failed batch holds back has limits of its own, which nobody else has to share. */
    @Test
    void theEventsBehindFailedBatchesAreCountedAndLimitedPerCustomerAndForAllOfThem() throws Exception {
        String second = "second-" + run, neighbour = "neighbour-" + run;
        failCheck(2, large);
        for (int first = 1; first < 41; first += 10) {
            send(2, events(large, first, 10));
        }
        send(2, events(neighbour, 0, 1));
        await().until(() -> waitingOf(large) == 41 && stored(neighbour) == 1);
        await().untilAsserted(() -> assertThat(gauge("blocked")).isEqualTo(41));
        assertThat(gauge("blocked.oldest")).isGreaterThan(0);
        await().untilAsserted(() -> assertThat(waiting()).as("the others").isZero());

        // Its own limit. Only now its neighbour has to wait too.
        send(2, events(large, 41, 30));
        send(2, events(neighbour, 1, 1));
        await().until(() -> waitingOf(large) == 60);
        await().untilAsserted(() -> assertThat(held()).isEqualTo(1));
        send(3, events(small, 0, 8));
        await().untilAsserted(() -> assertThat(published(small)).containsExactlyElementsOf(ids(0, 8)));

        // The limit of all of them. No customer gets more than would be left for one more.
        failCheck(4, second);
        for (int first = 1; first < 51; first += 10) {
            send(4, events(second, first, 10));
        }
        await().until(() -> waitingOf(second) == 30);
        await().untilAsserted(() -> assertThat(held()).isEqualTo(2));
        await().untilAsserted(() -> assertThat(gauge("blocked")).isEqualTo(90));
        send(3, events(small, 8, 10));
        await().untilAsserted(() -> assertThat(published(small)).containsExactlyElementsOf(ids(0, 18)));
        Thread.sleep(1_000);
        assertThat(waitingOf(large)).isEqualTo(60);
        assertThat(waitingOf(second)).isEqualTo(30);
        assertThat(stored(neighbour)).isEqualTo(1);

        repair();
        await().atMost(Duration.ofSeconds(90)).untilAsserted(() -> {
            assertThat(published(large)).containsExactlyElementsOf(ids(0, 71));
            assertThat(published(second)).containsExactlyElementsOf(ids(0, 51));
            assertThat(published(neighbour)).containsExactly("0", "1");
        });
        await().untilAsserted(() -> assertThat(gauge("blocked")).isZero());
        assertThat(gauge("blocked.oldest")).isZero();
    }

    /** Stores one event of the customer, whose evidence is gone before it is published. */
    private void failCheck(int partition, String customer) throws Exception {
        double before = gauge("unverified");
        publisher.stop();
        send(partition, events(customer, 0, 1));
        await().until(() -> stored(customer) == 1);
        owner.execute("CREATE TABLE IF NOT EXISTS removed_evidence (LIKE audit_events)");
        owner.update("INSERT INTO removed_evidence SELECT * FROM audit_events WHERE customer_id = ?", customer);
        owner.update("DELETE FROM audit_events WHERE customer_id = ?", customer);
        publisher.start();
        await().untilAsserted(() -> assertThat(gauge("unverified")).isEqualTo(before + 1));
    }

    private static void repair() {
        if (owner.queryForObject("SELECT to_regclass('removed_evidence') IS NOT NULL", Boolean.class)) {
            owner.execute("INSERT INTO audit_events SELECT * FROM removed_evidence");
            owner.execute("DROP TABLE removed_evidence");
        }
    }

    private double gauge(String name) {
        return meters.get("auditflow.enrichment.publication." + name).gauge().value();
    }

    private static int waitingOf(String customer) {
        return owner.queryForObject("""
                SELECT coalesce(sum(cardinality(event_ids)), 0) FROM event_publications WHERE customer_id = ? AND acknowledged_at IS NULL
                """, Integer.class, customer);
    }

    @Test
    void nothingIsStoredWhileNobodyKnowsHowMuchWaitsAndNothingIsLost() throws Exception {
        owner.execute("REVOKE SELECT ON event_publications FROM auditflow_enrichment");
        List<RecordMetadata> sent;
        try {
            sent = send(3, events(large, 0, 3));
            await().untilAsserted(() -> assertThat(held()).isEqualTo(1));
            Thread.sleep(1_000);
            assertThat(stored(large)).isZero();
            assertThat(committed(3)).isLessThanOrEqualTo(sent.get(0).offset());
        } finally {
            owner.execute("GRANT SELECT ON event_publications TO auditflow_enrichment");
        }
        await().until(() -> stored(large) == 3);
        await().untilAsserted(() -> assertThat(published(large)).containsExactlyElementsOf(ids(0, 3)));
        assertThat(owner.queryForObject("SELECT count(*) FROM set_aside_events", Integer.class)).isZero();
    }

    private double held() {
        return meters.get("auditflow.enrichment.publication.held").gauge().value();
    }

    private double waiting() {
        return meters.get("auditflow.enrichment.publication.waiting").gauge().value();
    }

    private static int waitingInTotal() {
        return owner.queryForObject("SELECT coalesce(sum(cardinality(event_ids)), 0) FROM event_publications WHERE acknowledged_at IS NULL",
                Integer.class);
    }

    private static int batches(String customer) {
        return owner.queryForObject("SELECT count(*) FROM event_publications WHERE customer_id = ? AND acknowledged_at IS NULL",
                Integer.class, customer);
    }

    private static int stored(String customer) {
        return owner.queryForObject("SELECT count(*) FROM audit_events WHERE customer_id = ?", Integer.class, customer);
    }

    private static List<String> ids(int first, int count) {
        return IntStream.range(first, first + count).mapToObj(String::valueOf).toList();
    }

    private static List<AuditEvent> events(String customer, int first, int count) {
        return ids(first, count).stream().map(id -> AuditEvent.builder().eventId(id).customerId(customer)
                .timestamp(Instant.parse("2026-09-01T12:00:00Z")).type(EventType.DATABASE_QUERY).action("SELECT")
                .rawLog("raw log line").build()).toList();
    }

    private static List<RecordMetadata> send(int partition, List<AuditEvent> events) throws Exception {
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers(), "linger.ms", 100), new StringSerializer(), new ByteArraySerializer())) {
            var sends = events.stream().map(event -> producer.send(new ProducerRecord<>(RAW, partition, event.getCustomerId(),
                    AuditJson.mapper().writeValueAsBytes(event)))).toList();
            List<RecordMetadata> sent = new ArrayList<>();
            for (var send : sends) {
                sent.add(send.get());
            }
            return sent;
        }
    }

    /** The IDs in the order in which alerting gets them. */
    private static List<String> published(String customer) {
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(ENRICHED).stream()
                    .map(info -> new TopicPartition(ENRICHED, info.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
            while (end.entrySet().stream().anyMatch(entry -> consumer.position(entry.getKey()) < entry.getValue())) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            return records.stream().filter(record -> customer.equals(record.key()))
                    .map(record -> AuditJson.mapper().readValue(record.value(), AuditEvent.class).getEventId()).toList();
        }
    }

    private long committed(int partition) throws Exception {
        try (Admin admin = Admin.create(kafka.adminProperties())) {
            var offset = admin.listConsumerGroupOffsets("enrichment-service")
                    .partitionsToOffsetAndMetadata().get().get(new TopicPartition(RAW, partition));
            return offset == null ? 0 : offset.offset();
        }
    }

    private boolean everythingIsRead() throws Exception {
        try (Admin admin = Admin.create(kafka.adminProperties())) {
            var committed = admin.listConsumerGroupOffsets("enrichment-service").partitionsToOffsetAndMetadata().get();
            var ends = admin.listOffsets(IntStream.range(0, 6).boxed().collect(Collectors.toMap(
                    partition -> new TopicPartition(RAW, partition), partition -> OffsetSpec.latest()))).all().get();
            return ends.entrySet().stream().allMatch(end -> end.getValue().offset() == 0
                    || committed.get(end.getKey()) != null && committed.get(end.getKey()).offset() == end.getValue().offset());
        }
    }
}

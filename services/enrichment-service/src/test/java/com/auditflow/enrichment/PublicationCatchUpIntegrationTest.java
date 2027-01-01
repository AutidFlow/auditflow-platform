package com.auditflow.enrichment;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.enrichment.adapters.AuroraWriterAdapter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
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
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** As many customers as there are workers have far more waiting than the limits allow. Everybody else must not notice. */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
        "audit.enrichment.publication.max-waiting-per-customer=50",
        "audit.enrichment.publication.max-waiting=200",
        "audit.enrichment.publication.max-age=4s",
        "audit.enrichment.publication.report-interval=200ms",
        "audit.retention.enabled=false",
        "logging.level.org.apache.kafka=warn"
})
@Import(EnrichmentPipelineIntegrationTest.Checkpoints.class)
@DirtiesContext
class PublicationCatchUpIntegrationTest {

    private static final int WHILE_FAILED = 300;
    private static final int WHILE_CATCHING_UP = 250;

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
    private AuroraWriterAdapter storage;
    @Autowired
    private MeterRegistry meters;

    @Test
    void customersThatCatchUpAfterARepairDelayNeitherStorageNorPublicationOfTheOthers() throws Exception {
        // On a fast machine the backlog would be gone before anybody could notice it
        owner.execute("""
                CREATE FUNCTION slow_settlement() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
                BEGIN PERFORM pg_sleep(0.02); RETURN NEW; END $$;
                CREATE TRIGGER slow_settlement BEFORE UPDATE OF acknowledged_at ON event_publications FOR EACH ROW
                    WHEN (NEW.customer_id LIKE 'repaired-%' AND NEW.acknowledged_at IS NOT NULL) EXECUTE FUNCTION slow_settlement()
                """);
        publisher.stop();
        storeForBoth(0, 1);
        owner.execute("CREATE TABLE taken AS SELECT * FROM audit_events WHERE customer_id LIKE 'repaired-%'");
        owner.update("DELETE FROM audit_events WHERE customer_id LIKE 'repaired-%'");
        publisher.start();
        await().until(() -> owner.queryForObject("SELECT count(*) FROM event_publications WHERE refused_at IS NOT NULL", Integer.class) == 2);
        storeForBoth(1, WHILE_FAILED);

        owner.execute("INSERT INTO audit_events SELECT * FROM taken");
        owner.update("UPDATE event_publications SET lease_token = NULL, lease_until = NULL WHERE refused_at IS NOT NULL");
        await().until(() -> owner.queryForObject("""
                SELECT count(*) FROM event_publications WHERE refused_at IS NOT NULL AND acknowledged_at IS NOT NULL
                """, Integer.class) == 2);
        storeForBoth(1 + WHILE_FAILED, WHILE_CATCHING_UP);

        int next = 1 + WHILE_FAILED + WHILE_CATCHING_UP;
        List<Instant> sent = new ArrayList<>();
        double held = 0;
        while (backlogOf("repaired-a") + backlogOf("repaired-b") > 20) {
            String id = String.valueOf(sent.size());
            sent.add(Instant.now());
            // The one behind it on the same partition waits as long as the first
            send(0, "repaired-a", String.valueOf(next + sent.size() - 1));
            send(0, "neighbour", id);
            send(1, "small", id);
            for (int i = 0; i < 5; i++) {
                held = Math.max(held, meters.get("auditflow.enrichment.publication.held").gauge().value());
                Thread.sleep(40);
            }
        }
        System.out.println(sent.size() + " events of each other customer were sent during the catch-up of "
                + Duration.between(sent.get(0), Instant.now()).toMillis() + " ms, at most " + held + " partitions were held");
        await().atMost(Duration.ofSeconds(60)).until(() -> settled("small") == sent.size() && settled("neighbour") == sent.size()
                && settled("repaired-a") == next + sent.size() && settled("repaired-b") == next);

        assertThat(sent).as("the backlog outlasted the limits").hasSizeGreaterThan(20);
        for (String customer : List.of("small", "neighbour")) {
            List<Long> delays = IntStream.range(0, sent.size()).mapToObj(i -> Duration.between(sent.get(i), owner.queryForObject("""
                    SELECT acknowledged_at FROM event_publications WHERE customer_id = ? AND ? = ANY(event_ids)
                    """, java.sql.Timestamp.class, customer, String.valueOf(i)).toInstant()).toMillis()).toList();
            System.out.println(customer + " was published after " + delays.stream().mapToLong(Long::longValue).max().getAsLong() + " ms at most");
            assertThat(delays).as(customer).allMatch(delay -> delay < 4_000);
        }
        assertThat(held).as("partitions that were not read").isZero();
        assertThat(published("repaired-a")).containsExactlyElementsOf(ids(0, next + sent.size()));
        assertThat(published("repaired-b")).containsExactlyElementsOf(ids(0, next));
        assertThat(published("neighbour")).containsExactlyElementsOf(ids(0, sent.size()));
    }

    /** A copy that starts during the catch-up does not know about it. */
    @Test
    void aCustomerFarBeyondItsLimitTakesNoMoreThanItsShareOfTheRoom() throws Exception {
        publisher.stop();
        try {
            storage.write(ids(0, 500).stream().map(id -> event("beyond", id)).toList());
            send(2, "beyond", "500");
            send(3, "newcomer", "0");
            await().until(() -> owner.queryForObject("SELECT count(*) FROM audit_events WHERE customer_id = 'newcomer'", Integer.class) == 1);
            await().untilAsserted(() -> assertThat(meters.get("auditflow.enrichment.publication.waiting").gauge().value())
                    .as("all that waits is reported").isEqualTo(501));
            assertThat(owner.queryForObject("SELECT count(*) FROM audit_events WHERE customer_id = 'beyond'", Integer.class)).isEqualTo(500);
        } finally {
            publisher.start();
        }
        await().untilAsserted(() -> assertThat(published("beyond")).containsExactlyElementsOf(ids(0, 501)));
    }

    /** Each event is a batch of its own. */
    private void storeForBoth(int first, int count) {
        for (String id : ids(first, count)) {
            storage.write(List.of(event("repaired-a", id), event("repaired-b", id)));
        }
    }

    private static int backlogOf(String customer) {
        return owner.queryForObject("SELECT count(*) FROM event_publications WHERE customer_id = ? AND acknowledged_at IS NULL",
                Integer.class, customer);
    }

    private static int settled(String customer) {
        return owner.queryForObject("""
                SELECT coalesce(sum(cardinality(event_ids)), 0) FROM event_publications WHERE customer_id = ? AND acknowledged_at IS NOT NULL
                """, Integer.class, customer);
    }

    private static List<String> ids(int first, int count) {
        return IntStream.range(first, first + count).mapToObj(String::valueOf).toList();
    }

    private static AuditEvent event(String customer, String id) {
        return AuditEvent.builder().eventId(id).customerId(customer).timestamp(Instant.parse("2026-09-01T12:00:00Z"))
                .type(EventType.DATABASE_QUERY).action("SELECT").build();
    }

    private static void send(int partition, String customer, String id) throws Exception {
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringSerializer(), new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>("audit-events", partition, customer,
                    AuditJson.mapper().writeValueAsBytes(event(customer, id)))).get();
        }
    }

    /** The IDs in the order in which alerting gets them. */
    private static List<String> published(String customer) {
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor("audit-events-enriched").stream()
                    .map(info -> new TopicPartition(info.topic(), info.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            List<String> ids = new ArrayList<>();
            while (end.entrySet().stream().anyMatch(entry -> consumer.position(entry.getKey()) < entry.getValue())) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    if (customer.equals(record.key())) {
                        ids.add(AuditJson.mapper().readValue(record.value(), AuditEvent.class).getEventId());
                    }
                });
            }
            return ids;
        }
    }
}

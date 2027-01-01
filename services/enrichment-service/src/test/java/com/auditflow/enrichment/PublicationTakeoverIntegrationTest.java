package com.auditflow.enrichment;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Two copies of the service as processes of their own, so that one can be killed as an operating system kills it, or stand still. */
@Testcontainers(disabledWithoutDocker = true)
class PublicationTakeoverIntegrationTest {

    private static final String RAW = "audit-events";
    private static final String ENRICHED = "audit-events-enriched";
    private static final int EVENTS = 600;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1").withStartupTimeout(Duration.ofMinutes(2));

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    @Container
    static final S3Container S3 = new S3Container();

    private static JdbcTemplate owner;

    @BeforeAll
    static void prepare() throws Exception {
        owner = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(KafkaConnection.topic(RAW, 6, Duration.ofDays(1)))).all().get();
        }
    }

    private static Map<String, Process> startBoth() throws Exception {
        // The copies of the test before are members until their sessions end
        await().atMost(Duration.ofSeconds(60)).until(PublicationTakeoverIntegrationTest::nobodyReads);
        Map<String, Process> copies = new HashMap<>();
        try {
            copies.put("copy-1", start("copy-1"));
            copies.put("copy-2", start("copy-2"));
            await().atMost(Duration.ofSeconds(90)).until(() -> owner.queryForObject("""
                    SELECT count(DISTINCT application_name) FROM pg_stat_activity WHERE application_name LIKE 'copy-%'
                    """, Integer.class) == 2);
            // Copies that still share out the partitions are not steady operation. A killed consumer that has already joined
            // that round stays a member until it ends, and only then does Kafka begin to wait for its session.
            await().ignoreExceptionsInstanceOf(ExecutionException.class).atMost(Duration.ofSeconds(60)).until(PublicationTakeoverIntegrationTest::shared);
            return copies;
        } catch (Exception | Error e) {
            copies.values().forEach(Process::destroyForcibly);
            throw e;
        }
    }

    /**
     * The database notices the end of a process at once. One that stands still keeps its connections, and what it has locked.
     * Whoever shares a partition with these events, or this customer's order, waits for that, so it has to end.
     */
    @ParameterizedTest
    @CsvSource({
            "sending, UPDATE OF lease_until, NEW.attempts = 1 AND NEW.lease_token = OLD.lease_token AND NEW.acknowledged_at IS NULL, 0, 30",
            "storing, INSERT, NEW.attempts = 0, 3, 30"})
    void aCopyThatStandsStillInATransactionHoldsNobodyUpForLong(String step, String change, String when, int partition, int seconds) throws Exception {
        String standing = step + "-still", neighbour = step + "-neighbour", other = step + "-other";
        owner.execute("""
                CREATE FUNCTION wait_while_%1$s() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
                BEGIN
                    PERFORM pg_sleep(3);
                    RETURN NEW;
                END $$;
                CREATE TRIGGER wait_while_%1$s AFTER %2$s ON event_publications FOR EACH ROW
                    WHEN (NEW.customer_id = '%3$s' AND %4$s) EXECUTE FUNCTION wait_while_%1$s()
                """.formatted(step, change, standing, when));
        Map<String, Process> copies = startBoth();
        try {
            send(partition, standing, 0);
            String frozen = await().atMost(Duration.ofSeconds(60)).until(() -> owner.queryForList(
                    "SELECT application_name FROM pg_stat_activity WHERE wait_event = 'PgSleep'", String.class),
                    sessions -> sessions.size() == 1).get(0);
            signal(copies.get(frozen), "STOP");
            Instant stopped = Instant.now();
            await().atMost(Duration.ofSeconds(10)).until(() -> owner.queryForObject("""
                    SELECT count(*) FROM pg_stat_activity WHERE application_name = ? AND state = 'idle in transaction'
                    """, Integer.class, frozen) > 0);
            // Every writer queues behind a purge, and the purge behind the transaction that stands still
            CompletableFuture<Void> purge = CompletableFuture.runAsync(() ->
                    owner.queryForObject("SELECT purge_expired_events('2000-01-01', 10)", Integer.class));
            send(partition, standing, 50);
            for (int i = 0; i < 6; i++) {
                send(i, i == partition ? neighbour : other + i, 0);
            }
            await().atMost(Duration.ofSeconds(60)).until(() -> stored(standing) == 100 && stored(neighbour) == 50
                    && IntStream.range(0, 6).allMatch(i -> i == partition || stored(other + i) == 50));
            await().atMost(Duration.ofSeconds(60)).until(() -> settled(owner, standing) == 100 && settled(owner, neighbour) == 50);
            Duration waited = Duration.between(stopped, Instant.now());
            System.out.println("Everything was stored and published " + waited.toMillis() + " ms after a copy stood still while " + step);
            assertThat(waited).isLessThan(Duration.ofSeconds(seconds));
            purge.get(10, TimeUnit.SECONDS);

            signal(copies.get(frozen), "CONT");
            // It takes part again, and what it had begun is gone
            await().ignoreExceptionsInstanceOf(ExecutionException.class).atMost(Duration.ofSeconds(60)).until(PublicationTakeoverIntegrationTest::shared);
            for (int i = 0; i < 6; i++) {
                send(i, i == partition ? neighbour : other + i, 50);
            }
            await().atMost(Duration.ofSeconds(60)).until(() -> settled(owner, neighbour) == 100
                    && IntStream.range(0, 6).allMatch(i -> i == partition || settled(owner, other + i) == 100));
        } finally {
            copies.values().forEach(Process::destroyForcibly);
            owner.execute("DROP TRIGGER wait_while_" + step + " ON event_publications");
        }
        assertThat(owner.queryForObject("SELECT count(*) FROM set_aside_events", Integer.class)).isZero();
        List<ConsumerRecord<String, byte[]>> published = published();
        List<String> once = IntStream.range(0, 100).mapToObj(String::valueOf).toList();
        for (String customer : List.of(standing, neighbour)) {
            assertThat(new LinkedHashSet<>(ids(published, customer))).as(customer).containsExactlyElementsOf(once);
            assertThat(owner.queryForObject("SELECT count(*) = count(DISTINCT event_id) AND count(*) = 100 FROM audit_events WHERE customer_id = ?",
                    Boolean.class, customer)).as("stored once").isTrue();
        }
    }

    private static void signal(Process process, String signal) throws Exception {
        assertThat(new ProcessBuilder("kill", "-" + signal, Long.toString(process.pid())).start().waitFor()).isZero();
    }

    private static int stored(String customer) {
        return owner.queryForObject("SELECT count(*) FROM audit_events WHERE customer_id = ?", Integer.class, customer);
    }

    @Test
    void aCopyThatIsKilledWhilePublishingIsReplacedInOrderAndEveryEventIsPublishedOnceLogically() throws Exception {
        // The kernel closes the connections of a killed process. This session sleeps and would not look.
        owner.execute("ALTER SYSTEM SET client_connection_check_interval = '100ms'");
        owner.execute("SELECT pg_reload_conf()");
        // The third batch of one customer stops after Kafka has it and before the database knows
        owner.execute("""
                CREATE FUNCTION pause_settlement() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
                BEGIN
                    IF (SELECT count(*) FROM event_publications WHERE customer_id = NEW.customer_id AND acknowledged_at IS NOT NULL) = 2 THEN
                        PERFORM pg_sleep(120);
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER pause_settlement BEFORE UPDATE OF acknowledged_at ON event_publications FOR EACH ROW
                    WHEN (NEW.customer_id = 'interrupted' AND NEW.attempts = 1 AND NEW.acknowledged_at IS NOT NULL)
                    EXECUTE FUNCTION pause_settlement()
                """);
        Map<String, Process> copies = startBoth();
        try {
            // Both have the same IDs, and partitions of their own
            for (int first = 0; first < EVENTS; first += 50) {
                send(0, "interrupted", first);
                send(5, "other", first);
                Thread.sleep(200);
            }

            String publishing = await().atMost(Duration.ofSeconds(60)).until(() -> owner.queryForList(
                    "SELECT application_name FROM pg_stat_activity WHERE wait_event = 'PgSleep'", String.class),
                    sessions -> sessions.size() == 1).get(0);
            // Customers whose batches do not wait for this one go on
            await().atMost(Duration.ofSeconds(60)).until(() -> settled(owner, "other") == EVENTS);
            assertThat(settled(owner, "interrupted")).isLessThan(EVENTS);

            copies.get(publishing).destroyForcibly().waitFor();
            Instant killed = Instant.now();
            // Whichever partitions were its own, their customers must not wait as long as Kafka would by default
            for (int partition = 0; partition < 6; partition++) {
                send(partition, "after-" + partition, 0);
            }
            await().atMost(Duration.ofSeconds(60)).until(() -> owner.queryForObject(
                    "SELECT count(*) FROM audit_events WHERE customer_id LIKE 'after-%'", Integer.class) == 6 * 50);
            Duration reading = Duration.between(killed, Instant.now());
            System.out.println("All partitions were read again " + reading.toMillis() + " ms after the kill");
            assertThat(reading).isLessThan(Duration.ofSeconds(20));
            await().atMost(Duration.ofSeconds(90)).until(() -> settled(owner, "interrupted") == EVENTS);
            Duration takeover = Duration.between(killed, owner.queryForObject("""
                    SELECT acknowledged_at FROM event_publications WHERE customer_id = 'interrupted' AND attempts > 1
                    """, java.sql.Timestamp.class).toInstant());
            System.out.println("The interrupted batch was settled " + takeover.toMillis() + " ms after the kill");
            assertThat(takeover).isLessThan(Duration.ofSeconds(15));
        } finally {
            copies.values().forEach(Process::destroyForcibly);
        }

        List<Integer> attempts = owner.queryForList(
                "SELECT attempts FROM event_publications WHERE customer_id = 'interrupted' ORDER BY id", Integer.class);
        assertThat(attempts).startsWith(1, 1, 2).filteredOn(each -> each != 1).hasSize(1);
        assertThat(owner.queryForList("SELECT attempts FROM event_publications WHERE customer_id = 'other'", Integer.class)).containsOnly(1);

        List<String> repeated = List.of(owner.queryForObject("""
                SELECT array_to_string(event_ids, ',') FROM event_publications WHERE customer_id = 'interrupted' AND attempts = 2
                """, String.class).split(","));
        List<String> once = IntStream.range(0, EVENTS).mapToObj(String::valueOf).toList();
        int again = once.indexOf(repeated.get(0)) + repeated.size();
        List<String> expected = new ArrayList<>(once);
        expected.addAll(again, repeated);

        List<ConsumerRecord<String, byte[]>> published = published();
        assertThat(ids(published, "interrupted")).as("only the interrupted batch, right behind itself").isEqualTo(expected);
        assertThat(ids(published, "other")).isEqualTo(once);
        for (String customer : List.of("interrupted", "other")) {
            Map<String, String> digests = owner.queryForList("SELECT event_id, evidence_sha256 FROM audit_events WHERE customer_id = ?", customer)
                    .stream().collect(Collectors.toMap(row -> (String) row.get("event_id"), row -> (String) row.get("evidence_sha256")));
            assertThat(digests).hasSize(EVENTS);
            assertThat(published).filteredOn(record -> customer.equals(record.key())).allSatisfy(record ->
                    assertThat(EvidenceJson.sha256(record.value())).isEqualTo(digests.get(event(record).getEventId())));
            assertThat(new LinkedHashSet<>(ids(published, customer))).containsExactlyElementsOf(once);
        }
    }

    private static Process start(String name) throws Exception {
        String classes = Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                .filter(entry -> !entry.endsWith("test-classes")).collect(Collectors.joining(File.pathSeparator));
        // A file, because the class path can be longer than a command may be
        Path arguments = Files.createTempFile(name, ".args");
        Files.writeString(arguments, "-Xmx160m -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -cp \"" + classes.replace("\\", "\\\\") + "\"");
        return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "@" + arguments,
                EnrichmentServiceApplication.class.getName(), "--server.port=0",
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.datasource.url=" + POSTGRES.getJdbcUrl(), "--spring.datasource.username=writer",
                "--spring.datasource.password=local-fixture", "--spring.datasource.hikari.maximum-pool-size=8",
                "--spring.datasource.hikari.data-source-properties.ApplicationName=" + name,
                "--audit.storage.s3.endpoint=" + S3.endpoint(), "--audit.retention.enabled=false",
                "--logging.level.org.apache.kafka=warn")
                .redirectErrorStream(true).redirectOutput(Files.createTempFile(name, ".log").toFile()).start();
    }

    /** Both consumers of both copies have joined, and every partition of the raw topic has one of them. */
    private static boolean shared() throws Exception {
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            var group = admin.describeConsumerGroups(List.of("enrichment-service")).all().get().get("enrichment-service");
            return group.groupState() == GroupState.STABLE && group.members().size() == 4
                    && group.members().stream().mapToInt(member -> member.assignment().topicPartitions().size()).sum() == 6;
        }
    }

    private static boolean nobodyReads() throws Exception {
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            return admin.listGroups().all().get().stream().noneMatch(group -> group.groupId().equals("enrichment-service"))
                    || admin.describeConsumerGroups(List.of("enrichment-service")).all().get().get("enrichment-service").members().isEmpty();
        }
    }

    private static int settled(JdbcTemplate owner, String customer) {
        return owner.queryForObject("""
                SELECT coalesce(sum(cardinality(event_ids)), 0) FROM event_publications
                WHERE customer_id = ? AND acknowledged_at IS NOT NULL
                """, Integer.class, customer);
    }

    private static void send(int partition, String customer, int first) throws Exception {
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringSerializer(), new ByteArraySerializer())) {
            for (int i = first; i < first + 50; i++) {
                producer.send(new ProducerRecord<>(RAW, partition, customer, AuditJson.mapper().writeValueAsBytes(
                        AuditEvent.builder().eventId(String.valueOf(i)).customerId(customer).type(EventType.DATABASE_QUERY)
                                .timestamp(Instant.parse("2026-09-01T12:00:00Z")).action("SELECT").build())));
            }
            producer.flush();
        }
    }

    private static AuditEvent event(ConsumerRecord<String, byte[]> record) {
        return AuditJson.mapper().readValue(record.value(), AuditEvent.class);
    }

    private static List<String> ids(List<ConsumerRecord<String, byte[]>> records, String customer) {
        return records.stream().filter(record -> customer.equals(record.key())).map(record -> event(record).getEventId()).toList();
    }

    private static List<ConsumerRecord<String, byte[]>> published() {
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
            return records;
        }
    }
}

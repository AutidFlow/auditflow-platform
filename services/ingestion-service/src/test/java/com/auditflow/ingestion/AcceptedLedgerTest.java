package com.auditflow.ingestion;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.kafka.KafkaConnection;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.Socket;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.auditflow.ingestion.TestEvents.event;
import static com.auditflow.ingestion.TestEvents.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * What "accepted" promises to a report: it is on record as the customer's
 * before the source hears of it. And no customer can take that from another.
 */
@Testcontainers(disabledWithoutDocker = true)
class AcceptedLedgerTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");
    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx256m")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .withStartupTimeout(Duration.ofMinutes(2));

    private static final String EVENTS = "/api/v1/events";
    private static final String COVERAGE = "/api/v1/source/coverage";
    private static final String READY = "/actuator/health/readiness";
    private static final String NOT_STORED =
            "{\"error\":\"unavailable\",\"message\":\"the events could not be stored; send the request again\"}";

    private static ConfigurableApplicationContext app;
    private static Admin kafka;
    private static int port;

    @BeforeAll
    static void start() throws SQLException {
        Flyway.configure().dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration").load().migrate();
        sql("CREATE ROLE source_reader LOGIN PASSWORD 'synthetic' IN ROLE auditflow_ingestion");
        app = SpringApplication.run(IngestionServiceApplication.class,
                "--server.port=0", "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "--spring.datasource.username=source_reader", "--spring.datasource.password=synthetic",
                // every source here is one address
                "--audit.ingestion.rate-limit.enabled=false",
                "--audit.ingestion.coverage-rate-limit.burst=5",
                "--audit.ingestion.coverage-rate-limit.requests-per-second=0.001");
        port = ((WebServerApplicationContext) app).getWebServer().getPort();
        kafka = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
        await().until(AcceptedLedgerTest::ready);
    }

    @AfterAll
    static void stop() {
        if (kafka != null) kafka.close();
        if (app != null) app.close();
    }

    @Test
    void whatASourceIsToldIsAcceptedIsOnRecordAsItsCustomers() throws Exception {
        HttpSource acme = api("ledger-acme", "acme");
        HttpSource beta = api("ledger-beta", "beta");
        Instant old = Instant.now().minus(3, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS);
        Instant recent = old.plus(2, ChronoUnit.DAYS);

        assertThat(acme.post(EVENTS + "/batch", json(List.of(event("a-1", "acme", "occurredAt", recent.toString()),
                event("not an id", "acme", "occurredAt", old.minusSeconds(60).toString()),
                event("a-2", "acme", "occurredAt", old.toString())))).statusCode()).isEqualTo(200);
        assertThat(beta.post(EVENTS, json(event("b-1", "beta", "occurredAt", recent.toString()))).statusCode()).isEqualTo(202);
        assertThat(acme.post(EVENTS + "/batch", json(List.of(event("not an id", "acme")))).statusCode()).isEqualTo(200);

        assertThat(entries("ledger-acme")).containsExactly("acme " + topicId() + " 2 " + old + " " + recent);
        assertThat(entries("ledger-beta")).containsExactly("beta " + topicId() + " 1 " + recent + " " + recent);
        assertThat(strings("""
                SELECT source_id FROM ingestion_sources WHERE earliest_event_at = '%s'""".formatted(old)))
                .containsExactly("ledger-acme");
        // The positions are where the events really are
        List<String> positions = strings("""
                SELECT partition || ':' || o FROM accepted_batches, unnest(offsets) o
                WHERE source_id = 'ledger-acme' ORDER BY o""");
        assertThat(positionsOf("a-1", "a-2")).isEqualTo(positions);
    }

    @Test
    void anAcknowledgedEventThatIsNotOnRecordIsNotAccepted() throws Exception {
        HttpSource acme = api("unrecorded", "acme");
        String function = " EXECUTE ON FUNCTION record_accepted_batch(bytea,text,text,integer,bigint[],timestamptz,timestamptz) ";
        sql("REVOKE" + function + "FROM auditflow_ingestion");
        try {
            assertNotStored(acme.post(EVENTS, json(event("u-1", "acme"))));
            assertNotStored(acme.post(EVENTS + "/batch", json(List.of(event("u-1", "acme")))));
        } finally {
            sql("GRANT" + function + "TO auditflow_ingestion");
        }
        assertThat(acme.post(EVENTS, json(event("u-1", "acme"))).statusCode()).isEqualTo(202);
        assertThat(entries("unrecorded")).hasSize(1);
    }

    @Test
    void withoutATopicNothingIsAcceptedAndANewOneIsNotTakenForTheOld() throws Exception {
        HttpSource acme = api("replaced", "acme");
        assertThat(acme.post(EVENTS, json(event("r-1", "acme"))).statusCode()).isEqualTo(202);
        String before = topicId();

        kafka.deleteTopics(List.of("audit-events")).all().get();
        await().until(() -> !ready());
        assertNotStored(acme.post(EVENTS, json(event("r-2", "acme"))));
        kafka.createTopics(List.of(KafkaConnection.topic("audit-events", 6, Duration.ofDays(7)))).all().get();
        await().until(AcceptedLedgerTest::ready);

        assertThat(acme.post(EVENTS, json(event("r-2", "acme"))).statusCode()).isEqualTo(202);
        assertThat(topicId()).isNotEqualTo(before);
        assertThat(strings("SELECT topic_id FROM accepted_batches WHERE source_id = 'replaced' ORDER BY id"))
                .containsExactly(before, topicId());
    }

    /** A new topic starts over at 0, where the old one was read long ago. */
    @Test
    void aRequestThatOutlivesItsTopicIsNotOnRecordUnderTheOldOne() throws Exception {
        HttpSource acme = api("outlived", "acme");
        String batch = json(List.of(event("o-1", "acme"), event("o-2", "acme")));
        String before;
        HttpResponse<String> answer;
        long waited;
        int attempts = 0;
        do {
            before = topicId();
            kafka.deleteTopics(List.of("audit-events")).all().get();
            long sent = System.nanoTime();
            var request = CompletableFuture.supplyAsync(() -> acme.post(EVENTS + "/batch", batch));
            Thread.sleep(500);
            kafka.createTopics(List.of(KafkaConnection.topic("audit-events", 6, Duration.ofDays(7)))).all().get();
            answer = request.join();
            waited = Duration.ofNanos(System.nanoTime() - sent).toMillis();
            await().until(AcceptedLedgerTest::ready);
        } while (waited < 500 && ++attempts < 10);

        assertThat(waited).as("it was on its way when the topic was replaced").isGreaterThan(500);
        assertThat(positionsOf("o-1", "o-2")).as("the new topic has it").hasSize(2);
        assertNotStored(answer);
        assertThat(entries("outlived")).isEmpty();
        assertThat(acme.post(EVENTS + "/batch", batch).statusCode()).isEqualTo(200);
        assertThat(strings("SELECT topic_id FROM accepted_batches WHERE source_id = 'outlived'"))
                .containsExactly(topicId()).doesNotContain(before);
    }

    /** More of them than there are threads. */
    @ParameterizedTest
    @CsvSource({"claims, POST, /api/v1/source/coverage, application/json", "events, POST, /api/v1/events, application/json",
            "nobody, POST, /api/v1/events, application/json", "forms, PUT, /api/v1/events, application/x-www-form-urlencoded",
            "files, POST, /api/v1/events, multipart/form-data; boundary=b"})
    void bodiesThatNeverEndDoNotKeepAnotherCustomerFromBeingServed(String who, String method, String path, String type)
            throws Exception {
        HttpSource beta = api("served-" + who, "beta");
        Collector other = collector("claims-" + who, "beta");
        Collector slow = collector("slow-" + who, "acme");
        String identity = who.equals("nobody") ? "" : "X-Audit-Token: " + slow.http.token() + "\r\nX-Audit-Instance: " + slow.instance
                + "\r\nX-Audit-Source: " + slow.source + "\r\nX-Audit-Customer: acme\r\n";
        List<Socket> open = new ArrayList<>();
        try {
            for (int i = 0; i < 300; i++) {
                Socket socket = new Socket("localhost", port);
                open.add(socket);
                socket.getOutputStream().write((method + " " + path + " HTTP/1.1\r\nHost: localhost\r\n" + identity
                        + "Content-Type: " + type + "\r\nContent-Length: 500\r\n\r\n{").getBytes(StandardCharsets.US_ASCII));
            }
            Thread.sleep(1_000);
            for (int i = 0; i < 5; i++) {
                assertThat(beta.send(beta.request(EVENTS).timeout(Duration.ofSeconds(3)).POST(HttpRequest.BodyPublishers.ofString(
                        json(event("s-" + who + i, "beta"))))).join().statusCode()).isEqualTo(202);
            }
            assertThat(other.claim().get(3, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
        } finally {
            for (Socket socket : open) {
                socket.close();
            }
        }
    }

    @Test
    void aSourceWhoseClaimWaitsCannotKeepAnotherCustomerFromBeingServed() throws Exception {
        HttpSource beta = api("bystander", "beta");
        Collector acme = collector("crowd", "acme");
        Collector other = collector("other-crowd", "beta");
        try (Connection owner = owner(); var stmt = owner.createStatement()) {
            owner.setAutoCommit(false);
            stmt.execute("SELECT FROM ingestion_sources WHERE source_id = 'crowd' FOR UPDATE");
            List<CompletableFuture<HttpResponse<String>>> claims = IntStream.range(0, 40).mapToObj(i -> acme.claim()).toList();
            CompletableFuture.anyOf(claims.toArray(CompletableFuture[]::new)).join();

            assertThat(beta.post(EVENTS, json(event("served", "beta"))).statusCode()).isEqualTo(202);
            assertThat(other.claim().join().statusCode()).isEqualTo(200);
            await().atMost(Duration.ofSeconds(2)).until(() -> claims.stream().filter(CompletableFuture::isDone).count() == 39);
            assertThat(claims).filteredOn(CompletableFuture::isDone)
                    .allSatisfy(claim -> assertComeBackLater(claim.join()));
            assertComeBackLater(acme.state().join());
            owner.commit();
            assertThat(claims.stream().map(CompletableFuture::join).filter(claim -> claim.statusCode() == 200)).hasSize(1);
        }
        assertThat(acme.claim().join().statusCode()).as("what was refused can be sent again").isEqualTo(200);
    }

    @Test
    void aSourceThatClaimsWithoutEndIsSlowedDownAlone() throws Exception {
        Collector acme = collector("endless", "acme");
        for (int i = 0; i < 5; i++) {
            assertThat(acme.claim().join().statusCode()).isEqualTo(200);
        }
        assertComeBackLater(acme.claim().join());
        assertComeBackLater(acme.state().join());
        assertThat(collector("patient", "acme").claim().join().statusCode()).isEqualTo(200);
    }

    private static void assertNotStored(HttpResponse<String> answer) {
        assertThat(answer.statusCode()).isEqualTo(503);
        assertThat(answer.headers().firstValue("Retry-After")).contains("5");
        assertThat(answer.body()).isEqualTo(NOT_STORED);
    }

    private static void assertComeBackLater(HttpResponse<String> answer) {
        assertThat(answer.statusCode()).isEqualTo(429);
        assertThat(answer.headers().firstValue("Retry-After")).isPresent();
        assertThat(answer.body()).startsWith("{\"error\":\"rate_limited\"");
    }

    private record Collector(HttpSource http, String source, String customer, String instance) {
        CompletableFuture<HttpResponse<String>> claim() {
            return http.send(request().POST(HttpRequest.BodyPublishers.ofString(
                    "{\"from\":\"2026-01-01T00:00:00Z\",\"to\":\"2026-01-01T00:01:00Z\"}")));
        }

        CompletableFuture<HttpResponse<String>> state() {
            return http.send(request().GET());
        }

        private HttpRequest.Builder request() {
            return http.request(COVERAGE).header("X-Audit-Instance", instance)
                    .header("X-Audit-Source", source).header("X-Audit-Customer", customer);
        }
    }

    private static Collector collector(String source, String customer) throws SQLException {
        String instance = UUID.randomUUID().toString();
        sql("INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)"
                + " VALUES ('" + source + "', '" + customer + "', 'mysql', '" + instance + "', true, 'T')");
        return new Collector(credential(source), source, customer, instance);
    }

    private static HttpSource api(String source, String customer) throws SQLException {
        sql("INSERT INTO ingestion_sources(source_id, customer_id, kind, approval_ref)"
                + " VALUES ('" + source + "', '" + customer + "', 'api', 'T')");
        return credential(source);
    }

    private static HttpSource credential(String source) throws SQLException {
        return new HttpSource(port, strings("SELECT token FROM issue_ingestion_credential('" + source + "', 0)").get(0));
    }

    private static boolean ready() {
        return new HttpSource(port, null).get(READY).statusCode() == 200;
    }

    private static String topicId() throws Exception {
        return kafka.describeTopics(List.of("audit-events")).allTopicNames().get().get("audit-events").topicId().toString();
    }

    private static List<String> positionsOf(String... ids) {
        List<String> found = new ArrayList<>();
        try (var consumer = new KafkaConsumer<>(Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()),
                new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.partitionsFor("audit-events").stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    if (List.of(ids).contains(AuditJson.mapper().readTree(record.value()).get("eventId").stringValue())) {
                        found.add(record.partition() + ":" + record.offset());
                    }
                });
            }
        }
        return found;
    }

    private static List<String> entries(String source) throws SQLException {
        return strings("""
                SELECT concat_ws(' ', customer_id, topic_id, cardinality(offsets), %s, %s)
                FROM accepted_batches WHERE topic = 'audit-events' AND NOT lost AND source_id = '%s' ORDER BY id"""
                .formatted(iso("earliest"), iso("latest"), source));
    }

    private static String iso(String column) {
        return "to_char(" + column + " AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')";
    }

    private static Connection owner() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static void sql(String statement) throws SQLException {
        try (var owner = owner(); var stmt = owner.createStatement()) {
            stmt.execute(statement);
        }
    }

    private static List<String> strings(String query) throws SQLException {
        try (var owner = owner(); var stmt = owner.createStatement(); var rows = stmt.executeQuery(query)) {
            List<String> found = new ArrayList<>();
            while (rows.next()) {
                found.add(rows.getString(1));
            }
            return found;
        }
    }
}

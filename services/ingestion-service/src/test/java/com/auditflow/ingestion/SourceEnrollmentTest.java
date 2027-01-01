package com.auditflow.ingestion;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static com.auditflow.ingestion.TestEvents.event;
import static com.auditflow.ingestion.TestEvents.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.awaitility.Awaitility.await;

/** Two independent servers, one authoritative registry, no client-side grant cache. */
@Testcontainers(disabledWithoutDocker = true)
class SourceEnrollmentTest {
    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");
    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx256m")
            .withStartupTimeout(Duration.ofMinutes(2));

    private static final String EVENTS = "/api/v1/events";
    private static final String CHECK = "/api/v1/source/verify";
    private static final String INSTANCE = "00000000-0000-0000-0000-000000000001";

    @BeforeAll
    static void migrate() throws SQLException {
        Flyway.configure().dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration").load().migrate();
        try (var owner = owner(); var stmt = owner.createStatement()) {
            stmt.execute("CREATE ROLE source_reader LOGIN PASSWORD 'synthetic' IN ROLE auditflow_ingestion");
            stmt.execute("""
                    INSERT INTO ingestion_sources(source_id, customer_id, kind, approval_ref)
                    VALUES ('orders', 'acme', 'api', 'A'), ('other', 'beta', 'api', 'B')
                    """);
            stmt.execute("""
                    INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)
                    VALUES ('shop', 'acme', 'mysql', '00000000-0000-0000-0000-000000000001', true, 'C')
                    """);
        }
    }

    private static Connection owner() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static String issue(String source, int overlap) throws SQLException {
        try (var owner = owner(); var stmt = owner.prepareStatement("SELECT token FROM issue_ingestion_credential(?, ?)")) {
            stmt.setString(1, source);
            stmt.setInt(2, overlap);
            try (var row = stmt.executeQuery()) {
                assertThat(row.next()).isTrue();
                return row.getString(1);
            }
        }
    }

    @Test
    void onlyApprovedDedicatedSourcesAndRestrictedCredentials() throws SQLException {
        try (var owner = owner(); var stmt = owner.createStatement()) {
            for (String sql : List.of(
                    "INSERT INTO ingestion_sources(source_id,customer_id,kind,approval_ref) VALUES ('shared','beta','mysql','D')",
                    "INSERT INTO ingestion_sources(source_id,customer_id,kind,mysql_instance,dedicated,approval_ref) "
                            + "VALUES ('copy','beta','mysql','" + INSTANCE + "',true,'E')",
                    "UPDATE ingestion_sources SET customer_id='beta' WHERE source_id='shop'",
                    "SELECT * FROM issue_ingestion_credential('orders',86401)")) {
                assertThatExceptionOfType(SQLException.class).isThrownBy(() -> stmt.execute(sql));
            }
        }
        try (var reader = DriverManager.getConnection(POSTGRES.getJdbcUrl(), "source_reader", "synthetic");
             var stmt = reader.createStatement()) {
            for (String sql : List.of("SELECT * FROM ingestion_credentials", "SELECT * FROM ingestion_sources",
                    "SELECT * FROM issue_ingestion_credential('orders')", "UPDATE ingestion_sources SET retired_at=now()")) {
                assertThatExceptionOfType(SQLException.class).isThrownBy(() -> stmt.execute(sql))
                        .satisfies(e -> assertThat(e.getSQLState()).isEqualTo("42501"));
            }
        }
    }

    private static ConfigurableApplicationContext replica() {
        return replica("--audit.ingestion.tenant-rate-limit.burst=10",
                "--audit.ingestion.tenant-rate-limit.events-per-second=0.001");
    }

    private static ConfigurableApplicationContext replica(String... limits) {
        var app = SpringApplication.run(IngestionServiceApplication.class, Stream.concat(Stream.of(
                "--server.port=0", "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "--spring.datasource.username=source_reader", "--spring.datasource.password=synthetic"),
                Stream.of(limits)).toArray(String[]::new));
        // It accepts nothing before it has read the ID of its topic
        await().until(() -> new HttpSource(port(app), null).get("/actuator/health/readiness").statusCode() == 200);
        return app;
    }

    private static int port(ConfigurableApplicationContext app) {
        return ((WebServerApplicationContext) app).getWebServer().getPort();
    }

    @Test
    void grantsAreReadFromThePrimaryOnEveryReplicaAndOnlyApprovedRecordsReachKafka() throws SQLException {
        String old = issue("orders", 0);
        String beta = issue("other", 0);
        String mysql = issue("shop", 0);
        String query = "SELECT doc #>> '{key,\nexcluded-secret}'";
        String good = json(event("common", "acme", "query", query));
        String renewed = json(event("renewed", "acme", "query", query));
        String independent = json(event("common", "beta"));
        try (var first = replica(); var second = replica(); var db = owner(); var sql = db.createStatement()) {
            List<Integer> ports = List.of(port(first), port(second));
            Map<TopicPartition, Long> before = ends();
            for (int port : ports) {
                HttpSource original = new HttpSource(port, old);
                assertThat(original.post(EVENTS, good).statusCode()).isEqualTo(202);
                assertThat(original.send(original.request(EVENTS).header("X-Audit-Token", old)
                        .POST(HttpRequest.BodyPublishers.ofString(good))).join().statusCode()).isEqualTo(401);
                assertThat(new HttpSource(port, "short").post(EVENTS, good).statusCode()).isEqualTo(401);
                assertThat(original.post(EVENTS, independent).statusCode()).isEqualTo(403);
                assertThat(original.post(EVENTS + "/batch", "[" + good + ","
                        + json(event("mixed", "acme", "sourceId", "shop")) + "]").statusCode()).isEqualTo(403);
                assertThat(original.post(EVENTS, json(event("raw", "acme", "rawLog", "excluded-secret"))).body())
                        .contains("raw logs are not accepted").doesNotContain("excluded-secret");
                assertThat(original.get(CHECK).statusCode()).isEqualTo(403);
                HttpSource collector = new HttpSource(port, mysql);
                assertThat(collector.get(CHECK).statusCode()).isEqualTo(403);
                assertThat(collector.send(headers(collector.request(CHECK), INSTANCE).GET()).join().statusCode()).isEqualTo(204);
                String accepted = json(event("approved", "acme", "sourceId", "shop"));
                assertThat(collector.send(headers(collector.request(EVENTS), INSTANCE)
                        .POST(HttpRequest.BodyPublishers.ofString(accepted))).join().statusCode()).isEqualTo(202);
                assertThat(collector.send(headers(collector.request(EVENTS), "changed")
                        .POST(HttpRequest.BodyPublishers.ofString(good))).join().statusCode()).isEqualTo(403);
            }
            String replacement = issue("orders", 3600);
            Instant rotated = Instant.now();
            for (int port : ports) {
                firstDecision(ports.indexOf(port), "rotation", rotated,
                        new HttpSource(port, replacement).post(EVENTS, good).statusCode(), 202);
                assertThat(new HttpSource(port, old).post(EVENTS, good).statusCode()).isEqualTo(202);
            }
            for (int port : ports) {
                // Both credentials and both replicas spend the same allowance. Two events remain, too few for three.
                assertThat(new HttpSource(port, old).post(EVENTS + "/batch", "[" + good + "," + renewed + "," + good + "]")
                        .statusCode()).isEqualTo(429);
            }
            assertThat(sql.executeUpdate("""
                    UPDATE ingestion_credentials SET revoked_at=clock_timestamp()
                    WHERE source_id='orders' AND expires_at < now() + interval '2 hours'
                    """)).isEqualTo(1);
            Instant withdrawn = Instant.now();
            for (int port : ports) {
                firstDecision(ports.indexOf(port), "withdrawal", withdrawn,
                        new HttpSource(port, old).post(EVENTS, good).statusCode(), 401);
                firstDecision(ports.indexOf(port), "replacement", withdrawn,
                        new HttpSource(port, replacement).post(EVENTS, renewed).statusCode(), 202);
            }
            for (int port : ports) {
                assertThat(new HttpSource(port, replacement).post(EVENTS, good).statusCode()).isEqualTo(429);
                assertThat(new HttpSource(port, beta).post(EVENTS, independent).statusCode()).isEqualTo(202);
            }
            assertThat(sql.executeUpdate("UPDATE ingestion_sources SET retired_at=now() WHERE source_id='shop'")).isOne();
            Instant retired = Instant.now();
            for (int port : ports) {
                HttpSource collector = new HttpSource(port, mysql);
                firstDecision(ports.indexOf(port), "retirement", retired,
                        collector.send(headers(collector.request(CHECK), INSTANCE).GET()).join().statusCode(), 401);
            }
            sql.execute("REVOKE EXECUTE ON FUNCTION resolve_ingestion_source(bytea) FROM auditflow_ingestion");
            Instant unavailable = Instant.now();
            try {
                for (int port : ports) {
                    HttpSource affected = new HttpSource(port, beta);
                    firstDecision(ports.indexOf(port), "outage", unavailable,
                            affected.post(EVENTS, independent).statusCode(), 503);
                    await().until(() -> affected.get("/actuator/health/readiness").statusCode() == 503);
                    assertThat(affected.get("/actuator/health/liveness").statusCode()).isEqualTo(200);
                }
            } finally {
                sql.execute("GRANT EXECUTE ON FUNCTION resolve_ingestion_source(bytea) TO auditflow_ingestion");
            }
            Instant restored = Instant.now();
            for (int port : ports) {
                firstDecision(ports.indexOf(port), "recovery", restored,
                        new HttpSource(port, beta).post(EVENTS, independent).statusCode(), 202);
            }
            assertEvidence(before);
        }
    }

    /** With the threads and limits of production, and more requests than either. */
    @Test
    void tokensOnOtherPathsAreNotLookedUpAndCostNoOtherCustomerAnything() throws SQLException {
        String beta = issue("other", 0);
        try (var app = replica(new String[0]); var db = owner(); var sql = db.createStatement()) {
            HttpSource nobody = new HttpSource(port(app), "af1_" + "0".repeat(64));
            HttpSource source = new HttpSource(port(app), beta);
            List<String> paths = List.of("/x", "/actuator", "/actuator/health/other", "//api/v1/events", "/%61piary");
            db.setAutoCommit(false);
            // Whoever looks a token up now has to wait
            sql.execute("LOCK TABLE ingestion_credentials IN ACCESS EXCLUSIVE MODE");
            List<CompletableFuture<HttpResponse<String>>> flood = new ArrayList<>();
            for (int i = 0; i < 1_000; i++) {
                flood.add(nobody.send(nobody.request(paths.get(i % paths.size())).GET()));
            }
            assertThat(new HttpSource(port(app), null).get("/actuator/health/liveness").statusCode()).isEqualTo(200);
            assertThat(flood).allSatisfy(answer -> assertThat(answer.join().statusCode()).isEqualTo(404));
            for (String path : paths) {
                assertThat(source.get(path).statusCode()).as(path).isEqualTo(404);
                assertThat(new HttpSource(port(app), null).get(path).statusCode()).as(path).isEqualTo(401);
            }
            db.rollback();
            assertThat(source.post(EVENTS, json(event("undisturbed", "beta"))).statusCode()).isEqualTo(202);
            assertThat(nobody.post(EVENTS, json(event("undisturbed", "beta"))).statusCode()).isEqualTo(401);
        }
    }

    private static final String COVERAGE = "/api/v1/source/coverage";

    private record Database(int port, String source, String customer, String instance, String token) {
        HttpRequest.Builder request(String path) {
            return new HttpSource(port, token).request(path).header("X-Audit-Instance", instance)
                    .header("X-Audit-Source", source).header("X-Audit-Customer", customer);
        }

        HttpResponse<String> state() {
            return new HttpSource(port, token).send(request(COVERAGE).GET()).join();
        }

        HttpResponse<String> claim(String json) {
            return post(COVERAGE, json).join();
        }

        CompletableFuture<HttpResponse<String>> post(String path, String json) {
            return new HttpSource(port, token).send(request(path).POST(HttpRequest.BodyPublishers.ofString(json)));
        }
    }

    private static Database database(int port, String source, String customer) throws SQLException {
        String instance = UUID.randomUUID().toString();
        try (var owner = owner(); var stmt = owner.createStatement()) {
            stmt.execute("INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)"
                    + " VALUES ('" + source + "', '" + customer + "', 'mysql', '" + instance + "', true, 'D')");
        }
        return new Database(port, source, customer, instance, issue(source, 0));
    }

    private static List<String> spans(String source) throws SQLException {
        try (var owner = owner(); var stmt = owner.createStatement(); var rows = stmt.executeQuery("""
                SELECT customer_id || ' ' || opened_because || ' '
                       || to_char(covered_from AT TIME ZONE 'UTC', 'HH24:MI:SS.US') || ' '
                       || to_char(covered_to AT TIME ZONE 'UTC', 'HH24:MI:SS.US')
                FROM source_coverage WHERE source_id = '%s' ORDER BY span""".formatted(source))) {
            List<String> found = new ArrayList<>();
            while (rows.next()) {
                found.add(rows.getString(1));
            }
            return found;
        }
    }

    @Test
    void aSourceConfirmsOnlyItsOwnCoverage() throws SQLException {
        try (var app = replica(); var db = owner(); var sql = db.createStatement()) {
            // Whatever the database defaults to, a claim that waited must see what it waited for
            sql.execute("ALTER ROLE source_reader SET default_transaction_isolation = 'repeatable read'");
            Database acme = database(port(app), "ledger-acme", "acme");
            Database beta = database(port(app), "ledger-beta", "beta");
            assertThat(acme.state().statusCode()).isEqualTo(200);
            assertThat(acme.state().body()).as("said, not left out").isEqualTo("{\"confirmedThrough\":null}");

            var recorded = acme.claim("""
                    {"from":"2026-01-01T00:00:00.000001Z","to":"2026-01-01T00:01:00.123456Z","reason":"FIRST_ENROLLMENT"}""");
            assertThat(recorded.statusCode()).isEqualTo(200);
            assertThat(recorded.body()).isEqualTo("{\"confirmedThrough\":\"2026-01-01T00:01:00.123456Z\"}");
            assertThat(acme.state().body()).isEqualTo(recorded.body());
            assertThat(beta.state().body()).as("another customer's history").isEqualTo("{\"confirmedThrough\":null}");
            assertThat(acme.claim("""
                    {"from":"2026-01-01T00:01:00.123456Z","to":"2026-01-01T00:02:00Z","reason":null}""").statusCode()).isEqualTo(200);
            assertThat(beta.claim("""
                    {"from":"2026-01-01T00:05:00Z","to":"2026-01-01T00:06:00Z"}""").statusCode()).isEqualTo(200);

            List<String> own = List.of("acme FIRST_ENROLLMENT 00:00:00.000001 00:02:00.000000");
            List<String> others = List.of("beta LEDGER_BEHIND 00:05:00.000000 00:06:00.000000");
            // Its own credential, with each part of the other customer's binding
            for (Database claimed : List.of(
                    new Database(acme.port, beta.source, acme.customer, acme.instance, acme.token),
                    new Database(acme.port, acme.source, beta.customer, acme.instance, acme.token),
                    new Database(acme.port, acme.source, acme.customer, beta.instance, acme.token),
                    new Database(acme.port, beta.source, beta.customer, beta.instance, acme.token))) {
                assertThat(claimed.state().statusCode()).isEqualTo(403);
                assertThat(claimed.claim("""
                        {"from":"2026-01-01T00:00:00Z","to":"2026-01-01T09:00:00Z"}""").statusCode()).isEqualTo(403);
            }
            String times = "\"from\":\"2026-01-01T00:00:00Z\",\"to\":\"2026-01-01T09:00:00Z\"";
            for (String body : List.of("{" + times + ",\"customerId\":\"beta\"}", "{" + times + ",\"sourceId\":\"ledger-beta\"}",
                    "{" + times + ",\"customer\":\"acme\"}", "{" + times + ",\"reason\":\"OPERATOR_SAID_SO\"}",
                    "{" + times + ",\"to\":\"2026-01-01T10:00:00Z\"}", "{" + times + "} {}", "[]", "null", "", "{}",
                    "{\"from\":\"yesterday\",\"to\":\"2026-01-01T09:00:00Z\"}",
                    "{\"from\":\"2026-01-01T00:02:00Z\",\"to\":\"2026-01-01T00:01:00Z\"}",
                    "{\"from\":\"2026-01-01T00:00:00Z\",\"to\":\"" + Instant.now().plusSeconds(600) + "\"}",
                    "{\"from\":\"-1000000000-01-01T00:00:00Z\",\"to\":\"+1000000000-12-31T00:00:00Z\"}")) {
                var refused = acme.claim(body);
                assertThat(refused.statusCode()).as(body).isEqualTo(400);
                assertThat(refused.body()).doesNotContain("coverage claim", "PL/pgSQL", "customer", "yesterday");
            }
            assertThat(acme.claim("{" + times + "," + " ".repeat(2000) + "\"reason\":null}").statusCode()).isEqualTo(413);
            assertThat(spans("ledger-acme")).isEqualTo(own);
            assertThat(spans("ledger-beta")).isEqualTo(others);

            HttpSource pushed = new HttpSource(port(app), issue("other", 0));
            assertThat(pushed.get(COVERAGE).statusCode()).as("an API source has no log to cover").isEqualTo(403);
            assertThat(pushed.post(COVERAGE, "{" + times + "}").statusCode()).isEqualTo(403);
        }
    }

    @Test
    void aClaimThatCannotBeDecidedIsNotAnAnswer() throws Exception {
        try (var app = replica(); var db = owner(); var sql = db.createStatement()) {
            Database source = database(port(app), "ledger-waits", "acme");
            String claim = "{\"from\":\"2026-01-01T00:00:00Z\",\"to\":\"2026-01-01T00:01:00Z\"}";
            // The filter finds the credential valid. It is withdrawn while the claim waits its turn.
            db.setAutoCommit(false);
            sql.execute("UPDATE ingestion_sources SET retired_at = now() WHERE source_id = 'ledger-waits'");
            var waiting = CompletableFuture.supplyAsync(() -> source.claim(claim));
            try (var watcher = owner(); var locks = watcher.createStatement()) {
                boolean blocked = false;
                while (!blocked && !waiting.isDone()) {
                    try (var row = locks.executeQuery("SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)")) {
                        row.next();
                        blocked = row.getBoolean(1);
                    }
                }
            }
            db.commit();
            db.setAutoCommit(true);
            assertThat(waiting.join().statusCode()).isEqualTo(403);
            assertThat(waiting.join().body()).doesNotContain("cannot confirm coverage", "PL/pgSQL");
            assertThat(spans("ledger-waits")).isEmpty();

            Database other = database(port(app), "ledger-outage", "beta");
            sql.execute("ALTER TABLE source_coverage RENAME TO unavailable_coverage");
            try {
                assertThat(other.state().statusCode()).as("not a first enrollment").isEqualTo(503);
                assertThat(other.claim(claim).statusCode()).isEqualTo(503);
                assertThat(other.claim(claim).body()).doesNotContain("source_coverage", "relation");
            } finally {
                sql.execute("ALTER TABLE unavailable_coverage RENAME TO source_coverage");
            }
            assertThat(other.claim(claim).statusCode()).isEqualTo(200);
        }
    }

    private static final Instant FIRST = Instant.parse("2026-01-01T00:00:00Z");

    /** A second of coverage after a break. */
    private static String claim(Instant from) {
        return "{\"from\":\"" + from + "\",\"to\":\"" + from.plusSeconds(1) + "\",\"reason\":\"EVENTS_REFUSED\"}";
    }

    /**
     * There are two connections for claims. A claim can wait in the database, here for an owner who
     * is about to withdraw the source, and whoever has several sources can have several that wait.
     */
    @Test
    void oneCustomersWaitingClaimsLeaveTheOthersAConnection() throws Exception {
        try (var app = replica(); var db = owner(); var sql = db.createStatement()) {
            Database beta = database(port(app), "free", "beta");
            List<Database> acme = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                acme.add(database(port(app), "held-" + i, "acme"));
            }
            assertThat(acme.get(0).claim(claim(FIRST)).statusCode()).isEqualTo(200);
            db.setAutoCommit(false);
            sql.execute("SELECT FROM ingestion_sources WHERE source_id LIKE 'held-%' FOR UPDATE");
            var waiting = acme.stream().map(source -> source.post(COVERAGE, claim(FIRST.plusSeconds(10)))).toList();
            Thread.sleep(500); // for all of them to get as far as they can
            for (int round = 0; round < 5; round++) {
                assertThat(beta.claim(claim(FIRST.plusSeconds(10 * round))).statusCode()).isEqualTo(200);
            }
            assertThat(waiting).as("still held").noneMatch(CompletableFuture::isDone);
            db.commit();
            waiting.forEach(answer -> assertThat(answer.join().statusCode()).isIn(200, 503));
        }
    }

    /** Claims and new earliest times of one source wait for each other in the database, with a connection each. */
    @Test
    void oneCustomersManySourcesKeepNobodyElseOut() throws Exception {
        try (var app = replica("--audit.ingestion.topic=busy-events", "--audit.ingestion.rate-limit.enabled=false",
                "--audit.ingestion.coverage-rate-limit.requests-per-second=100000")) {
            Database beta = database(port(app), "calm", "beta");
            AtomicBoolean enough = new AtomicBoolean();
            AtomicLong asked = new AtomicLong();
            Instant now = Instant.now();
            Set<Integer> claims = ConcurrentHashMap.newKeySet();
            Set<Integer> events = ConcurrentHashMap.newKeySet();
            List<CompletableFuture<Void>> running = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                Database acme = database(port(app), "busy-" + i, "acme");
                running.add(askUntil(enough, claims, () -> acme.post(COVERAGE, claim(FIRST.plusSeconds(10 * asked.incrementAndGet())))));
                for (int j = 0; j < 10; j++) {
                    running.add(askUntil(enough, events, () -> {
                        long next = asked.incrementAndGet();
                        return acme.post(EVENTS, json(event("early-" + next, "acme", "occurredAt", now.minusMillis(next))));
                    }));
                }
            }
            try {
                await().until(() -> claims.contains(200) && events.contains(202));
                // Without a connection a request fails after two seconds
                for (int round = 0; round < 60; round++) {
                    assertThat(beta.claim(claim(FIRST.plusSeconds(10 * round))).statusCode()).isEqualTo(200);
                    assertThat(beta.post(EVENTS, json(event("calm-" + round, "beta"))).join().statusCode()).isEqualTo(202);
                }
            } finally {
                enough.set(true);
                running.forEach(CompletableFuture::join);
            }
        }
    }

    private static CompletableFuture<Void> askUntil(AtomicBoolean enough, Set<Integer> answers,
                                                    Supplier<CompletableFuture<HttpResponse<String>>> request) {
        return request.get().thenCompose(answer -> {
            answers.add(answer.statusCode());
            return enough.get() ? CompletableFuture.completedFuture(null) : askUntil(enough, answers, request);
        });
    }

    // Acknowledgement is the provisioning client's return from the committed operation.
    private static void firstDecision(int replica, String change, Instant acknowledged, int status, int expected) {
        System.out.printf("ingestion replica %d %s ack=%s first=%d elapsed=%dms%n",
                replica, change, acknowledged, status, Duration.between(acknowledged, Instant.now()).toMillis());
        assertThat(status).as("%s on replica %d", change, replica).isEqualTo(expected);
    }

    private static HttpRequest.Builder headers(HttpRequest.Builder request, String instance) {
        return request.header("X-Audit-Instance", instance).header("X-Audit-Source", "shop")
                .header("X-Audit-Customer", "acme");
    }

    private static KafkaConsumer<String, String> consumer() {
        return new KafkaConsumer<>(Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()),
                new StringDeserializer(), new StringDeserializer());
    }

    private static Map<TopicPartition, Long> ends() {
        try (var consumer = consumer()) {
            return consumer.endOffsets(consumer.partitionsFor("audit-events").stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList());
        }
    }

    /** Everything that arrived since, and nothing else. */
    private static void assertEvidence(Map<TopicPartition, Long> since) {
        List<String> received = new ArrayList<>();
        try (var consumer = consumer()) {
            consumer.assign(since.keySet());
            since.forEach(consumer::seek);
            var end = consumer.endOffsets(since.keySet());
            while (since.keySet().stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    assertThat(record.value()).doesNotContain("excluded-secret", "rawLog");
                    AuditEvent event = AuditJson.mapper().readValue(record.value(), AuditEvent.class);
                    assertThat(record.key()).isEqualTo(event.getCustomerId());
                    if ("orders".equals(event.getSourceId())) {
                        assertThat(event.getQuery()).isEqualTo("SELECT doc ?");
                    }
                    received.add(event.getCustomerId() + ":" + event.getSourceId() + ":" + event.getEventId());
                });
            }
        }
        assertThat(received).hasSize(14);
        assertThat(received.stream().filter("acme:orders:common"::equals)).hasSize(6);
        assertThat(received.stream().filter("acme:orders:renewed"::equals)).hasSize(2);
        assertThat(received.stream().filter("acme:shop:approved"::equals)).hasSize(2);
        assertThat(received.stream().filter("beta:other:common"::equals)).hasSize(4);
    }
}

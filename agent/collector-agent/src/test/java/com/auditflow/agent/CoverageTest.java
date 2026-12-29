package com.auditflow.agent;

import com.auditflow.agent.collector.CoverageClaim;
import com.auditflow.agent.collector.MySqlGeneralLogCollector;
import com.auditflow.agent.publish.IngestionPublisher;
import com.auditflow.common.json.AuditJson;
import com.github.dockerjava.api.model.ExposedPort;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsServer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.PermissionDeniedDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
import javax.sql.DataSource;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the ledger says about the logs of two customers, after what can happen
 * to a log or a collector. Both servers are real, and so is the registry. Only
 * the HTTP between them is a stand-in, for what SourceEnrollmentTest covers.
 */
@Testcontainers(disabledWithoutDocker = true)
class CoverageTest {

    @Container
    static final MySQLContainer ACME_SERVER = mysql();
    @Container
    static final MySQLContainer BETA_SERVER = mysql();
    @Container
    static final PostgreSQLContainer REGISTRY = new PostgreSQLContainer("postgres:16-alpine");

    @TempDir
    static Path keys;
    @TempDir
    Path directory;

    private static SSLSocketFactory systemTrust;
    private static HttpsServer intake;
    private static JdbcTemplate ledger;
    private static int sources;

    private Source acme;
    private Source beta;

    /** What intake answers instead of its own decision; 0 leaves it alone. */
    private static volatile int batchStatus;
    private static volatile int verifyStatus;
    private static volatile int stateStatus;
    private static volatile int claimStatus;
    /** How many claims of one poll are taken before the answer is 429. */
    private static volatile int claimsUntilLimit;
    private static volatile int claimsInPoll;
    /** The claim is stored, and then the answer is lost. */
    private static volatile boolean loseAnswer;
    private static volatile String claimAnswer;
    /** Approval is withdrawn, or cannot be read, once the claim is stored. */
    private static volatile int verifyStatusAfterClaim;

    private record Delivered(String customer, String id, String action, String user, String query, Instant at) {
    }

    private static final List<Delivered> delivered = new CopyOnWriteArrayList<>();
    private static final List<String> claims = new CopyOnWriteArrayList<>();

    private static MySQLContainer mysql() {
        return new MySQLContainer("mysql:9").withDatabaseName("shop").withUsername("test").withPassword("test")
                .withConfigurationOverride("mysql-conf");
    }

    @BeforeAll
    static void start() throws Exception {
        Flyway.configure().dataSource(REGISTRY.getJdbcUrl(), REGISTRY.getUsername(), REGISTRY.getPassword()).load().migrate();
        ledger = new JdbcTemplate(new SingleConnectionDataSource(REGISTRY.getJdbcUrl(), REGISTRY.getUsername(),
                REGISTRY.getPassword(), true));
        ledger.execute("CREATE ROLE intake LOGIN PASSWORD 'synthetic' IN ROLE auditflow_ingestion");
        for (MySQLContainer server : List.of(ACME_SERVER, BETA_SERVER)) {
            var root = connection(server, "root", "test");
            var db = new JdbcTemplate(root);
            db.execute("CREATE USER agent IDENTIFIED BY 'read-only'");
            db.execute("GRANT SELECT ON mysql.general_log TO agent");
            root.destroy();
        }

        intake = PackagedJarIT.secureReceiver(keys);
        intake.createContext("/api/v1/events/batch", exchange -> answer(exchange, CoverageTest::batch));
        intake.createContext("/api/v1/source/verify", exchange -> answer(exchange, CoverageTest::verify));
        intake.createContext("/api/v1/source/coverage", exchange -> answer(exchange, CoverageTest::coverage));
        intake.start();
        KeyStore trusted = KeyStore.getInstance(keys.resolve("trust.p12").toFile(), "fixture".toCharArray());
        var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(trusted);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, managers.getTrustManagers(), null);
        systemTrust = HttpsURLConnection.getDefaultSSLSocketFactory();
        HttpsURLConnection.setDefaultSSLSocketFactory(context.getSocketFactory());
    }

    /** To the port that the server has now, which is another one after a restart. */
    private static SingleConnectionDataSource connection(MySQLContainer server, String user, String password) {
        String port = server.getCurrentContainerInfo().getNetworkSettings().getPorts().getBindings()
                .get(ExposedPort.tcp(3306))[0].getHostPortSpec();
        return new SingleConnectionDataSource("jdbc:mysql://" + server.getHost() + ":" + port + "/mysql", user, password, true);
    }

    @AfterAll
    static void stop() {
        if (systemTrust != null) {
            HttpsURLConnection.setDefaultSSLSocketFactory(systemTrust);
        }
        if (intake != null) {
            intake.stop(0);
        }
    }

    @BeforeEach
    void enroll() {
        batchStatus = verifyStatus = stateStatus = claimStatus = verifyStatusAfterClaim = 0;
        claimsUntilLimit = Integer.MAX_VALUE;
        loseAnswer = false;
        claimAnswer = null;
        delivered.clear();
        claims.clear();
        ledger.execute("TRUNCATE source_coverage, ingestion_credentials, ingestion_sources");
        sources++;
        acme = new Source("acme", ACME_SERVER);
        beta = new Source("beta", BETA_SERVER);
    }

    @AfterEach
    void disconnect() {
        acme.disconnect();
        beta.disconnect();
    }

    private record Answer(int status, String body) {
    }

    private interface Handler {
        Answer handle(HttpExchange request, String body) throws SQLException;
    }

    private static void answer(HttpExchange exchange, Handler handler) throws IOException {
        try (exchange) {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Answer answer;
            try {
                answer = handler.handle(exchange, body);
            } catch (SQLException e) {
                answer = new Answer("42501".equals(e.getSQLState()) ? 403 : "22023".equals(e.getSQLState()) ? 400 : 503, "");
            }
            byte[] bytes = answer.body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(answer.status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                exchange.getResponseBody().write(bytes);
            }
        }
    }

    /** Permanently refuses what asks for it. */
    private static Answer batch(HttpExchange request, String body) {
        if (batchStatus != 0) {
            return new Answer(batchStatus, "");
        }
        String customer = request.getRequestHeaders().getFirst("X-Audit-Customer");
        List<String> rejected = new ArrayList<>();
        int index = 0;
        JsonNode events = AuditJson.mapper().readTree(body);
        for (JsonNode event : events) {
            assertThat(event.get("customerId").asString()).isEqualTo(customer);
            String query = event.hasNonNull("query") ? event.get("query").asString() : "";
            if (query.contains("refuse_me")) {
                rejected.add("{\"index\":" + index + "}");
            } else {
                delivered.add(new Delivered(customer, event.get("eventId").asString(),
                        event.get("action").asString(), event.get("userId").asString(), query,
                        Instant.parse(event.get("occurredAt").asString())));
            }
            index++;
        }
        return new Answer(200, "{\"accepted\":" + (events.size() - rejected.size()) + ",\"rejected\":" + rejected + "}");
    }

    private static Answer verify(HttpExchange request, String body) throws SQLException {
        return verifyStatus != 0 ? new Answer(verifyStatus, "") : new Answer(proven(request) ? 204 : 403, "");
    }

    private static Answer coverage(HttpExchange request, String body) throws SQLException {
        if (!proven(request)) {
            return new Answer(403, "");
        }
        boolean asks = request.getRequestMethod().equals("GET");
        int instead = asks ? stateStatus : ++claimsInPoll > claimsUntilLimit ? 429 : claimStatus;
        if (instead != 0) {
            return new Answer(instead, "");
        }
        try (var db = DriverManager.getConnection(REGISTRY.getJdbcUrl(), "intake", "synthetic");
             var query = db.prepareStatement(asks ? "SELECT source_coverage_state(?)"
                     : "SELECT record_source_coverage(?, ?::timestamptz, ?::timestamptz, ?)")) {
            query.setBytes(1, digest(request.getRequestHeaders().getFirst("X-Audit-Token")));
            if (!asks) {
                JsonNode claim = AuditJson.mapper().readTree(body);
                assertThat(claim.propertyNames()).containsExactlyInAnyOrder("from", "to", "reason");
                claims.add(request.getRequestHeaders().getFirst("X-Audit-Customer") + " " + body);
                query.setString(2, claim.get("from").asString());
                query.setString(3, claim.get("to").asString());
                query.setString(4, claim.get("reason").isNull() ? null : claim.get("reason").asString());
            }
            try (var row = query.executeQuery()) {
                row.next();
                if (!asks && verifyStatusAfterClaim != 0) {
                    verifyStatus = verifyStatusAfterClaim;
                }
                OffsetDateTime through = row.getObject(1, OffsetDateTime.class);
                if (!asks && loseAnswer) {
                    return new Answer(503, "");
                }
                return new Answer(200, !asks && claimAnswer != null ? claimAnswer : "{\"confirmedThrough\":"
                        + (through == null ? "null" : "\"" + through.toInstant() + "\"") + "}");
            }
        }
    }

    private static boolean proven(HttpExchange request) throws SQLException {
        var headers = request.getRequestHeaders();
        try (var db = DriverManager.getConnection(REGISTRY.getJdbcUrl(), "intake", "synthetic");
             var query = db.prepareStatement("SELECT customer_id, source_id, mysql_instance FROM resolve_ingestion_source(?)")) {
            query.setBytes(1, digest(headers.getFirst("X-Audit-Token")));
            try (var row = query.executeQuery()) {
                return row.next() && row.getString(1).equals(headers.getFirst("X-Audit-Customer"))
                        && row.getString(2).equals(headers.getFirst("X-Audit-Source"))
                        && row.getString(3).equals(headers.getFirst("X-Audit-Instance"));
            }
        }
    }

    private static byte[] digest(String token) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private record Span(Instant claimed, Instant from, Instant to, String because) {
    }

    /** What a report shows before a span that is not the first. */
    private static void assertGap(List<Span> spans, int index, String because, Instant includes, Instant andIncludes) {
        Span span = spans.get(index);
        Instant end = spans.get(index - 1).to;
        assertThat(span.because).isEqualTo(because);
        assertThat(List.of(includes, andIncludes)).allSatisfy(time ->
                assertThat(time).isBetween(span.claimed.isBefore(end) ? span.claimed : end, span.from));
    }

    /** The gap shows at once, at the end of what was proven, and has no end yet. */
    private void assertOpenGap(List<Span> before) {
        Instant proven = before.get(before.size() - 1).to;
        assertThat(acme.spans()).startsWith(before.toArray(Span[]::new)).hasSize(before.size() + 1)
                .last().isEqualTo(new Span(proven, proven, proven, "RECORDING_OFF"));
    }

    /** One customer's server and the collector that reads it. */
    private final class Source {
        private final String customer;
        private final MySQLContainer server;
        private final SourceBinding binding;
        private final String token;
        private final Path checkpoint;
        private SingleConnectionDataSource root;
        private JdbcTemplate db;
        private SingleConnectionDataSource reader;
        private String moment;
        private Runnable action;
        private MySqlGeneralLogCollector collector;
        private IngestionPublisher publisher;

        Source(String customer, MySQLContainer server) {
            this.customer = customer;
            this.server = server;
            connect();
            db.execute("SET GLOBAL general_log = ON");
            db.execute("TRUNCATE TABLE mysql.general_log");
            String instance = db.queryForObject("SELECT @@global.server_uuid", String.class);
            binding = new SourceBinding(customer, customer + "-shop-" + sources, instance);
            ledger.update("INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)"
                    + " VALUES (?, ?, 'mysql', ?::uuid, true, 'A')", binding.source(), customer, instance);
            token = ledger.queryForObject("SELECT token FROM issue_ingestion_credential(?)", String.class, binding.source());
            checkpoint = directory.resolve(customer + ".checkpoint");
            restart(Duration.ZERO, 500);
        }

        private void connect() {
            root = connection(server, "root", "test");
            reader = connection(server, "agent", "read-only");
            db = new JdbcTemplate(root);
            db.execute("SET time_zone = '+00:00'");
        }

        void disconnect() {
            root.destroy();
            reader.destroy();
        }

        /** Its configuration switches the log on. */
        void restartServer() throws InterruptedException {
            disconnect();
            server.getDockerClient().restartContainerCmd(server.getContainerId()).exec();
            for (int attempt = 0; ; attempt++) {
                try {
                    connect();
                    break;
                } catch (DataAccessException starting) {
                    root.destroy();
                    if (attempt == 120) {
                        throw starting;
                    }
                    Thread.sleep(500);
                }
            }
            restart();
        }

        /** Does something once, just before the collector sends the next statement that contains this. */
        void before(String statement, Runnable action) {
            this.moment = statement;
            this.action = action;
        }

        private <T> T watched(Class<T> type, T real) {
            return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
                if (moment != null && args != null && args.length > 0
                        && args[0] instanceof String sql && sql.contains(moment)) {
                    moment = null;
                    action.run();
                }
                try {
                    Object result = method.invoke(real, args);
                    return result instanceof Connection next ? watched(Connection.class, next)
                            : result instanceof PreparedStatement next ? watched(PreparedStatement.class, next)
                            : result instanceof Statement next ? watched(Statement.class, next) : result;
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            }));
        }

        /** Moves the clock that the collector sees; 0 is right. */
        void clockAhead(int seconds) {
            new JdbcTemplate(reader).execute("SET timestamp = " + (seconds == 0 ? "DEFAULT"
                    : now().plusSeconds(seconds).getEpochSecond()));
        }

        void restart() {
            restart(Duration.ZERO, 500);
        }

        /** A new process, with nothing but what is on disk. */
        void restart(Duration lookback, int batchSize) {
            publisher();
            collector = new MySqlGeneralLogCollector(watched(DataSource.class, reader), binding, "shop", batchSize, checkpoint.toString(), lookback,
                    () -> publisher.confirmedThrough());
        }

        private void publisher() {
            publisher = new IngestionPublisher("https://127.0.0.1:" + intake.getAddress().getPort(), token, false,
                    checkpoint.toString(), binding);
        }

        /** @return whether the collector is ready to go on, which it is not while it waits after a failure */
        boolean poll() {
            // as if the wait after the last failure was over
            publisher();
            claimsInPoll = 0;
            new AgentRunner(List.of(collector), publisher).poll();
            return publisher.ready();
        }

        /** A log that starts with this row. */
        void logWith(String time, String statement) {
            db.execute("SET GLOBAL general_log = OFF");
            db.execute("CREATE TABLE mysql.earlier_log LIKE mysql.general_log");
            db.execute("INSERT INTO mysql.earlier_log VALUES (" + time + ", 'root[root] @ localhost []', 7, 1, 'Query', '"
                    + statement + "')");
            db.execute("RENAME TABLE mysql.general_log TO mysql.replaced_log, mysql.earlier_log TO mysql.general_log");
            db.execute("DROP TABLE mysql.replaced_log");
            db.execute("SET GLOBAL general_log = ON");
        }

        void run(String alias) {
            db.execute("SELECT 1 AS " + alias);
        }

        /** @return when it really was */
        Instant runIn(String zone, String alias) {
            db.execute("SET time_zone = '" + zone + "'");
            run(alias);
            db.execute("SET time_zone = '+00:00'");
            return now();
        }

        /** By the clock that dates the rows of the log. */
        Instant now() {
            BigDecimal seconds = db.queryForObject("SELECT UNIX_TIMESTAMP(NOW(6))", BigDecimal.class);
            return Instant.ofEpochSecond(seconds.longValue(),
                    seconds.remainder(BigDecimal.ONE).movePointRight(9).longValue());
        }

        List<Span> spans() {
            return ledger.query("""
                    SELECT claimed_from, covered_from, covered_to, opened_because FROM source_coverage
                    WHERE customer_id = ? AND source_id = ? ORDER BY span""", (row, number) -> new Span(
                    row.getObject(1, OffsetDateTime.class).toInstant(), row.getObject(2, OffsetDateTime.class).toInstant(),
                    row.getObject(3, OffsetDateTime.class).toInstant(), row.getString(4)), customer, binding.source());
        }

        List<String> reasons() {
            return spans().stream().map(Span::because).toList();
        }

        List<Delivered> received(String alias) {
            return delivered.stream().filter(event -> event.customer.equals(customer) && event.query.endsWith(alias)).toList();
        }

        /** As if no row was written for an hour. */
        void afterAnHourOfSilence() throws IOException {
            String before = saved();
            Files.writeString(checkpoint, before.replaceAll("\"highest\":\"[^\"]+\"",
                    "\"highest\":\"" + now().minus(Duration.ofHours(1)) + "\""));
            assertThat(saved()).isNotEqualTo(before);
            restart();
        }

        /** Leaves what the last release would have saved. */
        void savedByTheLastRelease() throws IOException {
            ObjectNode cursor = (ObjectNode) AuditJson.mapper().readTree(saved()).get("cursor");
            ((ObjectNode) cursor.get("log")).retain("recording", "settings", "changedAt");
            cursor.remove("highest");
            Files.writeString(checkpoint, AuditJson.mapper().writeValueAsString(Map.of("binding", binding, "cursor", cursor)));
            restart();
        }

        String saved() throws IOException {
            return Files.exists(checkpoint) ? Files.readString(checkpoint) : null;
        }
    }

    @Test
    void coverageStartsAtEnrollmentAndGrowsWithWhatIsDelivered() throws Exception {
        Instant before = acme.now();
        assertThat(acme.poll()).isTrue();
        Instant enrolled = acme.now();
        acme.run("first_marker");
        assertThat(acme.poll()).isTrue();

        assertThat(acme.received("first_marker")).hasSize(1);
        assertThat(acme.spans()).singleElement().satisfies(span -> {
            assertThat(span.because).isEqualTo("FIRST_ENROLLMENT");
            assertThat(span.from).isBetween(before, enrolled);
            assertThat(span.to).isAfterOrEqualTo(acme.received("first_marker").get(0).at);
        });
        assertThat(acme.saved()).isNotNull();
        assertThat(beta.spans()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"301", "400", "401", "403", "429", "503", "answer lost", "{}", "not json",
            "{\"confirmedThrough\":null}", "{\"confirmedThrough\":\"2020-01-01T00:00:00Z\"}", "withdrawn"})
    void theCheckpointWaitsForTheClaimAndThePageIsRepeated(String failure) throws Exception {
        acme.poll();
        String before = acme.saved();
        claims.clear();
        acme.run("held_marker");
        switch (failure) {
            case "answer lost" -> loseAnswer = true;
            case "withdrawn" -> verifyStatusAfterClaim = 503;
            default -> {
                if (failure.matches("\\d+")) {
                    claimStatus = Integer.parseInt(failure);
                } else {
                    claimAnswer = failure;
                }
            }
        }
        assertThat(acme.poll()).as("backs off").isFalse();
        assertThat(acme.saved()).isEqualTo(before);

        claimStatus = verifyStatus = verifyStatusAfterClaim = 0;
        loseAnswer = false;
        claimAnswer = null;
        assertThat(acme.poll()).isTrue();
        assertThat(acme.saved()).isNotEqualTo(before);
        assertThat(claims.stream().distinct()).as("the identical claim").hasSize(1);
        // A process that only has the disk repeats the start and the event ids too
        Files.writeString(acme.checkpoint, before);
        acme.restart();
        assertThat(acme.poll()).isTrue();
        assertThat(acme.received("held_marker")).hasSizeGreaterThan(1)
                .extracting(Delivered::id).containsOnly(acme.received("held_marker").get(0).id);
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
    }

    /** Intake limits how often one source may claim, and a page can need several. */
    @Test
    void aClaimThatHasToWaitKeepsItsPlace() throws Exception {
        acme.poll();
        acme.run("refuse_me");
        acme.run("kept_marker");
        acme.db.execute("TRUNCATE TABLE mysql.general_log");
        acme.run("refuse_me");
        acme.run("refuse_me_too");
        String before = acme.saved();
        claims.clear();
        claimsUntilLimit = 2;
        assertThat(acme.poll()).isFalse();
        assertThat(acme.poll()).isFalse();
        assertThat(acme.saved()).isEqualTo(before);
        claimsUntilLimit = Integer.MAX_VALUE;
        assertThat(acme.poll()).isTrue();
        assertThat(acme.saved()).isNotEqualTo(before);
        assertThat(claims.stream().distinct()).as("the same three each time").hasSize(3);
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "LOG_REPLACED", "EVENTS_REFUSED");
    }

    @Test
    void aBacklogSpendsNoClaimsOnPagesThatProveNothing() {
        acme.restart(Duration.ZERO, 5);
        acme.poll();
        claims.clear();
        for (int i = 0; i < 40; i++) {
            acme.run("backlog_marker");
        }
        acme.poll();
        assertThat(acme.received("backlog_marker")).hasSize(40);
        assertThat(claims).hasSize(1);
    }

    @Test
    void nothingIsClaimedForWhatWasNotDelivered() throws Exception {
        acme.poll();
        List<Span> before = acme.spans();
        acme.run("undelivered_marker");
        batchStatus = 503;
        assertThat(acme.poll()).isFalse();
        assertThat(acme.spans()).isEqualTo(before);
    }

    @Test
    void aLostCheckpointReplaysWhatIsLeftAndShowsAGapToItsCustomerOnly() throws Exception {
        acme.restart(Duration.ofHours(1), 500);
        for (Source source : List.of(acme, beta)) {
            source.poll();
            source.run("same_marker");
            source.poll();
        }
        List<Span> untouched = beta.spans();
        String original = acme.received("same_marker").get(0).id;
        Files.delete(acme.checkpoint);
        acme.run("while_lost");
        Instant during = acme.now();
        acme.restart();
        assertThat(acme.poll()).isTrue();

        assertThat(acme.received("same_marker")).hasSize(2).extracting(Delivered::id).containsOnly(original);
        assertThat(acme.received("while_lost")).hasSize(1);
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "CHECKPOINT_LOST");
        assertGap(acme.spans(), 1, "CHECKPOINT_LOST", acme.received("while_lost").get(0).at, during);
        assertThat(beta.spans()).isEqualTo(untouched);
        assertThat(beta.received("while_lost")).isEmpty();

        acme.poll();
        assertThat(acme.reasons()).as("it goes on from there").hasSize(2);
    }

    /** Where a page ends depends on when it is read. What an event says must not. */
    @Test
    void theSameLogReadInOtherPagesSaysTheSameOfEachEvent() throws Exception {
        for (int i = 0; i < 6; i++) {
            var session = connection(ACME_SERVER, "root", "test");
            new JdbcTemplate(session).execute("SELECT 1 AS paged_" + i);
            session.destroy();
        }
        for (int batchSize : List.of(1, 2, 3, 500)) {
            Files.deleteIfExists(acme.checkpoint);
            acme.restart(Duration.ofHours(1), batchSize);
            for (int i = 0; i < 20 && acme.received("paged_5").size() <= List.of(1, 2, 3, 500).indexOf(batchSize); i++) {
                assertThat(acme.poll()).isTrue();
            }
        }
        assertThat(delivered).extracting(Delivered::action).contains("LOGIN_ATTEMPT", "LOGIN_SUCCESS");
        assertThat(new HashSet<>(delivered)).extracting(Delivered::id).doesNotHaveDuplicates();
    }

    @ParameterizedTest
    @ValueSource(ints = {403, 429, 503})
    void aRegistryThatDoesNotAnswerIsNotAFirstEnrollment(int status) throws Exception {
        acme.run("early_marker");
        acme.restart(Duration.ofHours(1), 500);
        stateStatus = status;
        assertThat(acme.poll()).isFalse();
        assertThat(delivered).isEmpty();
        assertThat(claims).isEmpty();
        assertThat(acme.saved()).isNull();
    }

    @Test
    void whatALookbackFindsIsDeliveredButNotProven() throws Exception {
        acme.run("before_enrollment");
        Instant enrolled = acme.now();
        acme.restart(Duration.ofHours(1), 500);
        acme.poll();
        assertThat(acme.received("before_enrollment")).hasSize(1);
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
        assertThat(acme.spans().get(0).from).isAfterOrEqualTo(enrolled);
    }

    @Test
    void aReplacedLogIsAGapUpToWhereItWasNoticed() throws Exception {
        acme.poll();
        beta.poll();
        acme.run("erased_marker");
        Instant erased = acme.now();
        acme.db.execute("TRUNCATE TABLE mysql.general_log");
        acme.run("in_new_log");
        Instant noticed = acme.now();
        claimStatus = 503;
        assertThat(acme.poll()).isFalse();
        claimStatus = 0;
        loseAnswer = true;
        assertThat(acme.poll()).isFalse();
        loseAnswer = false;
        assertThat(acme.poll()).isTrue();
        beta.poll();

        assertThat(acme.received("erased_marker")).isEmpty();
        assertThat(acme.received("in_new_log")).isNotEmpty();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "LOG_REPLACED");
        assertGap(acme.spans(), 1, "LOG_REPLACED", erased, noticed);
        assertThat(beta.reasons()).containsExactly("FIRST_ENROLLMENT");
    }

    @Test
    void nothingIsCoveredWhileTheLogIsOff() throws Exception {
        acme.poll();
        acme.db.execute("SET GLOBAL general_log = OFF");
        List<Span> before = acme.spans();
        acme.run("unseen_marker");
        Instant unseen = acme.now();
        acme.poll();
        acme.poll();
        assertOpenGap(before);

        acme.db.execute("SET GLOBAL general_log = ON");
        Instant on = acme.now();
        acme.poll();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF");
        assertGap(acme.spans(), 1, "RECORDING_OFF", unseen, on);
        assertThat(acme.spans().get(1).to).isAfterOrEqualTo(on);
    }

    @Test
    void aLogThatWasOffBetweenTwoPollsIsAGapToo() throws Exception {
        acme.poll();
        acme.poll();
        acme.db.execute("SET GLOBAL general_log = OFF");
        Instant off = acme.now();
        // The time of a change must not be taken from the session that made it
        acme.db.execute("SET timestamp = 1700000000");
        acme.db.execute("SET GLOBAL general_log = ON");
        acme.db.execute("SET timestamp = DEFAULT");
        Instant on = acme.now();
        acme.poll();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF");
        assertGap(acme.spans(), 1, "RECORDING_OFF", off, on);
    }

    @Test
    void anUnreadableLogIsNotCoverage() throws Exception {
        acme.poll();
        List<Span> before = acme.spans();
        acme.db.execute("REVOKE SELECT ON mysql.general_log FROM agent");
        Instant unreadable;
        try {
            unreadable = acme.now();
            acme.poll();
            acme.poll();
            assertOpenGap(before);
        } finally {
            acme.db.execute("GRANT SELECT ON mysql.general_log TO agent");
        }
        Instant readable = acme.now();
        acme.poll();
        assertGap(acme.spans(), 1, "RECORDING_OFF", unreadable, readable);
        assertThat(acme.spans()).hasSize(2);
    }

    @Test
    void aCheckpointLostWhileTheLogIsOffKeepsBothReasons() throws Exception {
        acme.poll();
        Files.delete(acme.checkpoint);
        acme.db.execute("SET GLOBAL general_log = OFF");
        acme.restart();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "CHECKPOINT_LOST", "RECORDING_OFF");
        assertThat(acme.spans().get(2).to).as("nothing is covered since the loss").isEqualTo(acme.spans().get(1).from);
        acme.db.execute("SET GLOBAL general_log = ON");
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "CHECKPOINT_LOST", "RECORDING_OFF");
    }

    @Test
    void refusedEventsOnOnePageAreOneGapAroundAllOfThem() throws Exception {
        acme.poll();
        beta.poll();
        Instant first = acme.now();
        acme.run("refuse_me");
        acme.run("kept_marker");
        acme.run("refuse_me_too");
        Instant last = acme.now();
        loseAnswer = true;
        assertThat(acme.poll()).isFalse();
        loseAnswer = false;
        assertThat(acme.poll()).isTrue();
        acme.poll();
        beta.poll();

        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "EVENTS_REFUSED");
        assertGap(acme.spans(), 1, "EVENTS_REFUSED", first, acme.received("kept_marker").get(0).at);
        assertThat(acme.spans().get(1).from).as("up to the second refusal")
                .isBetween(acme.received("kept_marker").get(0).at, last);
        assertThat(beta.reasons()).containsExactly("FIRST_ENROLLMENT");
    }

    /** Any session can choose the time zone that its rows are dated in. */
    @Test
    void aRefusedEventWithAMisleadingTimeNeitherHidesNorStopsAnything() throws Exception {
        acme.poll();
        Instant actual = acme.runIn("-05:00", "refuse_me");
        assertThat(acme.poll()).isTrue();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "TIMES_UNCERTAIN", "EVENTS_REFUSED");
        assertGap(acme.spans(), 1, "TIMES_UNCERTAIN", actual, actual);
        assertGap(acme.spans(), 2, "EVENTS_REFUSED", actual.minus(Duration.ofHours(4)), actual);

        actual = acme.runIn("+05:00", "refuse_me");
        assertThat(acme.poll()).as("no waiting until that time comes").isTrue();
        assertGap(acme.spans(), 1, "TIMES_UNCERTAIN", actual, actual);
        assertGap(acme.spans(), 2, "EVENTS_REFUSED", actual, actual);
        for (int i = 0; i < 3; i++) {
            acme.runIn("-05:00", "refuse_me");
            acme.poll();
        }
        assertThat(acme.spans()).as("nothing was proven in between, so it is still one gap").hasSize(3);

        acme.run("on_time");
        acme.poll();
        assertThat(acme.spans().get(2).to).isAfterOrEqualTo(acme.received("on_time").get(0).at);
        assertThat(acme.spans()).hasSize(3);
    }

    /** The event is in a report on another period. The one in which it happened must not look whole without it. */
    @ParameterizedTest
    @ValueSource(strings = {"-13:59", "-00:01", "+00:01", "+14:00"})
    void aRowWithTheTimeOfAnotherZoneIsAGapWhereItWasWritten(String zone) throws Exception {
        acme.poll();
        beta.poll();
        Instant proven = acme.spans().get(0).to;
        acme.run("on_time");
        Instant written = acme.runIn(zone, "elsewhere_marker");
        loseAnswer = true;
        assertThat(acme.poll()).isFalse();
        loseAnswer = false;
        assertThat(acme.poll()).isTrue();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "TIMES_UNCERTAIN");
        assertGap(acme.spans(), 1, "TIMES_UNCERTAIN", proven, written);
        assertThat(Duration.between(acme.received("elsewhere_marker").get(0).at, written).abs())
                .as("the time of the event stays as it is").isGreaterThan(Duration.ofSeconds(55));
        assertThat(acme.received("elsewhere_marker")).extracting(Delivered::id).containsOnly(acme.received("elsewhere_marker").get(0).id);

        written = acme.runIn(zone, "elsewhere_again");
        acme.poll();
        assertThat(acme.spans()).hasSize(2);
        assertGap(acme.spans(), 1, "TIMES_UNCERTAIN", proven, written);
        acme.run("after_marker");
        acme.poll();
        beta.poll();
        assertThat(acme.spans()).hasSize(2);
        assertThat(acme.spans().get(1).to).isAfterOrEqualTo(acme.received("after_marker").get(0).at);
        assertThat(beta.reasons()).containsExactly("FIRST_ENROLLMENT");
    }

    /** Then nothing on the page shows it, because all the rows after it come later. */
    @Test
    void aMisdatedRowIsComparedWithTheRowsFromBeforeARestart() {
        acme.poll();
        Instant written = acme.runIn("-00:01", "elsewhere_marker");
        acme.restart();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "TIMES_UNCERTAIN");
        assertGap(acme.spans(), 1, "TIMES_UNCERTAIN", written, written);
    }

    /** What others logged last is two hours old, and the row an hour. The collector was there in between. */
    @Test
    void aMisdatedRowOnAQuietServerIsComparedWithTheLastReading() {
        acme.logWith("NOW(6) - INTERVAL 2 HOUR", "SELECT 1 AS last_marker");
        var elsewhere = connection(ACME_SERVER, "root", "test");
        try {
            new JdbcTemplate(elsewhere).execute("SET time_zone = '-01:00'");
            acme.poll();
            acme.poll();
            assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
            new JdbcTemplate(elsewhere).execute("SELECT 1 AS elsewhere_marker");
            Instant written = acme.now();
            acme.poll();
            assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "TIMES_UNCERTAIN");
            assertGap(acme.spans(), 1, "TIMES_UNCERTAIN", written, written);
        } finally {
            elsewhere.destroy();
        }
    }

    /** The row is dated less than 30 seconds before the last one, so the order shows nothing. */
    @ParameterizedTest
    @ValueSource(strings = {"stopped", "intake is down"})
    void aSilenceThatNobodyWatchedCanHideAMisdatedRow(String collector) throws Exception {
        var elsewhere = connection(ACME_SERVER, "root", "test");
        var ordinary = connection(BETA_SERVER, "root", "test");
        try {
            new JdbcTemplate(elsewhere).execute("SET time_zone = '-00:01'");
            new JdbcTemplate(ordinary).execute("SELECT 1");
            acme.poll();
            beta.poll();
            Instant proven = acme.spans().get(0).to;
            if (collector.equals("stopped")) {
                Thread.sleep(35_000);
                acme.restart();
                beta.restart();
            } else {
                verifyStatus = 503;
                for (int i = 0; i < 7; i++) {
                    Thread.sleep(5_000);
                    acme.poll();
                    beta.poll();
                }
                verifyStatus = 0;
            }
            new JdbcTemplate(elsewhere).execute("SELECT 1 AS elsewhere_marker");
            new JdbcTemplate(ordinary).execute("SELECT 1 AS ordinary_marker");
            Instant written = acme.now();
            acme.poll();
            acme.poll();
            beta.poll();
            assertThat(acme.received("elsewhere_marker").get(0).at).isAfter(proven.minusSeconds(30));
            assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "TIMES_UNCERTAIN");
            assertGap(acme.spans(), 1, "TIMES_UNCERTAIN", proven, written);
            assertThat(beta.received("ordinary_marker")).hasSize(1);
            assertThat(beta.reasons()).as("nobody there set a time zone").containsExactly("FIRST_ENROLLMENT");
        } finally {
            elsewhere.destroy();
            ordinary.destroy();
        }
    }

    /** MySQL looks at the whole statement. What drivers ask for and what fills the time zone tables sets nothing. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "true  | set @@Session.Time_Zone := '-03:00'",
            "true  | SET @a = 1,\ttime_zone='-03:00'",
            "true  | SET @padding = '%s', time_zone = '-03:00'",
            "true  | /*!40103 SET TIME_ZONE='-03:00' */",
            "true  | SET GLOBAL time_zone = 'SYSTEM'",
            "true  | SET sql_mode = 'ANSI_QUOTES'; SET\"time_zone\"='-03:00'",
            "true  | SET t\u00eeme_zone = '-03:00'",
            "true  | SET @padding = '%s', t\u00eeme_zone='-03:00'",
            "true  | SET @s = CONCAT('SET time_', 'zone = ''-03:00'''); PREPARE s FROM @s; EXECUTE s",
            "true  | CREATE PROCEDURE shop.elsewhere() SET time_zone = '-03:00'",
            "false | SELECT @@time_zone AS time_zone, @@character_set_client AS character_set_client",
            "false | SET @time_zone_id = 1"})
    void aSilenceCountsOnlyOnceSomebodyCanHaveSetATimeZone(boolean counts, String statement) throws Exception {
        acme.poll();
        var session = connection(ACME_SERVER, "root", "test");
        try {
            for (String part : statement.split("; ")) {
                new JdbcTemplate(session).execute(part.replace("%s", "x".repeat(15 << 20)));
            }
            acme.poll();
            acme.afterAnHourOfSilence();
            acme.poll();
            acme.poll();
            assertThat(acme.reasons()).isEqualTo(counts ? List.of("FIRST_ENROLLMENT", "TIMES_UNCERTAIN") : List.of("FIRST_ENROLLMENT"));
        } finally {
            session.destroy();
            acme.db.execute("DROP PROCEDURE IF EXISTS shop.elsewhere");
        }
    }

    /** It ends every session, and a time zone that was set for the server is then that of all. */
    @Test
    void aTimeZoneIsRememberedUntilTheServerRestarts() throws Exception {
        acme.runIn("+00:00", "marker");
        acme.poll();
        acme.db.execute("TRUNCATE TABLE mysql.general_log");
        acme.poll();
        acme.afterAnHourOfSilence();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "LOG_REPLACED", "TIMES_UNCERTAIN");

        acme.restartServer();
        acme.db.execute("TRUNCATE TABLE mysql.general_log");
        acme.poll();
        List<Span> before = acme.spans();
        acme.afterAnHourOfSilence();
        acme.poll();
        assertThat(acme.spans()).hasSameSizeAs(before);
    }

    /** The caller has that time zone afterwards, and MySQL logs only the call. */
    @Test
    void aRoutineThatSetsATimeZoneIsRememberedAfterARestart() throws Exception {
        acme.db.execute("CREATE PROCEDURE shop.elsewhere() SET time_zone = '-03:00'");
        beta.db.execute("CREATE TABLE IF NOT EXISTS shop.typed (body TEXT)");
        beta.db.execute("INSERT INTO shop.typed VALUES ('CREATE PROCEDURE p() SET time_zone = 1')");
        try {
            for (Source source : List.of(acme, beta)) {
                source.poll();
                source.restartServer();
                source.db.execute("TRUNCATE TABLE mysql.general_log");
                source.poll();
                List<Span> before = source.spans();
                source.afterAnHourOfSilence();
                source.poll();
                assertThat(source.spans()).hasSize(before.size() + (source == acme ? 1 : 0));
            }
            assertThat(acme.reasons()).last().isEqualTo("TIMES_UNCERTAIN");
        } finally {
            acme.db.execute("DROP PROCEDURE shop.elsewhere");
        }
    }

    /** The release before did not look for one. */
    @Test
    void aRoutineThatAnOlderCheckpointPassedIsRemembered() throws Exception {
        acme.poll();
        acme.db.execute("CREATE PROCEDURE shop.elsewhere() SET @padding = '" + "x".repeat(15 << 20) + "', time_zone = '-03:00'");
        try {
            acme.poll();
            acme.savedByTheLastRelease();
            acme.poll();
            // which ends every session that has set it
            acme.restartServer();
            acme.poll();
            acme.afterAnHourOfSilence();
            acme.poll();
            assertThat(acme.reasons()).last().isEqualTo("TIMES_UNCERTAIN");
        } finally {
            acme.db.execute("DROP PROCEDURE shop.elsewhere");
        }
    }

    @Test
    void aMisdatedRowInABacklogIsInsideTheGap() {
        acme.restart(Duration.ZERO, 5);
        acme.poll();
        Instant proven = acme.spans().get(0).to;
        for (int i = 0; i < 20; i++) {
            acme.run("backlog_marker");
        }
        Instant written = acme.runIn("-05:00", "elsewhere_marker");
        for (int i = 0; i < 20; i++) {
            acme.run("backlog_marker");
        }
        acme.poll();
        acme.poll();
        assertThat(acme.received("backlog_marker")).hasSize(40);
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "TIMES_UNCERTAIN");
        assertGap(acme.spans(), 1, "TIMES_UNCERTAIN", proven, written);
    }

    /** What these rows say is wrong by hours for a reader in UTC, and right for one with the zone of the server. */
    @Test
    void aServerAndSessionsInOneZoneOfTheirOwnAreInOrder() {
        acme.db.execute("SET GLOBAL time_zone = '+05:00'");
        try {
            acme.disconnect();
            acme.connect();
            acme.db.execute("SET time_zone = DEFAULT");
            acme.restart();
            acme.poll();
            for (int i = 0; i < 3; i++) {
                acme.run("local_marker");
                acme.poll();
            }
            assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
            assertThat(acme.spans().get(0).to).isAfterOrEqualTo(acme.received("local_marker").get(2).at);
        } finally {
            acme.db.execute("SET GLOBAL time_zone = DEFAULT");
        }
    }

    /** Sessions take the time of a row before they wait for each other to write it. */
    @Test
    void theRowsOfBusySessionsAreNearlyInOrder() throws Exception {
        acme.poll();
        Instant end = Instant.now().plusSeconds(12);
        var sessions = Executors.newFixedThreadPool(12);
        try {
            List<Future<?>> work = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                String statement = i < 3 ? "SELECT LENGTH('" + "x".repeat(4 << 20) + "')" : "SELECT 1 AS busy_marker";
                int pause = i < 3 ? 1000 : 5;
                work.add(sessions.submit(() -> {
                    var session = connection(ACME_SERVER, "root", "test");
                    try {
                        while (Instant.now().isBefore(end)) {
                            new JdbcTemplate(session).execute(statement);
                            Thread.sleep(pause);
                        }
                    } finally {
                        session.destroy();
                    }
                    return null;
                }));
            }
            while (Instant.now().isBefore(end)) {
                acme.poll();
            }
            for (Future<?> each : work) {
                each.get();
            }
        } finally {
            sessions.shutdownNow();
        }
        double[] behind = {0, 0};
        acme.db.query("SELECT UNIX_TIMESTAMP(event_time) FROM mysql.general_log", row -> {
            behind[0] = Math.max(behind[0], row.getDouble(1));
            behind[1] = Math.max(behind[1], behind[0] - row.getDouble(1));
        });
        assertThat(behind[1]).as("seconds, of the 30 that are allowed").isLessThan(5);
        for (int i = 0; i < 40 && acme.poll(); i++) {
            Thread.yield();
        }
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
    }

    @Test
    void aRefusalOnTheFirstPageStandsForTheEnrollment() throws Exception {
        acme.run("refuse_me");
        acme.restart(Duration.ofHours(1), 500);
        loseAnswer = true;
        acme.poll();
        loseAnswer = false;
        acme.poll();
        Instant enrolled = acme.now();
        acme.poll();
        assertThat(acme.reasons()).as("nothing proves the time from the refusal to the enrollment")
                .containsExactly("EVENTS_REFUSED", "LEDGER_BEHIND");
        assertThat(acme.spans().get(0)).satisfies(span -> assertThat(span.to).isEqualTo(span.from));
        assertThat(acme.spans().get(1).to).isAfterOrEqualTo(enrolled);
    }

    @Test
    void aBacklogIsCoveredOnlyOnceItIsDelivered() throws Exception {
        acme.restart(Duration.ZERO, 5);
        acme.poll();
        Instant through = acme.spans().get(0).to;
        for (int i = 0; i < 150; i++) {
            acme.run("backlog_marker");
        }
        Instant written = acme.now();
        acme.poll();
        assertThat(acme.received("backlog_marker")).hasSizeBetween(1, 149);
        assertThat(acme.spans()).singleElement().extracting(Span::to).isEqualTo(through);
        // the agent's own queries are rows too, so this takes more pages than events
        acme.poll();
        acme.poll();
        assertThat(acme.received("backlog_marker")).hasSize(150);
        assertThat(acme.spans()).singleElement().satisfies(span -> assertThat(span.to).isAfterOrEqualTo(written));
    }

    /** As after restoring the registry from a backup. A refusal on the same page must not cover it up. */
    @Test
    void aLedgerThatIsBehindTheCheckpointShows() throws Exception {
        acme.poll();
        ledger.update("UPDATE source_coverage SET covered_from = covered_from - interval '1 hour', "
                + "claimed_from = claimed_from - interval '1 hour', covered_to = covered_to - interval '1 hour'");
        acme.run("refuse_me");
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "LEDGER_BEHIND", "EVENTS_REFUSED");
    }

    /** One that it refuses would hold the collector for good. */
    @Test
    void theRegistryTakesEveryReasonThatACollectorCanGive() throws Exception {
        List<String> given = Stream.of(CoverageClaim.Reason.values()).map(Enum::name).toList();
        Instant start = acme.now().minus(Duration.ofHours(1)).truncatedTo(ChronoUnit.SECONDS);
        try (var db = DriverManager.getConnection(REGISTRY.getJdbcUrl(), "intake", "synthetic");
             var claim = db.prepareStatement("SELECT record_source_coverage(?, ?::timestamptz, ?::timestamptz, ?)")) {
            claim.setBytes(1, digest(acme.token));
            for (int i = 0; i < given.size(); i++) {
                claim.setString(2, start.plusSeconds(120L * i).toString());
                claim.setString(3, start.plusSeconds(120L * i + 60).toString());
                claim.setString(4, given.get(i));
                claim.executeQuery().close();
            }
        }
        assertThat(acme.reasons()).isEqualTo(given);
        assertThat(ledger.queryForList("SELECT unnest(gap_reasons())", String.class)).as("and one that only the registry can see")
                .containsExactlyInAnyOrderElementsOf(Stream.concat(given.stream(), Stream.of("LEDGER_BEHIND")).toList());
    }

    /** What the registry lost has its own reason, also when the first page after its restore finds another break. */
    @ParameterizedTest
    @ValueSource(strings = {"TIMES_UNCERTAIN", "LOG_REPLACED"})
    void aBreakDoesNotCoverUpThatTheLedgerIsBehind(String reason) throws Exception {
        acme.poll();
        acme.runIn("+00:00", "marker");
        acme.poll();
        Instant settled = acme.spans().get(0).to;
        ledger.update("UPDATE source_coverage SET covered_from = covered_from - interval '1 hour', "
                + "claimed_from = claimed_from - interval '1 hour', covered_to = covered_to - interval '1 hour'");
        if (reason.equals("LOG_REPLACED")) {
            acme.db.execute("TRUNCATE TABLE mysql.general_log");
        } else {
            acme.afterAnHourOfSilence();
        }
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "LEDGER_BEHIND", reason);
        assertThat(acme.spans().get(1).from).isEqualTo(settled);
    }

    /**
     * Enrolled after the backup that the registry came back from. The
     * checkpoint proves that this is no first enrollment, and it dates the loss.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRegistryThatForgotTheSourceDoesNotMakeItAFirstEnrollment(boolean restarted) throws Exception {
        acme.poll();
        acme.poll();
        beta.poll();
        List<Span> untouched = beta.spans();
        Instant settled = acme.spans().get(0).to;
        ledger.update("DELETE FROM source_coverage WHERE customer_id = 'acme'");
        acme.run("kept_marker");
        if (restarted) {
            acme.restart();
        }
        loseAnswer = true;
        assertThat(acme.poll()).isFalse();
        loseAnswer = false;
        assertThat(acme.poll()).isTrue();
        acme.poll();

        assertThat(acme.spans()).singleElement().satisfies(span -> {
            assertThat(span.because).isEqualTo("LEDGER_BEHIND");
            assertThat(span.from).isEqualTo(settled);
            assertThat(span.to).isAfterOrEqualTo(acme.received("kept_marker").get(0).at);
        });
        assertThat(beta.spans()).isEqualTo(untouched);
    }

    @ParameterizedTest
    @ValueSource(strings = {"LOG_REPLACED", "RECORDING_OFF"})
    void aBreakThatAForgetfulRegistryLearnsOfReachesBackToTheCheckpoint(String reason) throws Exception {
        acme.poll();
        Instant settled = acme.spans().get(0).to;
        ledger.execute("TRUNCATE source_coverage");
        Instant lost;
        if (reason.equals("LOG_REPLACED")) {
            lost = lose("lost_marker", "TRUNCATE TABLE mysql.general_log");
        } else {
            acme.db.execute("SET GLOBAL general_log = OFF");
            lost = lose("lost_marker", "SET GLOBAL general_log = ON");
        }
        acme.run("refuse_me");
        claimStatus = 503;
        assertThat(acme.poll()).isFalse();
        claimStatus = 0;
        loseAnswer = true;
        assertThat(acme.poll()).isFalse();
        loseAnswer = false;
        assertThat(acme.poll()).isTrue();
        acme.poll();

        assertThat(acme.received("lost_marker")).isEmpty();
        assertThat(acme.reasons()).containsExactly("LEDGER_BEHIND", reason, "EVENTS_REFUSED");
        assertThat(acme.spans().get(0)).satisfies(span ->
                assertThat(List.of(span.claimed, span.from, span.to)).containsOnly(settled));
        assertGap(acme.spans(), 1, reason, settled, lost);
    }

    /** What happens to a log while the collector is looking at it. The marker is never delivered. */
    private Instant lose(String marker, String... statements) {
        acme.run(marker);
        Instant lost = acme.now();
        for (String statement : statements) {
            acme.db.execute(statement);
        }
        return lost;
    }

    @Test
    void anEnrollmentStartsAfterTheRowsThatItSkips() {
        Instant[] skipped = new Instant[1];
        acme.before("COUNT(*)", () -> skipped[0] = lose("skipped_marker"));
        acme.poll();
        acme.poll();
        assertThat(acme.received("skipped_marker")).isEmpty();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
        assertThat(acme.spans().get(0).from).isAfterOrEqualTo(skipped[0]);
    }

    @Test
    void aLogReplacedWhileItIsReadIsAGapUpToTheNewOne() {
        acme.poll();
        Instant[] lost = new Instant[1];
        acme.before("LIMIT ?, ?", () -> {
            lost[0] = lose("erased_marker", "TRUNCATE TABLE mysql.general_log");
            acme.run("in_new_log");
        });
        acme.poll();
        acme.poll();
        assertThat(acme.received("erased_marker")).isEmpty();
        assertThat(acme.received("in_new_log")).hasSize(1);
        assertThat(acme.spans()).hasSize(2);
        assertGap(acme.spans(), 1, "LOG_REPLACED", lost[0], lost[0]);
    }

    @ParameterizedTest
    @ValueSource(strings = {"variables_info", "@@global.general_log"})
    void aLogThatWasOffWhileItsSettingsAreReadIsAGap(String statement) {
        acme.poll();
        Instant[] lost = new Instant[1];
        acme.before(statement, () -> {
            acme.db.execute("SET GLOBAL general_log = OFF");
            lost[0] = lose("unseen_marker", "SET GLOBAL general_log = ON");
        });
        acme.poll();
        acme.poll();
        assertThat(acme.received("unseen_marker")).isEmpty();
        assertThat(acme.spans()).hasSize(2);
        assertGap(acme.spans(), 1, "RECORDING_OFF", lost[0], lost[0]);
    }

    /** A restart clears the record of a change, and the configuration brings the log back. */
    @Test
    void aServerRestartIsAGapBecauseTheLogCanHaveBeenOffBefore() throws Exception {
        acme.poll();
        beta.poll();
        acme.db.execute("SET GLOBAL general_log = OFF");
        Instant lost = lose("unseen_marker");
        acme.restartServer();
        Instant up = acme.now();
        acme.poll();
        acme.run("after_restart");
        acme.poll();
        beta.poll();
        assertThat(acme.received("unseen_marker")).isEmpty();
        assertThat(acme.received("after_restart")).hasSize(1);
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF");
        assertGap(acme.spans(), 1, "RECORDING_OFF", lost, up);
        assertThat(acme.spans().get(1).to).isAfterOrEqualTo(acme.received("after_restart").get(0).at);
        assertThat(beta.reasons()).containsExactly("FIRST_ENROLLMENT");
    }

    /** A session keeps the setting it started with, however long it stays connected. */
    @Test
    void sessionsLeftOutOfTheLogEndCoverageUntilARestartEndsThem() throws Exception {
        acme.poll();
        List<Span> before = acme.spans();
        try {
            acme.db.execute("SET GLOBAL sql_log_off = ON");
            var silent = connection(ACME_SERVER, "root", "test");
            try {
                new JdbcTemplate(silent).execute("SELECT 1");
                acme.poll();
                acme.db.execute("SET GLOBAL sql_log_off = OFF");
                acme.poll();
                acme.poll();
                new JdbcTemplate(silent).execute("SELECT 1 AS hidden_marker");
            } finally {
                silent.destroy();
            }
            acme.run("visible_marker");
            Instant hidden = acme.now();
            acme.poll();
            assertThat(acme.received("hidden_marker")).isEmpty();
            assertThat(acme.received("visible_marker")).as("what is logged is still delivered").hasSize(1);
            assertOpenGap(before);

            acme.restartServer();
            acme.poll();
            assertThat(acme.spans()).hasSize(2);
            assertGap(acme.spans(), 1, "RECORDING_OFF", hidden, hidden);
        } finally {
            acme.restartServer();
        }
    }

    /** MySQL logs the statement itself, whatever its form, and nothing that the session does after it. */
    @Test
    void aSessionThatLeavesTheLogEndsCoverage() throws Exception {
        acme.poll();
        beta.poll();
        List<Span> before = acme.spans();
        List<String> forms = List.of("SET SESSION sql_log_off = 1", "SET sql_log_off = ON", "SET LOCAL sql_log_off = TRUE",
                "SET @@session.sql_log_off = 1", "set @@SQL_LOG_OFF := 1", "SET @a = 1, SESSION `sql_log_off` = 1",
                "SET /* x */ SESSION /*!80000 sql_log_off */ = 1", "/*!99999 SELECT */ SET sql_log_off = 1",
                "SET autocommit=/*!1/*!,sql_log_off=1*/", "SET sql_l\u00f6g_off = 1", "PREPARE s FROM 'SET SESSION sql_log_off = 1'; EXECUTE s",
                "SET @s = 'SET sql_log_off = 1'; PREPARE s FROM @s; EXECUTE s");
        try {
            for (String form : forms) {
                var session = connection(ACME_SERVER, "root", "test");
                try {
                    var silent = new JdbcTemplate(session);
                    for (String statement : form.split("; ")) {
                        silent.execute(statement);
                    }
                    assertThat(silent.queryForObject("SELECT @@session.sql_log_off", Boolean.class)).as(form).isTrue();
                    silent.execute("SELECT 1 AS hidden_marker");
                } finally {
                    session.destroy();
                }
            }
            acme.run("visible_marker");
            acme.poll();
            acme.restart();
            acme.poll();
            assertThat(delivered).as("each statement is evidence").filteredOn(event -> event.customer.equals("acme")
                    && event.action.equals("AUDIT_CONFIG_CHANGE") && !event.query.startsWith("PREPARE") && !event.query.startsWith("SET @s")
                    && !event.query.startsWith("general_log")).hasSize(forms.size());
            assertThat(acme.received("hidden_marker")).isEmpty();
            assertThat(acme.received("visible_marker")).hasSize(1);
            assertOpenGap(before);
            beta.poll();
            assertThat(beta.reasons()).containsExactly("FIRST_ENROLLMENT");

            Files.delete(acme.checkpoint);
            acme.restart();
            acme.poll();
            acme.poll();
            assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF", "CHECKPOINT_LOST");
            assertThat(acme.spans()).last().satisfies(span -> assertThat(span.to).isEqualTo(span.from));
        } finally {
            acme.restartServer();
        }
    }

    /** The log does not tell that a statement failed, so the attempt has to count. */
    @Test
    void anAttemptToLeaveTheLogEndsCoverageToo() {
        acme.poll();
        List<Span> before = acme.spans();
        tryToLeaveTheLog("SET SESSION sql_log_off = 1");
        acme.poll();
        acme.restart();
        acme.poll();
        assertOpenGap(before);
    }

    /** Neither an emptied log, nor one that cannot be read, nor a refused event brings the session back. */
    @Test
    void aSessionOutsideTheLogStaysAGapUntilTheServerRestarts() throws Exception {
        acme.poll();
        Instant proven = acme.spans().get(0).to;
        acme.db.execute("SET SESSION sql_log_off = 1");
        acme.poll();
        acme.db.execute("SET SESSION sql_log_off = 0");
        acme.db.execute("TRUNCATE TABLE mysql.general_log");
        acme.poll();
        acme.db.execute("REVOKE SELECT ON mysql.general_log FROM agent");
        try {
            acme.poll();
        } finally {
            acme.db.execute("GRANT SELECT ON mysql.general_log TO agent");
        }
        acme.before("performance_schema", () -> {
            throw new PermissionDeniedDataAccessException("synthetic", null);
        });
        acme.poll();
        acme.run("refuse_me");
        acme.poll();
        acme.poll();
        Instant hidden = acme.now();
        assertThat(acme.spans().get(0).to).isEqualTo(proven);
        assertThat(acme.spans().stream().skip(1)).as("nothing is covered").allSatisfy(span ->
                assertThat(span.to).isEqualTo(span.from));
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF", "LOG_REPLACED", "EVENTS_REFUSED");

        acme.restartServer();
        Instant up = acme.now();
        acme.poll();
        acme.run("after_restart");
        acme.poll();
        assertThat(acme.reasons()).hasSize(4);
        assertGap(acme.spans(), 1, "RECORDING_OFF", hidden, up);
        assertThat(acme.spans().get(3).to).isAfterOrEqualTo(acme.received("after_restart").get(0).at);
    }

    /** What a routine does is not in the log, and a restart does not remove it. */
    @ParameterizedTest
    @ValueSource(strings = {"SET SESSION sql_log_off = 1",
            "BEGIN SET @s = 'SET sql_log_off = 1'; PREPARE s FROM @s; EXECUTE s; END"})
    void aRoutineThatCanLeaveTheLogEndsCoverageForGood(String body) throws Exception {
        acme.poll();
        List<Span> before = acme.spans();
        acme.db.execute("CREATE PROCEDURE shop.leave() " + body);
        try {
            acme.poll();
            assertOpenGap(before);
            acme.restartServer();
            acme.run("after_restart");
            acme.poll();
            acme.poll();
            assertThat(acme.received("after_restart")).hasSize(1);
            assertOpenGap(before);

            Files.delete(acme.checkpoint);
            acme.restart();
            acme.poll();
            acme.poll();
            assertThat(acme.spans()).last().satisfies(span -> assertThat(span.to).isEqualTo(span.from));
        } finally {
            acme.db.execute("DROP PROCEDURE shop.leave");
        }
    }

    /** An application writes what its users type. */
    @Test
    void textAboutTheSettingEndsNothing() {
        acme.poll();
        acme.db.execute("CREATE TABLE IF NOT EXISTS shop.typed (body TEXT)");
        for (String typed : List.of("SET sql_log_off = 1", "it's CREATE EVENT e DO SET sql_log_off = 1; /*!99999 \u00e9 */")) {
            acme.db.update("INSERT INTO shop.typed VALUES (?)", typed);
            acme.db.queryForList("SELECT * FROM shop.typed WHERE body = ?", typed);
        }
        acme.db.queryForList("SHOW VARIABLES LIKE 'sql_log_off'");
        Instant after = acme.now();
        acme.poll();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
        assertThat(acme.spans().get(0).to).isAfterOrEqualTo(after);
    }

    /** An enrollment skips those rows, but a session that they silenced can still be there. */
    @ParameterizedTest
    @ValueSource(strings = {"SET SESSION sql_log_off = 1", "SET SESSION sql_l\u00f6g_off = 1"})
    void anAttemptFromBeforeTheEnrollmentCounts(String statement) {
        tryToLeaveTheLog(statement);
        acme.poll();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF");
        assertThat(acme.spans()).allSatisfy(span -> assertThat(span.to).isEqualTo(span.from));
    }

    /** The release before did not look for it, so its silence about it says nothing. */
    @Test
    void anAttemptThatAnOlderCheckpointPassedCounts() throws Exception {
        acme.poll();
        tryToLeaveTheLog("SET SESSION sql_log_off = 1");
        acme.poll();
        ledger.execute("TRUNCATE source_coverage");
        Files.writeString(acme.checkpoint, acme.saved().replace("\"recording\":false", "\"recording\":true")
                .replace(", a statement tried to set sql_log_off", ""));
        acme.savedByTheLastRelease();
        acme.poll();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF");
        assertThat(acme.spans()).allSatisfy(span -> assertThat(span.to).isEqualTo(span.from));
    }

    /** Large inserts are ordinary. MySQL looks at the part that the collector does not read. */
    @Test
    void aLongStatementThatDoesNotNameTheSettingIsDeliveredAndEndsNothing() {
        acme.poll();
        tryToLeaveTheLog("INSERT INTO shop.notes (created_at, event_id) VALUES ('" + "x".repeat(15 << 20) + "')");
        acme.db.execute("SET autocommit=1 /* " + "x".repeat(15 << 20) + " */");
        Instant after = acme.now();
        acme.poll();
        acme.poll();
        assertThat(delivered).extracting(Delivered::action).contains("INSERT", "SET");
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
        assertThat(acme.spans().get(0).to).isAfterOrEqualTo(after);
    }

    /** The collector reads less than 15 MB here, and the log itself keeps less than 16. What it cut off is unknown. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "15 | false | SET @padding = '%s', SESSION SQL_Log_Off = 1",
            "15 | false | SET @padding = '%s', SESSION sql_l\u00f6g_off = 1",
            "15 | true  | create /* TABLE %s */ Procedure shop.leave() SET Sql_Log_Off = 1",
            "16 | true  | CREATE /* TABLE %s */ PROCEDURE shop.leave() SET sql_log_off = 1",
            "16 | true  | CREATE /*M! TABLE */ /* %s */ PROCEDURE shop.leave() SET sql_log_off = 1",
            "16 | true  | /* %s */ CREATE PROCEDURE shop.leave() SET sql_log_off = 1",
            "16 | false | CREATE TABLE shop.wide (a INT COMMENT '%s')",
            "16 | false | INSERT INTO shop.notes (created_at, event_id) VALUES ('%s')",
            "16 | true  | CREATE EVENT shop.leave ON SCHEDULE EVERY 1 DAY COMMENT '%s' DO SET sql_log_off = 1"})
    void aLongStatementThatCanHideAnAttemptEndsCoverage(int megabytes, boolean lasting, String statement) throws Exception {
        acme.poll();
        List<Span> before = acme.spans();
        tryToLeaveTheLog(statement.formatted("x".repeat(megabytes << 20)));
        acme.poll();
        acme.poll();
        assertOpenGap(before);

        acme.restartServer();
        Instant up = acme.now();
        acme.poll();
        acme.poll();
        if (lasting) {
            assertOpenGap(before);
        } else {
            assertThat(acme.spans()).hasSize(2);
            assertGap(acme.spans(), 1, "RECORDING_OFF", up, up);
        }
    }

    /** Neither name is UTF-8 here, so MySQL cannot search for them. A picture is not UTF-8 either. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "true  | false | SET @padding = '%s', sql_l\u00f6g_off = 1",
            "true  | false | SET @padding = '%s', t\u00eeme_zone = '-03:00'",
            "true  | true  | CREATE PROCEDURE shop.leave() SET @padding = '%s', sql_l\u00f6g_off = 1",
            "false | false | INSERT INTO shop.pictures VALUES (_binary'\u00ff\\'; CREATE EVENT; SET @a \u00f6 %s')"})
    void aLongStatementThatNobodyCanReadIsHarmlessOnlyIfItsStartIs(boolean hidden, boolean lasting, String statement) throws Exception {
        acme.poll();
        try (var db = DriverManager.getConnection(acme.root.getUrl() + "?characterEncoding=ISO-8859-1", "agent", "read-only");
             var session = db.createStatement()) {
            session.execute(statement.formatted("x".repeat(15 << 20)));
        } catch (SQLException refused) {
            // it is in the log all the same
        }
        acme.poll();
        assertThat(acme.reasons()).isEqualTo(hidden ? List.of("FIRST_ENROLLMENT", "RECORDING_OFF") : List.of("FIRST_ENROLLMENT"));
        JsonNode traces = AuditJson.mapper().readTree(acme.saved()).at("/cursor/log/traces");
        for (JsonNode trace : List.of(traces.required("logOff"), traces.required("timeZone"))) {
            assertThat(trace.required("lasting").booleanValue()).isEqualTo(lasting);
            assertThat(trace.hasNonNull("run")).isEqualTo(hidden);
        }
    }

    /** With log_raw, everything that a client sends at once is one row. */
    @Test
    void aRoutineBehindALongFirstStatementEndsCoverageForGood() throws Exception {
        acme.db.execute("SET GLOBAL log_raw = ON");
        try {
            acme.poll();
            List<Span> before = acme.spans();
            try (var db = DriverManager.getConnection(acme.root.getUrl() + "?allowMultiQueries=true", "root", "test");
                 var session = db.createStatement()) {
                session.execute("SELECT LENGTH('" + "x".repeat(15 << 20)
                        + "'); CREATE PROCEDURE shop.leave() SET SESSION sql_log_off = 1");
            }
            acme.poll();
            assertOpenGap(before);
            acme.restartServer();
            acme.poll();
            acme.poll();
            assertOpenGap(before);
        } finally {
            acme.db.execute("SET GLOBAL log_raw = OFF");
            acme.db.execute("DROP PROCEDURE IF EXISTS shop.leave");
        }
    }

    /** The rows that an enrollment skips are decided in the same way. */
    @Test
    void aLongStatementFromBeforeTheEnrollmentCountsOnlyIfItNamesTheSetting() {
        tryToLeaveTheLog("SET @padding = '" + "x".repeat(15 << 20) + "', SESSION SQL_Log_Off = 1");
        beta.db.execute("SELECT LENGTH('" + "x".repeat(15 << 20) + "')");
        for (Source source : List.of(acme, beta)) {
            source.poll();
            source.poll();
        }
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF");
        assertThat(beta.reasons()).containsExactly("FIRST_ENROLLMENT");
        assertThat(beta.spans()).allSatisfy(span -> assertThat(span.to).isAfter(span.from));
    }

    private void tryToLeaveTheLog(String statement) {
        var session = connection(ACME_SERVER, "agent", "read-only");
        try {
            assertThatThrownBy(() -> new JdbcTemplate(session).execute(statement)).isInstanceOf(DataAccessException.class);
        } finally {
            session.destroy();
        }
    }

    /** The log outlives a restart of the server, and sessions do not. */
    @Test
    void aSessionOfAnEarlierRunOfTheServerNoLongerCounts() {
        acme.logWith("NOW(6) - INTERVAL 2 DAY", "SET SESSION sql_log_off = 1");
        acme.restart(Duration.ofDays(3), 500);
        acme.poll();
        Instant enrolled = acme.now();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
        assertThat(acme.spans().get(0).to).isAfterOrEqualTo(enrolled);
    }

    /** Between the time zones that a server and a session can have are 28 hours. */
    @Test
    void aRowDatedFarBackCanStillBeOfThisRun() {
        acme.logWith("(SELECT FROM_UNIXTIME(UNIX_TIMESTAMP() - VARIABLE_VALUE) FROM performance_schema.global_status"
                + " WHERE VARIABLE_NAME = 'Uptime') - INTERVAL 27 HOUR", "SET SESSION sql_log_off = 1");
        acme.restart(Duration.ofDays(3), 500);
        acme.poll();
        acme.poll();
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT", "RECORDING_OFF");
    }

    @Test
    void aRowDatedFarBackIsReplayedAfterALoss() throws Exception {
        acme.poll();
        Files.delete(acme.checkpoint);
        acme.logWith("NOW(6) - INTERVAL 27 HOUR", "SELECT 1 AS far_marker");
        acme.restart();
        acme.poll();
        assertThat(acme.received("far_marker")).hasSize(1);
    }

    /**
     * The first loss moved the confirmed time to the restart, with most of the backlog still to deliver. A replay from
     * there cannot find the rest, but a look-back can, although the registry knows the source.
     */
    @Test
    void aLookbackReachesFurtherBackThanTheReplayAfterALoss() throws Exception {
        acme.poll();
        Files.delete(acme.checkpoint);
        acme.logWith("NOW(6) - INTERVAL 3 DAY", "SELECT 1 AS older_marker");
        acme.restart();
        acme.poll();
        assertThat(acme.received("older_marker")).isEmpty();

        Files.delete(acme.checkpoint);
        acme.restart(Duration.ofDays(4), 500);
        acme.poll();
        acme.poll();
        assertThat(acme.received("older_marker")).hasSize(1);
        assertThat(acme.reasons()).as("the time of the losses stays a gap").containsExactly("FIRST_ENROLLMENT", "CHECKPOINT_LOST");

        Files.delete(acme.checkpoint);
        acme.logWith("NOW(6) - INTERVAL 27 HOUR", "SELECT 1 AS far_marker");
        acme.restart(Duration.ofHours(1), 500);
        acme.poll();
        assertThat(acme.received("far_marker")).as("a short one does not shorten the replay").hasSize(1);
    }

    @Test
    void aServerThatDoesNotSayWhatChangedProvesNothing() {
        acme.poll();
        List<Span> before = acme.spans();
        acme.before("performance_schema", () -> {
            throw new PermissionDeniedDataAccessException("synthetic", null);
        });
        acme.poll();
        Instant unknown = acme.now();
        assertOpenGap(before);
        acme.poll();
        assertThat(acme.spans()).hasSize(2);
        assertGap(acme.spans(), 1, "RECORDING_OFF", unknown, unknown);
    }

    /** The attempt from before the restart must not pass for the one after it. */
    @Test
    void anAttemptOnARunWithAnUnknownStartStillCounts() throws Exception {
        acme.poll();
        List<Span> before = acme.spans();
        tryToLeaveTheLog("SET SESSION sql_log_off = 1");
        acme.poll();
        acme.restartServer();
        tryToLeaveTheLog("SET SESSION sql_log_off = 1");
        acme.before("performance_schema", () -> {
            throw new PermissionDeniedDataAccessException("synthetic", null);
        });
        acme.poll();
        acme.poll();
        acme.poll();
        assertOpenGap(before);
    }

    @Test
    void aReplacedLogWithABacklogIsStillAGapUpToWhereItWasNoticed() {
        acme.restart(Duration.ZERO, 5);
        acme.poll();
        Instant erased = lose("erased_marker", "TRUNCATE TABLE mysql.general_log");
        for (int i = 0; i < 20; i++) {
            acme.run("backlog_marker");
        }
        Instant noticed = acme.now();
        acme.poll();
        acme.poll();
        assertThat(acme.received("backlog_marker")).hasSize(20);
        assertThat(acme.spans()).hasSize(2);
        assertGap(acme.spans(), 1, "LOG_REPLACED", erased, noticed);
    }

    @Test
    void aSourceClockThatStepsBackDoesNotStopCollection() {
        acme.clockAhead(240);
        acme.poll();
        List<Span> ahead = acme.spans();
        acme.clockAhead(0);
        acme.run("after_correction");
        assertThat(acme.poll()).isTrue();
        assertThat(acme.received("after_correction")).hasSize(1);
        assertThat(acme.spans()).isEqualTo(ahead);
    }

    /** Until the time that was confirmed too early has come, a loss is inside a period already covered. */
    @ParameterizedTest
    @ValueSource(strings = {"LOG_REPLACED", "RECORDING_OFF", "CHECKPOINT_LOST"})
    void aLossAfterTheSourceClockSteppedBackIsInsideItsGap(String reason) throws Exception {
        acme.clockAhead(240);
        acme.poll();
        acme.clockAhead(0);
        Instant lost;
        switch (reason) {
            case "LOG_REPLACED" -> lost = lose("lost_marker", "TRUNCATE TABLE mysql.general_log");
            case "RECORDING_OFF" -> {
                acme.db.execute("SET GLOBAL general_log = OFF");
                lost = lose("lost_marker");
                acme.poll();
                acme.db.execute("SET GLOBAL general_log = ON");
            }
            default -> {
                lost = lose("lost_marker", "TRUNCATE TABLE mysql.general_log");
                Files.delete(acme.checkpoint);
                acme.restart();
            }
        }
        assertThat(acme.poll()).isTrue();
        assertThat(acme.poll()).isTrue();
        assertThat(acme.received("lost_marker")).isEmpty();
        assertThat(acme.spans()).hasSize(2);
        assertGap(acme.spans(), 1, reason, lost, acme.spans().get(0).to);
    }

    /** The last release reported a replaced log as an event only, and could stop with its backlog half delivered. */
    @Test
    void aCheckpointOfTheLastReleaseProvesNothingFromBeforeTheUpgrade() throws Exception {
        acme.poll();
        acme.run("while_upgrading");
        ledger.execute("TRUNCATE source_coverage");
        Instant upgraded = acme.now();
        acme.savedByTheLastRelease();
        acme.poll();
        acme.poll();
        assertThat(acme.received("while_upgrading")).hasSize(1);
        assertThat(acme.reasons()).containsExactly("FIRST_ENROLLMENT");
        assertThat(acme.spans().get(0).from).isAfterOrEqualTo(upgraded);
    }

    @Test
    void theSyntheticLocalSourceClaimsNothing() {
        var local = new IngestionPublisher("http://127.0.0.1:1", "", false, directory.resolve("local").toString(),
                new SourceBinding("acme", "synthetic", null));
        assertThat(local.confirmedThrough()).isEmpty();
        assertThat(local.record(List.of(new CoverageClaim(Instant.EPOCH, Instant.EPOCH, null)))).isTrue();
        assertThat(local.ready()).isTrue();
        assertThat(claims).isEmpty();
    }
}

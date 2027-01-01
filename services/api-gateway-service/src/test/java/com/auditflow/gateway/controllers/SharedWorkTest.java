package com.auditflow.gateway.controllers;

import com.auditflow.gateway.ApiGatewayServiceApplication;
import com.auditflow.gateway.DatabaseTest;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Two gateways in front of one database. What is expensive has limits for both together, and nobody can keep it for good. */
class SharedWorkTest extends DatabaseTest {

    private static final Instant FROM = Instant.parse("2026-08-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-09-01T00:00:00Z");
    private static final String WINDOW = "from=" + FROM + "&to=" + TO;
    private static final String REPORT = "/api/v1/reports/soc2?" + WINDOW;
    private static final String STATS = "/api/v1/stats?" + WINDOW;
    private static final String LIST = "/api/v1/audit-logs?" + WINDOW;
    private static final String REFUSAL = "{\"error\":\"rate_limited\",\"message\":\"too many large requests are running; try again in a moment\"}";

    /** With room for a busy build machine. Without a connection, a request waits five seconds and fails. */
    private static final Duration ORDINARY = Duration.ofSeconds(3);

    private final HttpClient http = HttpClient.newHttpClient();
    private final List<AutoCloseable> open = new ArrayList<>();

    @AfterEach
    void close() throws Exception {
        for (int i = open.size(); i-- > 0; ) {
            open.get(i).close();
        }
        // Deleted rows keep their pages, and other tests look at what the planner makes of the size
        jdbc.execute("TRUNCATE audit_events, audit_event_counts");
    }

    @Test
    void aCustomerHasOneDownloadAtATimeOnAllGatewaysTogether() throws Exception {
        int other = port(gateway());
        manyEvents("acme", "beta");
        Download running = download(port, "acme");

        assertRefused(ask(other, "acme", REPORT));
        assertThat(ask(other, "acme", STATS).statusCode()).as("another kind of work").isEqualTo(200);
        assertThat(ask(other, "beta", REPORT).body()).as("another customer").contains("END OF REPORT");

        running.close();
        await().untilAsserted(() -> assertThat(ask(other, "acme", REPORT).body()).contains("END OF REPORT"));
    }

    /** All readers are slow here. Whoever does not download notices nothing. */
    @Test
    void slowDownloadsOnBothGatewaysTakeOnlyTheRoomForDownloads() throws Exception {
        var second = gateway();
        manyEvents("acme", "beta", "gamma", "delta", "epsilon");
        Download first = download(port, "acme");
        download(port, "beta");
        download(port(second), "gamma");

        double before = refused(second, "shared");
        for (int gateway : List.of(port, port(second))) {
            assertRefused(ask(gateway, "delta", REPORT));
            assertRefused(ask(gateway, "epsilon", REPORT));
            for (String ordinary : List.of(LIST, STATS, "/api/v1/reports/soc2/summary?" + WINDOW, LIST + "&q=nothing", "/api/v1/alert-rules")) {
                Instant start = Instant.now();
                assertThat(ask(gateway, "epsilon", ordinary).statusCode()).as(ordinary).isEqualTo(200);
                assertThat(Duration.between(start, Instant.now())).as(ordinary).isLessThan(ORDINARY);
            }
        }
        assertThat(refused(second, "shared")).as("only the operator learns why").isEqualTo(before + 2);
        assertThat(downloadsOnRecord("epsilon")).as("nothing left").isZero();

        first.close();
        await().untilAsserted(() -> assertThat(ask(port(second), "epsilon", REPORT).body()).contains("END OF REPORT"));
        assertThat(downloadsOnRecord("epsilon")).isEqualTo(1);
    }

    @Test
    void lookUpsHaveLimitsForBothGatewaysTogether() throws Exception {
        int other = port(gateway());
        event("e-1", "gamma", FROM.plusSeconds(60));
        List<CompletableFuture<HttpResponse<String>>> waiting = new ArrayList<>();
        try (Connection owner = owner()) {
            owner.createStatement().execute("LOCK TABLE audit_event_counts IN ACCESS EXCLUSIVE MODE");
            waiting.add(askAsync(port, "acme", STATS));
            waiting.add(askAsync(port, "acme", STATS));
            awaitWaiting(2);
            assertRefused(ask(other, "acme", STATS));

            waiting.add(askAsync(other, "beta", STATS));
            waiting.add(askAsync(other, "beta", STATS));
            awaitWaiting(4);
            assertRefused(ask(port, "gamma", STATS));
            assertRefused(ask(other, "gamma", STATS));
            assertThat(ask(other, "gamma", LIST).body()).as("an ordinary list").contains("e-1");
            owner.rollback();
        }
        for (var answer : waiting) {
            assertThat(answer.get(20, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
        }
        assertThat(ask(other, "gamma", STATS).statusCode()).isEqualTo(200);
    }

    @Test
    void whatCannotBeCountedIsRefusedAndOrdinaryReadsGoOn() throws Exception {
        var second = gateway();
        event("e-1", "acme", FROM.plusSeconds(60), "controls", "SOC2:CC6.1");
        double before = refused(second, "unavailable");
        administrator().execute("REVOKE EXECUTE ON FUNCTION pg_try_advisory_xact_lock(bigint) FROM PUBLIC");
        try {
            for (String counted : List.of(REPORT, STATS, "/api/v1/reports/soc2/summary?" + WINDOW, LIST + "&q=x")) {
                var answer = ask(port(second), "acme", counted);
                assertThat(answer.statusCode()).as(counted).isEqualTo(503);
                assertThat(answer.body()).isEqualTo("{\"error\":\"unavailable\",\"message\":\"the database cannot be reached right now; try again in a moment\"}");
                assertThat(answer.headers().firstValue("Retry-After")).contains("5");
                assertThat(answer.headers().firstValue("Content-Disposition")).isEmpty();
            }
            assertThat(ask(port(second), "acme", LIST).body()).contains("e-1");
            assertThat(ask(port(second), "acme", "/api/v1/audit-logs/e-1").statusCode()).isEqualTo(200);
            assertThat(downloadsOnRecord("acme")).isZero();
            assertThat(refused(second, "unavailable")).isEqualTo(before + 4);
        } finally {
            administrator().execute("GRANT EXECUTE ON FUNCTION pg_try_advisory_xact_lock(bigint) TO PUBLIC");
        }
        assertThat(ask(port(second), "acme", STATS).statusCode()).isEqualTo(200);
    }

    /** Alerting holds the rules of a whole batch, and each of these customers wants to change one of them. */
    @Test
    void asManyWaitingRuleChangesAsThereAreConnectionsLeaveTheReadsTheirs() throws Exception {
        int customers = 14;
        event("e-1", "reader", FROM.plusSeconds(60), "resource", "orders");
        for (int i = 0; i < customers; i++) {
            insert("alert_rules", "rule_id", "rule-" + i, "customer_id", "customer-" + i, "name", "Any");
        }
        List<CompletableFuture<HttpResponse<String>>> changes = new ArrayList<>();
        try (Connection alerting = owner()) {
            alerting.createStatement().executeQuery("SELECT FROM alert_rules FOR NO KEY UPDATE");
            for (int i = 0; i < customers; i++) {
                changes.add(http.sendAsync(HttpRequest.newBuilder(uri(port, "/api/v1/alert-rules/rule-" + i))
                        .header("X-Customer-Id", "customer-" + i).header("X-Roles", "admin").header("Content-Type", "application/json")
                        .PUT(HttpRequest.BodyPublishers.ofString("{\"name\":\"Changed\"}")).build(), HttpResponse.BodyHandlers.ofString()));
            }
            awaitWaiting(2);
            Thread.sleep(500); // the others have asked by now
            for (int round = 0; round < 5; round++) {
                for (String read : List.of(LIST, LIST + "&q=orders", "/api/v1/alert-rules", "/api/v1/audit-logs/e-1")) {
                    Instant start = Instant.now();
                    var answer = ask(port, "reader", read);
                    assertThat(answer.statusCode()).as(read + ": " + answer.body()).isEqualTo(200);
                    assertThat(Duration.between(start, Instant.now())).as(read).isLessThan(ORDINARY);
                }
            }
            alerting.rollback();
        }
        int changed = 0;
        for (var change : changes) {
            var answer = change.get(20, TimeUnit.SECONDS);
            if (answer.statusCode() == 200) {
                changed++;
            } else {
                assertRefused(answer);
            }
        }
        assertThat(changed).as("those that waited").isPositive();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM alert_rules WHERE name = 'Changed'", Integer.class)).isEqualTo(changed);
    }

    /** It reads on, a little at a time, so nothing but the time limit ends it. */
    @Test
    void aDownloadThatTakesTooLongFailsAndFreesWhatItHeld() throws Exception {
        var second = gateway("--audit.database.report-timeout=4s");
        manyEvents("acme");
        Instant start = Instant.now();
        Download slow = download(port(second), "acme");
        CompletableFuture<String> received = CompletableFuture.supplyAsync(() -> slow.trickle(Duration.ofSeconds(60)));

        assertRefused(ask(port, "acme", REPORT));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(downloading()).as("its transaction").isZero();
            assertThat(ask(port(second), "acme", REPORT + "&format=csv").statusCode()).as("its place").isEqualTo(200);
        });
        assertThat(Duration.between(start, Instant.now())).isGreaterThan(Duration.ofSeconds(4));
        await().untilAsserted(() -> assertThat(second.getBean(HikariDataSource.class).getHikariPoolMXBean().getActiveConnections())
                .as("its connection").isZero());

        assertCutShort(received.get(90, TimeUnit.SECONDS));
        assertThat(ask(port(second), "acme", REPORT).body()).as("a fast one").contains("END OF REPORT");
    }

    /** One stops reading without a word. The other closes its browser. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anAbandonedDownloadFailsAndFreesWhatItHeld(boolean closed) throws Exception {
        var second = gateway("--server.tomcat.connection-timeout=2s");
        manyEvents("acme");
        Download abandoned = download(port(second), "acme");
        assertRefused(ask(port, "acme", REPORT));
        if (closed) {
            abandoned.close();
        }
        await().atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
            assertThat(downloading()).isZero();
            assertThat(ask(port, "acme", REPORT).statusCode()).isEqualTo(200);
        });
        if (!closed) {
            assertCutShort(abandoned.rest());
        }
    }

    /** A process of its own, because only such a one can end without closing anything, or stand still. */
    @ParameterizedTest
    @ValueSource(strings = {"KILL", "STOP"})
    void theWorkOfALostGatewayEnds(String signal) throws Exception {
        manyEvents("acme", "beta", "gamma", "epsilon");
        try (Separate lost = new Separate(arguments("--audit.database.idle-timeout=3s"))) {
            for (String customer : List.of("acme", "beta", "gamma")) {
                download(lost.port, customer);
            }
            assertRefused(ask(port, "acme", REPORT));
            assertRefused(ask(port, "epsilon", REPORT));

            lost.send(signal);
            Instant start = Instant.now();
            await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(200))
                    .untilAsserted(() -> assertThat(downloading()).isZero());
            Duration took = Duration.between(start, Instant.now());
            assertThat(took).isLessThan(Duration.ofSeconds(signal.equals("KILL") ? 3 : 8));
            for (String customer : List.of("acme", "beta", "gamma", "epsilon")) {
                assertThat(ask(port, customer, REPORT).body()).contains("END OF REPORT");
            }
        }
    }

    // ---- requests ----

    private static void assertRefused(HttpResponse<String> answer) {
        assertThat(answer.statusCode()).isEqualTo(429);
        assertThat(answer.body()).isEqualTo(REFUSAL);
        assertThat(answer.headers().firstValue("Retry-After")).contains("2");
        assertThat(answer.headers().firstValue("Content-Disposition")).isEmpty();
    }

    private static void assertCutShort(String received) {
        assertThat(received).startsWith("HTTP/1.1 200").contains("Transfer-Encoding: chunked");
        assertThat(received).as("the last chunk of a complete response").doesNotEndWith("\r\n0\r\n\r\n");
        assertThat(received).doesNotContain("END OF REPORT", "\"error\"");
    }

    private HttpResponse<String> ask(int gateway, String customer, String path) throws Exception {
        return askAsync(gateway, customer, path).get(30, TimeUnit.SECONDS);
    }

    private CompletableFuture<HttpResponse<String>> askAsync(int gateway, String customer, String path) {
        return http.sendAsync(HttpRequest.newBuilder(uri(gateway, path)).header("X-Customer-Id", customer)
                .header("X-Roles", "analyst").build(), HttpResponse.BodyHandlers.ofString());
    }

    private static URI uri(int gateway, String path) {
        return URI.create("http://127.0.0.1:" + gateway + path);
    }

    /** Starts a report that is much larger than the buffers on its way, and reads only its beginning. */
    private Download download(int gateway, String customer) throws IOException {
        Download download = new Download(gateway, customer);
        open.add(download);
        return download;
    }

    private static final class Download implements AutoCloseable {
        private final Socket socket = new Socket();
        private final StringBuilder received = new StringBuilder();

        Download(int gateway, String customer) throws IOException {
            socket.setReceiveBufferSize(4096);
            socket.connect(new InetSocketAddress("127.0.0.1", gateway));
            socket.setSoTimeout(30_000);
            socket.getOutputStream().write(("GET " + REPORT + " HTTP/1.1\r\nHost: localhost\r\nX-Customer-Id: " + customer
                    + "\r\nX-Roles: analyst\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            read(4096);
            assertThat(received).startsWith("HTTP/1.1 200");
        }

        private boolean read(int bytes) throws IOException {
            byte[] next = socket.getInputStream().readNBytes(bytes);
            received.append(new String(next, StandardCharsets.UTF_8));
            return next.length == bytes;
        }

        String trickle(Duration atMost) {
            Instant until = Instant.now().plus(atMost);
            try {
                while (Instant.now().isBefore(until) && read(2048)) {
                    Thread.sleep(50);
                }
                return Instant.now().isBefore(until) ? received.toString() : "It never ended";
            } catch (IOException e) {
                return received.append('<').append(e.getMessage()).append('>').toString();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }

        String rest() {
            try (InputStream in = socket.getInputStream()) {
                received.append(new String(in.readAllBytes(), StandardCharsets.UTF_8));
            } catch (IOException e) {
                received.append('<').append(e.getMessage()).append('>');
            }
            return received.toString();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    // ---- what the database sees ----

    private Connection owner() throws Exception {
        Connection connection = jdbc.getDataSource().getConnection();
        connection.setAutoCommit(false);
        return connection;
    }

    private void awaitWaiting(int sessions) {
        await().untilAsserted(() -> assertThat(serviceJdbc.queryForObject(
                "SELECT count(*) FROM pg_stat_activity WHERE usename = session_user AND wait_event_type = 'Lock'", Integer.class))
                .isGreaterThanOrEqualTo(sessions));
    }

    private int downloading() {
        return serviceJdbc.queryForObject("""
                SELECT count(*) FROM pg_stat_activity
                WHERE usename = session_user AND pid <> pg_backend_pid() AND xact_start IS NOT NULL AND query LIKE '%evidence_sha256%'""", Integer.class);
    }

    private int downloadsOnRecord(String customer) {
        return jdbc.queryForObject("SELECT count(*) FROM access_log WHERE customer_id = ? AND action = 'REPORT_DOWNLOADED'",
                Integer.class, customer);
    }

    private void manyEvents(String... customers) {
        for (String customer : customers) {
            jdbc.update("""
                    INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, resource, controls)
                    SELECT 'e-' || i, ?, ?::timestamptz + i * interval '1 second', 'AUTH_EVENT', repeat('x', 500), 'SOC2:CC6.1'
                    FROM generate_series(1, 20000) i""", customer, FROM.toString());
        }
    }

    // ---- gateways ----

    private static double refused(ConfigurableApplicationContext gateway, String limit) {
        return gateway.getBean(MeterRegistry.class).counter("auditflow.gateway.refused", "limit", limit).count();
    }

    private static int port(ConfigurableApplicationContext gateway) {
        return ((WebServerApplicationContext) gateway).getWebServer().getPort();
    }

    private ConfigurableApplicationContext gateway(String... more) throws Exception {
        var gateway = SpringApplication.run(ApiGatewayServiceApplication.class, arguments(more));
        open.add(gateway);
        return gateway;
    }

    private String[] arguments(String... more) throws Exception {
        return Stream.concat(Stream.of("--server.port=0", "--spring.profiles.active=local", "--audit.auth.enabled=false",
                "--audit.rate-limit.burst=1000000",
                "--spring.datasource.url=" + serviceJdbc.getDataSource().unwrap(HikariDataSource.class).getJdbcUrl(),
                "--spring.datasource.username=gateway", "--spring.datasource.password=restricted"), Stream.of(more)).toArray(String[]::new);
    }

    private static final class Separate implements AutoCloseable {
        private final Process process;
        private final int port;

        Separate(String[] arguments) throws Exception {
            List<String> command = new ArrayList<>(List.of(System.getProperty("java.home") + "/bin/java", "-Xmx256m", "-cp",
                    System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                    ApiGatewayServiceApplication.class.getName()));
            command.addAll(List.of(arguments));
            process = new ProcessBuilder(command).redirectErrorStream(true).start();
            CompletableFuture<Integer> started = new CompletableFuture<>();
            Thread reader = new Thread(() -> {
                Pattern line = Pattern.compile("Tomcat started on port (\\d+)");
                try (var output = process.inputReader()) {
                    for (String text; (text = output.readLine()) != null; ) {
                        Matcher found = line.matcher(text);
                        if (found.find()) {
                            started.complete(Integer.valueOf(found.group(1)));
                        }
                    }
                } catch (IOException e) {
                    // killed
                }
                started.completeExceptionally(new IllegalStateException("It did not start"));
            });
            reader.setDaemon(true);
            reader.start();
            port = started.get(90, TimeUnit.SECONDS);
        }

        void send(String signal) throws Exception {
            assertThat(new ProcessBuilder("kill", "-" + signal, Long.toString(process.pid())).start().waitFor()).isZero();
        }

        @Override
        public void close() {
            process.destroyForcibly();
        }
    }
}

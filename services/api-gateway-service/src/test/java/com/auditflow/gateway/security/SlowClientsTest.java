package com.auditflow.gateway.security;

import com.auditflow.gateway.ApiGatewayServiceApplication;
import com.auditflow.gateway.DatabaseTest;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Whoever sends without end or never reads keeps threads that every customer needs. Here there are 40 of them. */
@TestPropertySource(properties = {"audit.auth.enabled=true", "server.tomcat.threads.max=40"})
@ActiveProfiles(profiles = "test", inheritProfiles = false)
class SlowClientsTest extends DatabaseTest {

    private static final int MORE_THAN_THREADS = 60;
    private static final String RULES = "/api/v1/alert-rules";

    @DynamicPropertySource
    static void cognito(DynamicPropertyRegistry registry) {
        registry.add("audit.auth.issuer-uri", () -> TestJwks.ISSUER);
        registry.add("audit.auth.jwk-set-uri", () -> TestJwks.JWKS_URI);
        registry.add("audit.auth.client-id", () -> TestJwks.CLIENT_ID);
        registry.add("audit.auth.hosted-ui-domain", () -> "https://auditflow-test.auth.us-east-1.amazoncognito.com");
    }

    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void twoCustomers() {
        jdbc.update("DELETE FROM identity_grants WHERE subject LIKE '%-admin'");
        for (String customer : List.of("acme", "beta", "gamma", "delta")) {
            jdbc.update("""
                    INSERT INTO identity_grants
                        (issuer, subject, revision, customer_id, customer_role, platform_access, enabled, changed_at, activated_at)
                    VALUES (?, ?, 1, ?, 'ADMIN', false, true, now() - INTERVAL '1 hour', now() - INTERVAL '1 hour')
                    """, TestJwks.ISSUER, customer + "-admin", customer);
        }
    }

    @ParameterizedTest
    @CsvSource({"POST, true, application/json", "POST, false, application/json",
            "PUT, true, application/x-www-form-urlencoded", "PUT, false, application/x-www-form-urlencoded",
            "POST, false, application/x-www-form-urlencoded", "POST, false, multipart/form-data; boundary=b"})
    void bodiesThatNeverEndDoNotKeepAnotherCustomerFromBeingServed(String method, boolean signedIn, String type) throws Exception {
        assertServedDuring(method + " " + RULES + (method.equals("PUT") ? "/rule-1" : "") + " HTTP/1.1\r\nHost: localhost\r\n"
                + (signedIn ? authorization("acme") : "") + "Content-Type: " + type + "\r\nContent-Length: 500\r\n\r\n{", 1);
    }

    @Test
    void listsThatNobodyReadsDoNotKeepAnotherCustomerFromBeingServed() throws Exception {
        for (int i = 0; i < 200; i++) {
            event("e-" + i, "acme", Instant.now().minusSeconds(60 + i), "resource", "r".repeat(400));
        }
        assertServedDuring(get("/api/v1/audit-logs?limit=200", authorization("acme")), 90);
    }

    /** The bundle of the console is public. */
    @Test
    void filesThatNobodyReadsDoNotKeepAnotherCustomerFromBeingServed() throws Exception {
        Path assets = Path.of(getClass().getResource("/static/assets").toURI());
        Path large = Files.writeString(assets.resolve("large-1a2b3c4d.js"), "/".repeat(8 * 1024 * 1024));
        try {
            assertServedDuring(get("/assets/large-1a2b3c4d.js", ""), 1);
        } finally {
            Files.delete(large);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"/api/v1/me", "/nothing.here", "/index.html", "/actuator/health"})
    void smallAnswersThatNobodyReadsDoNotKeepAnotherCustomerFromBeingServed(String path) throws Exception {
        assertServedDuring(get(path, ""), 99);
    }

    /** Nobody counts the probes, so they must not get the threads that way either. */
    @ParameterizedTest
    @ValueSource(strings = {"/actuator/health/liveness", "/actuator/health/readiness", "/actuator", "//actuator/health",
            "/%61ctuator/health", "/actuator;a=b/health", "/x/..;/actuator/health"})
    void probesThatNeverEndDoNotKeepAnotherCustomerFromBeingServed(String probe) throws Exception {
        assertServedDuring(unfinished("GET", probe, ""), 1);
    }

    /** With the settings of production. If the load balancer got a 429, it would replace the task of all customers. */
    @Test
    void theProbesAreAnsweredWhileClientsHoldAllThatTheyCanGet() throws Exception {
        List<Socket> open = new ArrayList<>();
        try (var production = production(TestJwks.JWKS_URI, "--audit.rate-limit.burst=1000000")) {
            int here = port(production);
            for (String customer : List.of("acme", "beta", "gamma")) {
                String request = unfinished("POST", RULES, authorization(customer));
                for (int i = 0; i < 50; i++) {
                    open.add(send(here, request));
                }
            }
            Thread.sleep(3_000);
            assertThat(ask(here, "/api/v1/me", "delta").statusCode()).as("140 threads are held").isEqualTo(429);
            for (int i = 0; i < 5; i++) {
                assertThat(ask(here, "/actuator/health/liveness", null).statusCode()).isEqualTo(200);
                assertThat(ask(here, "/actuator/health/readiness", null).statusCode()).isEqualTo(200);
            }
        } finally {
            for (Socket socket : open) {
                socket.close();
            }
        }
    }

    /**
     * The keys of the customers are cached. Only tokens with a key that nobody knows need the identity
     * provider, and they come from one address without an identity.
     */
    @ParameterizedTest
    @ValueSource(strings = {"/index.html", "/nothing.here", "/api", "/%61pi/v1/me"})
    void tokensOfUnknownKeysDoNotTakeTheThreadsWhileTheKeyServerHangs(String path) throws Exception {
        AtomicReference<String> keys = new AtomicReference<>(TestJwks.KEYS);
        CountDownLatch end = new CountDownLatch(1);
        ExecutorService threads = Executors.newCachedThreadPool();
        HttpServer provider = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        provider.setExecutor(threads);
        provider.createContext("/keys", exchange -> {
            String now = keys.get();
            if (now == null) {
                try {
                    end.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return;
            }
            exchange.sendResponseHeaders(200, now.length());
            exchange.getResponseBody().write(now.getBytes(StandardCharsets.US_ASCII));
            exchange.close();
        });
        provider.start();
        String unknown = "Bearer " + TestJwks.signWithUnknownKey(TestJwks.idTokenClaims("beta").subject("beta-admin")
                .claim("cognito:groups", List.of("customer-admins")).build());
        List<Socket> open = new ArrayList<>();
        try (var production = production("http://127.0.0.1:" + provider.getAddress().getPort() + "/keys")) {
            int here = port(production);
            assertThat(ask(here, "/api/v1/me", "beta").statusCode()).as("the first fetch").isEqualTo(200);
            keys.set(null);

            String request = get(path, "Authorization: " + unknown + "\r\n");
            for (int i = 0; i < 600; i++) {
                open.add(send(here, request, "127.0.0.2"));
                if (i >= 300) {
                    // More than one address gets, for longer than any answer may take
                    Thread.sleep(33);
                }
            }
            for (int i = 0; i < 5; i++) {
                assertThat(ask(here, "/actuator/health/liveness", null).statusCode()).isEqualTo(200);
                assertThat(ask(here, "/api/v1/me", "beta").statusCode()).as("the key is cached").isEqualTo(200);
            }
            var waiting = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + here + "/api/v1/me"))
                    .timeout(Duration.ofSeconds(8)).header("Authorization", unknown).build();
            assertThat(http.send(waiting, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(503);

            keys.set(TestJwks.ROTATED_KEYS);
            await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() ->
                    assertThat(http.send(waiting, HttpResponse.BodyHandlers.ofString()).statusCode()).as("a new key").isEqualTo(200));
        } finally {
            end.countDown();
            for (Socket socket : open) {
                socket.close();
            }
            provider.stop(0);
            threads.shutdownNow();
        }
    }

    /** With the limits of production. A token that comes along changes nothing. */
    @Test
    void theFilesOfTheConsoleDoNotUseUpTheAllowanceOfTheApi() throws Exception {
        try (var production = production(TestJwks.JWKS_URI)) {
            int here = port(production);
            for (int i = 0; i < 60; i++) {
                for (String file : List.of("/", "/index.html", "/config.json", "/assets/app-1a2b3c4d.js", "/alerts")) {
                    var answer = ask(here, file, i % 2 == 0 ? null : "beta");
                    assertThat(answer.statusCode()).as(file).isEqualTo(200);
                    assertThat(answer.headers().firstValue("X-RateLimit-Remaining")).isEmpty();
                }
            }
            assertThat(ask(here, "/api/v1/me", "beta").headers().firstValue("X-RateLimit-Remaining")).contains("39");
        }
    }

    private ConfigurableApplicationContext production(String keys, String... more) throws SQLException {
        return SpringApplication.run(ApiGatewayServiceApplication.class, Stream.concat(Stream.of("--server.port=0",
                "--spring.profiles.active=test",
                "--spring.datasource.url=" + serviceJdbc.getDataSource().unwrap(HikariDataSource.class).getJdbcUrl(),
                "--spring.datasource.username=gateway", "--spring.datasource.password=restricted",
                "--audit.auth.issuer-uri=" + TestJwks.ISSUER, "--audit.auth.jwk-set-uri=" + keys,
                "--audit.auth.client-id=" + TestJwks.CLIENT_ID,
                "--audit.auth.hosted-ui-domain=https://auditflow-test.auth.us-east-1.amazoncognito.com"),
                Stream.of(more)).toArray(String[]::new));
    }

    private static int port(ConfigurableApplicationContext running) {
        return ((WebServerApplicationContext) running).getWebServer().getPort();
    }

    private void assertServedDuring(String request, int times) throws Exception {
        List<Socket> open = new ArrayList<>();
        try {
            for (int i = 0; i < MORE_THAN_THREADS; i++) {
                open.add(send(port, request.repeat(times)));
            }
            Thread.sleep(3_000);
            for (int i = 0; i < 5; i++) {
                HttpResponse<String> answer = ask(port, "/api/v1/audit-logs", "beta");
                assertThat(answer.statusCode()).as(answer.body()).isEqualTo(200);
                assertThat(ask(port, "/actuator/health/liveness", null).statusCode()).isEqualTo(200);
            }
        } finally {
            for (Socket socket : open) {
                socket.close();
            }
        }
    }

    private static Socket send(int port, String request) throws IOException {
        return send(port, request, "127.0.0.1");
    }

    private static Socket send(int port, String request, String from) throws IOException {
        Socket socket = new Socket();
        socket.bind(new InetSocketAddress(from, 0));
        socket.setReceiveBufferSize(4 * 1024);
        socket.connect(new InetSocketAddress("127.0.0.1", port));
        socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
        return socket;
    }

    private HttpResponse<String> ask(int port, String path, String customer) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).timeout(Duration.ofSeconds(3));
        if (customer != null) {
            request.header("Authorization", bearer(customer));
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String unfinished(String method, String path, String headers) {
        return method + " " + path + " HTTP/1.1\r\nHost: localhost\r\n" + headers
                + "Content-Type: application/json\r\nContent-Length: 500\r\n\r\n{";
    }

    private static String get(String path, String headers) {
        return "GET " + path + " HTTP/1.1\r\nHost: localhost\r\n" + headers + "\r\n";
    }

    private static String authorization(String customer) {
        return "Authorization: " + bearer(customer) + "\r\n";
    }

    private static String bearer(String customer) {
        return "Bearer " + TestJwks.sign(TestJwks.idTokenClaims(customer).subject(customer + "-admin")
                .claim("cognito:groups", List.of("customer-admins")).build());
    }
}

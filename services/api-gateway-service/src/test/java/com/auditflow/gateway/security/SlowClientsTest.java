package com.auditflow.gateway.security;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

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
        for (String customer : List.of("acme", "beta")) {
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
    @ValueSource(strings = {"/api/v1/me", "/nothing.here", "/index.html"})
    void smallAnswersThatNobodyReadsDoNotKeepAnotherCustomerFromBeingServed(String path) throws Exception {
        assertServedDuring(get(path, ""), 99);
    }

    private void assertServedDuring(String request, int times) throws Exception {
        List<Socket> open = new ArrayList<>();
        try {
            for (int i = 0; i < MORE_THAN_THREADS; i++) {
                Socket socket = new Socket();
                open.add(socket);
                socket.setReceiveBufferSize(4 * 1024);
                socket.connect(new InetSocketAddress("127.0.0.1", port));
                socket.getOutputStream().write(request.repeat(times).getBytes(StandardCharsets.US_ASCII));
            }
            Thread.sleep(3_000);
            for (int i = 0; i < 5; i++) {
                HttpResponse<String> answer = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/audit-logs"))
                        .header("Authorization", bearer("beta")).timeout(Duration.ofSeconds(3)).build(), HttpResponse.BodyHandlers.ofString());
                assertThat(answer.statusCode()).as(answer.body()).isEqualTo(200);
            }
        } finally {
            for (Socket socket : open) {
                socket.close();
            }
        }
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

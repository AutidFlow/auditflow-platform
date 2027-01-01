package com.auditflow.agent.publish;

import com.auditflow.common.enums.EventType;
import com.auditflow.agent.SourceBinding;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class IngestionPublisherTest {

    private record Answer(int status, String body) {
    }

    private record Request(String method, String token, String type, String body) {
    }

    private static final Instant REFUSED_AT = Instant.parse("2026-01-02T03:04:05Z");

    @TempDir
    Path directory;
    private HttpServer server;
    private final Queue<Answer> replies = new ConcurrentLinkedQueue<>();
    private final List<Request> sent = new CopyOnWriteArrayList<>();

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events/batch", exchange -> {
            try (exchange) {
                sent.add(new Request(exchange.getRequestMethod(), exchange.getRequestHeaders().getFirst("X-Audit-Token"),
                        exchange.getRequestHeaders().getFirst("Content-Type"),
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                Answer reply = replies.remove();
                byte[] bytes = reply.body().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Retry-After", "100");
                exchange.getResponseHeaders().add("Location", "/api/v1/events/batch");
                exchange.sendResponseHeaders(reply.status(), bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private IngestionPublisher publisher(String token) {
        return new IngestionPublisher("http://127.0.0.1:" + server.getAddress().getPort(), token, false,
                directory.resolve("agent.checkpoint").toString(), new SourceBinding("resistance", "synthetic", null));
    }

    private Path quarantine() {
        return directory.resolve("agent.checkpoint.quarantine.jsonl");
    }

    private static AuditEvent event(int id) {
        return AuditEvent.builder()
                .eventId("evt-" + id).customerId("resistance").userId("app_user")
                .type(EventType.DATABASE_QUERY).resource("resistance-mysql")
                .action("SELECT").ipAddress("203.0.113.1")
                .query("SELECT * FROM t WHERE a = 'private" + id + "' /* private */ AND id = " + id)
                .rawLog("private").timestamp(Instant.parse("2026-01-02T03:04:05Z")).build();
    }

    private void accepted(int n) {
        replies.add(new Answer(200, "{\"accepted\":" + n + ",\"rejected\":[]}"));
    }

    @Test
    void everyEventReachesTheWireRedactedWithTheSourcesTimestampAndToken() {
        accepted(500);
        accepted(1);
        assertThat(publisher("tok-1").publish(IntStream.range(0, 501).mapToObj(IngestionPublisherTest::event).toList()))
                .contains(List.of());
        assertThat(sent).hasSize(2).allSatisfy(request -> {
            assertThat(request.method()).isEqualTo("POST");
            assertThat(request.type()).isEqualTo("application/json");
            assertThat(request.token()).isEqualTo("tok-1");
            assertThat(request.body()).doesNotContain("private", "rawLog", "tok-1")
                    .contains("2026-01-02T03:04:05Z", "203.0.113.1", "SELECT * FROM t WHERE a = ? AND id = ?");
        });
        assertThat(AuditJson.mapper().readTree(sent.get(0).body()).size()).isEqualTo(500);
        assertThat(AuditJson.mapper().readTree(sent.get(1).body()).get(0).get("eventId").asString()).isEqualTo("evt-500");
        assertThat(quarantine()).doesNotExist();
    }

    @Test
    void storesOnlyTheRejectedEventsAndNeverTheServersFreeText() throws IOException {
        replies.add(new Answer(200, """
                {"accepted":1,"rejected":[{"index":1,"eventId":"evt-2","error":"validation","message":"private"}]}
                """));
        var cut = event(2).toBuilder().query("SELECT 'it\\'s private_marker").build();
        assertThat(publisher("").publish(List.of(event(1), cut))).contains(List.of(REFUSED_AT));
        assertThat(sent.get(0).token()).isNull();
        assertThat(sent.get(0).body()).contains("SELECT ?").doesNotContain("private_marker");
        assertThat(Files.readAllLines(quarantine())).singleElement().asString()
                .contains("evt-2", "SELECT ?").doesNotContain("evt-1", "private");
        if (directory.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            assertThat(Files.getPosixFilePermissions(quarantine())).isEqualTo(PosixFilePermissions.fromString("rw-------"));
        }
    }

    @Test
    void isolatesAnOversizedOrMalformedRecordFromItsValidNeighbours() throws IOException {
        replies.add(new Answer(413, ""));
        accepted(1);
        replies.add(new Answer(400, ""));
        assertThat(publisher("").publish(List.of(event(1), event(2)))).contains(List.of(REFUSED_AT));
        assertThat(sent).hasSize(3);
        assertThat(Files.readString(quarantine())).contains("evt-2").doesNotContain("evt-1");
    }

    @Test
    void quarantineFailureHoldsTheCheckpoint() throws IOException {
        Files.createDirectory(quarantine());
        replies.add(new Answer(400, "private"));
        assertThat(publisher("").publish(List.of(event(1)))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = {301, 307, 401, 403, 429, 503})
    void holdsTheCheckpointAndBacksOffWithoutForwardingCredentials(int status) {
        replies.add(new Answer(status, "private"));
        var publisher = publisher("secret");
        assertThat(publisher.publish(List.of(event(1)))).isEmpty();
        assertThat(publisher.ready()).isFalse();
        assertThat(publisher.publish(List.of(event(1)))).isEmpty();
        assertThat(sent).hasSize(1);
        assertThat(quarantine()).doesNotExist();
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "not json", "{\"accepted\":0,\"rejected\":[]}",
            "{\"accepted\":0,\"rejected\":[{\"index\":1}]}",
            "{\"accepted\":0,\"rejected\":[{\"index\":0,\"eventId\":\"wrong\"}]}"})
    void anInvalidReceiptNeverAdvancesTheCheckpoint(String body) {
        replies.add(new Answer(200, body));
        assertThat(publisher("").publish(List.of(event(1)))).isEmpty();
        assertThat(quarantine()).doesNotExist();
    }

    @ParameterizedTest
    @ValueSource(strings = {"127.0.0.1", "[::1]", "localhost", "ingestion-service", "intake.example"})
    void enrolledSourcesAlwaysRequireHttps(String host) {
        var enrolled = new SourceBinding("acme", "shop", "00000000-1111-2222-3333-444444444444");
        String token = "af1_" + "a".repeat(64);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new IngestionPublisher("http://" + host, token, false, "", enrolled))
                .withMessageContaining("HTTPS").withMessageNotContaining(token);
        assertThat(new IngestionPublisher("https://" + host, token, false, "", enrolled).ready()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://outside.test", "http://192.0.2.1", "https://private@host", "file:///private",
            "https://outside.test", "https://ingestion-service.example", "http://another-service", "http://ingestion-service:8888"})
    void refusesUntrustedTokenDestinations(String url) {
        var local = new SourceBinding("resistance", "synthetic", null);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new IngestionPublisher(url, "secret", false, "", local))
                .withMessageNotContaining("secret").withMessageNotContaining("private");
        assertThatIllegalArgumentException().isThrownBy(() -> new IngestionPublisher(url, "", true, "", local));
    }
}

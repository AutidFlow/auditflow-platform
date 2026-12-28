package com.auditflow.ingestion;

import com.auditflow.common.json.AuditJson;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.auditflow.ingestion.TestEvents.event;
import static com.auditflow.ingestion.TestEvents.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The service with no broker anywhere. It cannot do its work and has to say
 * so, quickly and to everybody, and above all stay alive: if an outage of
 * Kafka could fail the liveness probe, ECS would kill every ingestion task
 * and start new ones into the same outage.
 *
 * <p>Local intake verifies its broker before startup. Stop that broker before any request.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.profiles.active=local",
                "audit.ingestion.tokens=acme=tok-a,globex=tok-g",
                "spring.kafka.admin.auto-create=false",
                "audit.ingestion.ack-timeout=4s",
                // every source here is one address
                "audit.ingestion.rate-limit.enabled=false"
        })
@ExtendWith(OutputCaptureExtension.class)
class KafkaOutageTest {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1")
            .withEnv("CLUSTER_ID", "QXVkaXRGbG93RGVtb1YwMQ");

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        String bootstrap = KAFKA.getBootstrapServers();
        registry.add("spring.kafka.bootstrap-servers", () -> bootstrap);
    }

    @BeforeEach
    void disconnectBroker() {
        if (KAFKA.isRunning()) KAFKA.stop();
    }

    private static final String REFUSAL =
            "{\"error\":\"unavailable\",\"message\":\"%s\"}";
    private static final String TOO_MANY_WAITING =
            REFUSAL.formatted("too many requests are waiting to be stored; send this one again");
    private static final String NOT_STORED =
            REFUSAL.formatted("the events could not be stored; send the request again");

    @LocalServerPort
    private int port;

    @Autowired
    private MeterRegistry meters;

    @Test
    void theProcessIsAliveAndNotReadyAndSaysNoMoreThanThat() {
        HttpSource probe = new HttpSource(port, null);

        HttpResponse<String> liveness = probe.get("/actuator/health/liveness");
        assertThat(liveness.statusCode()).isEqualTo(200);
        assertThat(liveness.body()).isEqualTo("{\"status\":\"UP\"}");

        await().until(() -> probe.get("/actuator/health/readiness").statusCode() == 503);
        HttpResponse<String> readiness = probe.get("/actuator/health/readiness");
        assertThat(readiness.body()).isEqualTo("{\"status\":\"DOWN\"}");

        HttpResponse<String> health = probe.get("/actuator/health");
        assertThat(health.statusCode()).isEqualTo(503);
        assertThat(AuditJson.mapper().readTree(health.body()))
                .isEqualTo(AuditJson.mapper().readTree("{\"status\":\"DOWN\",\"groups\":[\"liveness\",\"readiness\"]}"));
    }

    @Test
    void severalHundredWaitingSourcesLeaveTheServiceResponsive(CapturedOutput log) {
        HttpSource acme = new HttpSource(port, "tok-a");
        byte[] event = json(event("evt-1", "acme", "resource", "a customer's secret")).getBytes(StandardCharsets.UTF_8);
        long start = System.nanoTime();
        List<CompletableFuture<Timed>> flood = IntStream.range(0, 400)
                .mapToObj(i -> timed(() -> acme.postLater("/api/v1/events", event))).toList();
        // The first refusal says that the sources that got in are all waiting.
        CompletableFuture.anyOf(flood.toArray(CompletableFuture[]::new)).join();

        int newcomers = 0;
        for (; elapsed(start).toMillis() < 3_000; newcomers++) {
            Timed liveness = timed(() -> acme.send(acme.request("/actuator/health/liveness").GET())).join();
            assertThat(liveness.answer.statusCode()).isEqualTo(200);
            // what had to wait for a thread would wait for one of the four seconds to end
            assertThat(liveness.took).isLessThan(Duration.ofSeconds(1));

            Timed newcomer = timed(() -> acme.postLater("/api/v1/events", event)).join();
            assertRefused(newcomer.answer, TOO_MANY_WAITING);
            assertThat(newcomer.took).isLessThan(Duration.ofSeconds(1));
        }

        List<Timed> answers = flood.stream().map(CompletableFuture::join).toList();
        List<Timed> waited = answers.stream().filter(timed -> timed.answer.body().equals(NOT_STORED)).toList();
        // 112 is three quarters of audit.ingestion.max-in-flight, which is what one source may have. A
        // connection that took more than four seconds to open would get in after them.
        assertThat(waited).hasSizeBetween(112, 2 * 112);
        assertThat(waited).allSatisfy(timed -> {
            assertRefused(timed.answer, NOT_STORED);
            assertThat(timed.took).isLessThan(Duration.ofSeconds(8));
        });
        assertThat(answers).filteredOn(timed -> !waited.contains(timed))
                .allSatisfy(timed -> assertRefused(timed.answer, TOO_MANY_WAITING));

        // Why, once for each request that was tried, and never what was in it.
        assertThat(log.toString().lines().filter(line -> line.contains("Kafka did not acknowledge 1 event(s)")))
                .hasSameSizeAs(waited)
                .allMatch(line -> line.contains("Topic audit-events not present in metadata"));
        assertThat(log.toString()).doesNotContain("ERROR").doesNotContain("a customer's secret");
        // the alarm in CloudWatch is on this one
        assertThat(meters.get("auditflow.ingestion.events").tag("result", "publish_failed").counter().count())
                .isGreaterThanOrEqualTo(answers.size() + newcomers);
    }

    /** Anybody can ask, without a token, and one look at a broker that is gone takes three seconds. */
    @Test
    void moreReadinessProbesThanThreadsLeaveTheServiceResponsive() {
        HttpSource probe = new HttpSource(port, null);
        HttpSource globex = new HttpSource(port, "tok-g");
        List<CompletableFuture<Timed>> flood = IntStream.range(0, 400)
                .mapToObj(i -> timed(() -> probe.send(probe.request("/actuator/health/readiness").GET()))).toList();

        for (int i = 0; i < 5; i++) {
            Timed liveness = timed(() -> probe.send(probe.request("/actuator/health/liveness")
                    .timeout(Duration.ofSeconds(3)).GET())).join();
            assertThat(liveness.answer.statusCode()).isEqualTo(200);
        }
        Timed other = timed(() -> globex.postLater("/api/v1/events",
                json(event("evt-1", "globex")).getBytes(StandardCharsets.UTF_8))).join();
        assertRefused(other.answer, NOT_STORED);
        // four seconds of them are for the broker
        assertThat(other.took).isLessThan(Duration.ofSeconds(6));
        assertThat(flood.stream().map(CompletableFuture::join)).allSatisfy(asked ->
                assertThat(asked.took).isLessThan(Duration.ofSeconds(6)));
    }

    /** All of these at once would be 800 MB. */
    @Test
    void largeBatchesAreTurnedAwayBeforeTheyFillTheMemory() {
        HttpSource acme = new HttpSource(port, "tok-a");
        HttpSource globex = new HttpSource(port, "tok-g");
        String events = json(List.of(event("evt-1", "acme"), event("evt-2", "acme")));
        byte[] batch = (events + " ".repeat(4 * 1024 * 1024 - events.length())).getBytes(StandardCharsets.UTF_8);
        long start = System.nanoTime();

        List<CompletableFuture<HttpResponse<String>>> flood = IntStream.range(0, 200)
                // Only 50 refused bodies are read to their end. Who sends another one is cut off
                .mapToObj(i -> acme.postLater("/api/v1/events/batch", batch).exceptionally(cutOff -> null)).toList();
        CompletableFuture.anyOf(flood.toArray(CompletableFuture[]::new)).join();

        // what one source may take leaves room for another
        assertRefused(globex.post("/api/v1/events", json(event("evt-1", "globex"))), NOT_STORED);
        List<HttpResponse<String>> answers = flood.stream().map(CompletableFuture::join).filter(Objects::nonNull).toList();
        assertThat(answers).hasSizeGreaterThanOrEqualTo(50).allSatisfy(answer -> assertThat(answer.statusCode()).isEqualTo(503));
        // One source has room for one of these, and whichever gets it keeps it for four seconds.
        assertThat(answers).filteredOn(answer -> answer.body().equals(NOT_STORED))
                .hasSizeLessThanOrEqualTo(1 + (int) elapsed(start).toSeconds() / 4);
    }

    private static void assertRefused(HttpResponse<String> answer, String body) {
        assertThat(answer.statusCode()).isEqualTo(503);
        assertThat(answer.headers().firstValue("Retry-After")).contains("5");
        assertThat(answer.body()).isEqualTo(body);
    }

    private record Timed(HttpResponse<String> answer, Duration took) {
    }

    private static CompletableFuture<Timed> timed(Supplier<CompletableFuture<HttpResponse<String>>> request) {
        long start = System.nanoTime();
        return request.get().thenApply(answer -> new Timed(answer, elapsed(start)));
    }

    private static Duration elapsed(long start) {
        return Duration.ofNanos(System.nanoTime() - start);
    }
}

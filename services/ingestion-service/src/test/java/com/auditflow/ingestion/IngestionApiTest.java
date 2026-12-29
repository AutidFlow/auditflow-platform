package com.auditflow.ingestion;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;

import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.auditflow.ingestion.TestEvents.event;
import static com.auditflow.ingestion.TestEvents.json;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a source sees and what enrichment then finds on the topic: the real
 * server, asked over real connections, in front of a real broker. The rules
 * for single events are in {@code EventIntakeTest}; the service without a
 * broker is in {@code KafkaOutageTest}.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.profiles.active=local",
                "audit.ingestion.tokens=acme=tok-a,globex=tok-g,busy=tok-b",
                "audit.ingestion.tenant-rate-limit.burst=600",
                "audit.ingestion.tenant-rate-limit.events-per-second=1",
                "audit.ingestion.ack-timeout=3s"
        })
class IngestionApiTest {

    private static final String ONE = "/api/v1/events";
    private static final String BATCH = "/api/v1/events/batch";

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1")
            .withEnv("CLUSTER_ID", "QXVkaXRGbG93RGVtb1YwMQ");

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    private final int port;
    private final MeterRegistry meters;
    private final HttpSource acme;

    IngestionApiTest(@LocalServerPort int port, @Autowired MeterRegistry meters) {
        this.port = port;
        this.meters = meters;
        this.acme = new HttpSource(port, "tok-a");
    }

    @Test
    void explicitOpenIntakeCanPublishToTheSyntheticBroker() {
        try (var app = SpringApplication.run(IngestionServiceApplication.class,
                "--server.port=0", "--spring.profiles.active=local", "--audit.ingestion.allow-open=true",
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers())) {
            int openPort = ((WebServerApplicationContext) app).getWebServer().getPort();
            var source = new HttpSource(openPort, null);
            assertThat(source.post(ONE, json(event("open-1", "acme"))).statusCode()).isEqualTo(202);
            assertThat(topic().get("open-1").key()).isEqualTo("acme");
        }
    }

    @Test
    void whenTheAnswerIs202TheEventIsOnTheTopicWithoutTheValuesInItsQuery() {
        Instant occurredAt = Instant.now().minus(3, ChronoUnit.DAYS).truncatedTo(ChronoUnit.MILLIS);

        HttpResponse<String> answer = acme.post(ONE, json(event("one-1", "acme", "occurredAt", occurredAt.toString(),
                "query", "UPDATE users SET iban = 'DE02120300000000202051' WHERE id = 4711")));

        assertThat(answer.statusCode()).isEqualTo(202);
        assertThat(answer.body()).isEmpty();
        ConsumerRecord<String, String> record = topic().get("one-1");
        assertThat(record.key()).isEqualTo("acme");
        assertThat(record.value()).doesNotContain("DE02120300000000202051", "4711");
        // read the way enrichment reads it
        AuditEvent event = AuditJson.mapper().readValue(record.value(), AuditEvent.class);
        assertThat(event.getQuery()).isEqualTo("UPDATE users SET iban = ? WHERE id = ?");
        assertThat(event.getTimestamp()).isEqualTo(occurredAt);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
            comment | SELECT id, /*! don't keep private_comment */ 'private_value' FROM customers | SELECT id, ?
            mysql   | SELECT id, /*!50000 'x */ private_marker' */ FROM customers               | SELECT id, ?
            maria   | SELECT id, /*M!100100 "x */ private_marker" */ FROM customers             | SELECT id, ?
            nested  | SELECT /* a /* b */ 'x */ private_marker' FROM customers                    | SELECT ?
            dollars | SET @$amount$ = '$amount$ private_marker'                                    | SET @?
            path    | SELECT 'C:\\' AS path FROM t WHERE name LIKE'private_marker                  | SELECT ?
            flags   | UPDATE profiles SET opted_in=FALSE, eligible=TrUe, email=null WHERE id=17   | UPDATE profiles SET opted_in=?, eligible=?, email=? WHERE id=?
            """)
    void ambiguousDelimitersCannotExposeValuesOnKafka(String id, String query, String prefix) {
        assertThat(acme.post(ONE, json(event(id, "acme", "query", query))).statusCode()).isEqualTo(202);
        String value = topic().get(id).value();
        assertThat(value).doesNotContain("private_");
        assertThat(AuditJson.mapper().readValue(value, AuditEvent.class).getQuery()).startsWith(prefix);
    }

    @Test
    void aBatchStoresTheGoodEventsAndHandsBackTheOthers() {
        HttpResponse<String> answer = acme.post(BATCH, "["
                + json(event("batch-0", "acme", "query", "SELECT 'a secret'")) + ","
                + json(event("batch-1", "acme", "rawLog", "a\u0000b", "action", "x".repeat(200))) + ","
                + "\"not an event\","
                + json(event("batch-3", "acme")) + "]");

        assertThat(answer.statusCode()).isEqualTo(200);
        assertThat(tree(answer)).isEqualTo(AuditJson.mapper().readTree("""
                {"accepted": 2, "rejected": [
                  {"index": 1, "eventId": "batch-1", "error": "validation", "message": "some fields are invalid",
                   "fields": {"action": "size must be between 0 and 128",
                              "rawLog": "raw logs are not accepted"}},
                  {"index": 2, "eventId": null, "error": "validation", "message": "an event is a JSON object"}]}
                """));
        Map<String, ConsumerRecord<String, String>> topic = topic();
        assertThat(topic).containsKeys("batch-0", "batch-3").doesNotContainKey("batch-1");
        assertThat(topic.get("batch-0").value()).doesNotContain("a secret");
    }

    @Test
    void aBatchOfFiveHundredEventsIsStoredInTheOrderItWasSent() {
        HttpResponse<String> answer = new HttpSource(port, "tok-g").post(BATCH,
                json(IntStream.range(0, 500).mapToObj(i -> event("full-" + i, "globex")).toList()));

        assertThat(tree(answer)).isEqualTo(AuditJson.mapper().readTree("{\"accepted\": 500, \"rejected\": []}"));
        Map<String, ConsumerRecord<String, String>> topic = topic();
        assertThat(IntStream.range(0, 500).mapToLong(i -> topic.get("full-" + i).offset()).toArray()).isSorted();
    }

    @Test
    void anEventForAnotherCustomerRefusesTheWholeRequestAndStoresNothing() {
        assertError(acme.post(ONE, json(event("forged-0", "globex"))), 403, "forbidden");
        assertError(acme.post(BATCH, json(List.of(event("forged-1", "acme"), event("forged-2", "globex")))),
                403, "forbidden");

        for (String foreign : List.of("{\"type\":\"BAD\",\"customerId\":\"globex\"}",
                "{\"type\":\"BAD\",\"sourceId\":\"other\"}")) {
            assertError(acme.post(BATCH, "[" + json(event("forged-prefix", "acme")) + "," + foreign + "]"),
                    403, "forbidden");
        }
        assertError(acme.post(BATCH, "[" + json(event("duplicate-prefix", "acme"))
                + ",{\"customerId\":\"globex\",\"customerId\":\"acme\"}]"), 400, "bad_request");
        assertThat(topic()).doesNotContainKeys("forged-0", "forged-1", "forged-2", "forged-prefix", "duplicate-prefix");
    }

    @Test
    void withoutOneOfOurTokensNothingIsStored() {
        for (String token : new String[]{null, "", "tok-", "tok-a,tok-g"}) {
            assertError(new HttpSource(port, token).post(ONE, json(event("anonymous", "acme"))), 401, "unauthenticated");
        }

        assertThat(topic()).doesNotContainKey("anonymous");
    }

    /**
     * The token filter and the server each have their own idea of what a
     * path means. Wherever the server's ends at an event endpoint, the
     * filter must have asked for a token, whatever the path looked like.
     */
    @Test
    void noSpellingOfThePathGetsAnEventInWithoutAToken() {
        List<String> spellings = List.of(
                "/api/v1/events", "/api/v1/events/batch", "/api/v1/events/", "//api/v1/events", "/api//v1/events",
                "/%61pi/v1/events", "/api/v1/event%73", "/api%2Fv1/events", "/api/v1%2fevents", "/%2e/api/v1/events",
                "/api/v1/events;a=b", "/api;/v1/events", "/;/api/v1/events", "/api/v1/events;/actuator/health",
                "/api/v1/events?/actuator/health", "/api/v1/events%3b/actuator/health", "/api/v1/events%00",
                "/actuator/health/../../api/v1/events", "/actuator/health/%2e%2e/%2e%2e/api/v1/events",
                "/actuator/health/..;/..;/api/v1/events", "/actuator/health;/../../api/v1/events",
                "/actuator/health/..%2f..%2fapi/v1/events", "/actuator/health/liveness/../../../api/v1/events",
                "/actuator/health\\..\\..\\api\\v1\\events", "/actuator/health/%5c../../api/v1/events",
                "/actuator/../api/v1/events", "/api/v1/./events", "/api/v1/x/../events",
                "http://localhost/api/v1/events", "/actuator/health", "/actuator/health/liveness;/../../api/v1/events");
        HttpSource nobody = new HttpSource(port, null);

        Map<String, Integer> arrived = new HashMap<>();
        for (String path : spellings) {
            int withoutToken = nobody.statusOfRawPost(path, json(event("smuggled", "acme")));
            assertThat(withoutToken).as(path).isNotEqualTo(202);
            if (acme.statusOfRawPost(path, json(event("spelled", "acme"))) == 202) {
                arrived.put(path, withoutToken);
            }
        }

        // Some of the odd ones do arrive with a token, or this would prove nothing.
        assertThat(arrived).containsKeys("/%61pi/v1/events", "/api/v1/event%73", "/api/v1/events;a=b", "/api;/v1/events");
        assertThat(arrived.values()).containsOnly(401);
        assertThat(topic()).containsKey("spelled").doesNotContainKey("smuggled");
    }

    @ParameterizedTest
    @CsvSource({ONE + ", 131072", BATCH + ", 4194304"})
    void aBodyOverTheCapIsRefusedHoweverItIsSent(String path, int cap) {
        String event = json(event("size-" + cap, "acme"));
        String body = path.equals(BATCH) ? "[" + event + "]" : event;
        byte[] full = (body + " ".repeat(cap - body.length())).getBytes(StandardCharsets.UTF_8);
        // not JSON either, but that is found out only by reading it all
        byte[] over = "x".repeat(cap + 1).getBytes(StandardCharsets.UTF_8);
        byte[] twice = "x".repeat(2 * cap).getBytes(StandardCharsets.UTF_8);

        assertThat(acme.postLater(path, full).join().statusCode()).isBetween(200, 202);
        assertThat(acme.postChunked(path, full).statusCode()).isBetween(200, 202);
        for (byte[] tooLarge : List.of(over, twice)) {
            assertError(acme.postLater(path, tooLarge).join(), 413, "too_large");
            assertError(acme.postChunked(path, tooLarge), 413, "too_large");
        }
    }

    /** One tenant cannot fill the pipeline all of them share, and the per-address limit does not see batches. */
    @Test
    void aTenantOverItsEventRateIsToldWhenToComeBackAndTheOthersNoticeNothing() {
        HttpSource busy = new HttpSource(port, "tok-b");
        String batch = json(IntStream.range(0, 500).mapToObj(i -> event("busy-" + i, "busy")).toList());

        assertThat(busy.post(BATCH, batch).statusCode()).isEqualTo(200);
        HttpResponse<String> refused = busy.post(BATCH, batch);

        assertError(refused, 429, "rate_limited");
        // 100 of the 600 were left, and they come back at one a second
        assertThat(Integer.parseInt(refused.headers().firstValue("Retry-After").orElseThrow())).isBetween(390, 400);
        assertThat(eventsByResult()).containsEntry("rate_limited", 500);
        assertThat(acme.post(ONE, json(event("quiet-1", "acme"))).statusCode()).isEqualTo(202);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "{", "null", "[]", "[{\"eventId\":\"x\"}]"})
    void whatIsNotOneEventIsA400(String body) {
        assertThat(acme.post(ONE, body).statusCode()).isEqualTo(400);
        assertError(acme.post(BATCH, body.startsWith("[{") ? "{}" : body), 400, "bad_request");
    }

    @Test
    void failuresThatNeverReachTheIntakeHaveTheSameShape() {
        assertError(acme.get(ONE), 405, "method_not_allowed");
        assertError(acme.get("/api/v1/nothing"), 404, "not_found");
        assertError(acme.send(acme.request(ONE).setHeader("Content-Type", "text/plain")
                .POST(BodyPublishers.ofString("{}"))).join(), 415, "unsupported_media_type");
    }

    /** Or a source with an odd HTTP client gets a 500 where it was told to come back later. */
    @Test
    void anAnswerIsJsonAlsoForACallerThatDidNotAskForIt() {
        for (String path : List.of(ONE, BATCH, "/api/v1/nothing")) {
            int status = path.equals(ONE) || path.equals(BATCH) ? 400 : 404;
            assertError(acme.send(acme.request(path).header("Accept", "text/plain")
                    .POST(BodyPublishers.ofString("no JSON"))).join(), status, status == 400 ? "bad_request" : "not_found");
        }
        HttpResponse<String> batch = acme.send(acme.request(BATCH).header("Accept", "text/csv")
                .POST(BodyPublishers.ofString(json(List.of(event("accept-1", "acme")))))).join();
        assertThat(tree(batch).get("accepted").intValue()).isEqualTo(1);
    }

    /** An alarm reads these, and it is events that are lost, not requests. */
    @Test
    void everyEventIsCountedByWhatBecameOfIt() {
        Map<String, Integer> before = eventsByResult();

        acme.post(BATCH, json(List.of(event("count-0", "acme"), event("count-1", "acme"), event("not an id", "acme"))));
        acme.post(ONE, "not JSON");
        acme.post(BATCH, json(List.of(event("count-2", "acme"), event("count-3", "globex"))));

        Map<String, Integer> counted = eventsByResult();
        counted.replaceAll((result, count) -> count - before.get(result));
        assertThat(counted).isEqualTo(Map.of(
                "accepted", 2, "invalid", 2, "tenant_mismatch", 2, "rate_limited", 0, "publish_failed", 0));
    }

    private Map<String, Integer> eventsByResult() {
        return meters.find("auditflow.ingestion.events").counters().stream().collect(Collectors.toMap(
                counter -> counter.getId().getTag("result"), counter -> (int) counter.count()));
    }

    @Test
    void theTopicIsDeclaredWithItsRetentionAndPartitions() throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, "audit-events");
            assertThat(admin.describeConfigs(List.of(topic)).all().get().get(topic).get("retention.ms").value())
                    .isEqualTo(String.valueOf(Duration.ofDays(7).toMillis()));
            assertThat(admin.describeTopics(List.of("audit-events")).allTopicNames().get().get("audit-events").partitions())
                    .hasSize(6);
        }
    }

    /**
     * An outage as it is in production: the broker was there and stops
     * answering. The source keeps its event, sends it again and has it
     * stored, without anybody restarting anything.
     */
    @Test
    void aBrokerThatStopsAnsweringCostsNothingButTime() {
        HttpSource probe = new HttpSource(port, null);
        String event = json(event("outage-1", "acme"));
        assertThat(probe.get("/actuator/health/readiness").body()).isEqualTo("{\"status\":\"UP\"}");
        assertThat(acme.post(ONE, json(event("outage-0", "acme"))).statusCode()).isEqualTo(202);

        KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            HttpResponse<String> refused = acme.post(ONE, event);

            assertError(refused, 503, "unavailable");
            assertThat(refused.headers().firstValue("Retry-After")).contains("5");
            assertThat(probe.get("/actuator/health/liveness").statusCode()).isEqualTo(200);
        } finally {
            KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        assertThat(acme.post(ONE, event).statusCode()).isEqualTo(202);
        assertThat(topic()).containsKey("outage-1");
    }

    private static void assertError(HttpResponse<String> answer, int status, String error) {
        assertThat(answer.statusCode()).as(answer.body()).isEqualTo(status);
        assertThat(answer.headers().firstValue("Content-Type")).hasValueSatisfying(type ->
                assertThat(type).startsWith("application/json"));
        JsonNode body = tree(answer);
        assertThat(body.propertyNames()).containsExactlyInAnyOrder("error", "message");
        assertThat(body.get("error").stringValue()).isEqualTo(error);
        assertThat(body.get("message").stringValue()).isNotBlank().doesNotContain("Exception", "com.auditflow");
    }

    private static JsonNode tree(HttpResponse<String> answer) {
        return AuditJson.mapper().readTree(answer.body());
    }

    /** All of the topic, as it is now, by event id. What a request that was answered did not put there, it never will. */
    private static Map<String, ConsumerRecord<String, String>> topic() {
        Map<String, ConsumerRecord<String, String>> records = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()),
                new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor("audit-events").stream()
                    .map(partition -> new TopicPartition(partition.topic(), partition.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            while (partitions.stream().anyMatch(partition -> consumer.position(partition) < ends.get(partition))) {
                consumer.poll(Duration.ofMillis(200)).forEach(record ->
                        records.put(AuditJson.mapper().readTree(record.value()).get("eventId").stringValue(), record));
            }
        }
        return records;
    }
}

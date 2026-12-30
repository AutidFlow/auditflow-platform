package com.auditflow.alerting;

import com.auditflow.alerting.matching.RuleBook;
import com.auditflow.alerting.testing.FakeServer;
import com.auditflow.alerting.testing.TestDatabase;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.rules.AlertRuleRows;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.auditflow.alerting.testing.TestDatabase.alertsFor;
import static com.auditflow.alerting.testing.TestDatabase.delivery;
import static com.auditflow.alerting.testing.TestDatabase.event;
import static com.auditflow.alerting.testing.TestDatabase.jdbc;
import static com.auditflow.alerting.testing.TestDatabase.rule;
import static com.auditflow.alerting.testing.TestDatabase.save;
import static com.auditflow.alerting.testing.TestDatabase.savedEvent;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The whole service, wired for real and configured as it is in production,
 * by its environment variables: an enriched event lands on the topic (real
 * Kafka), trips a rule in alert_rules (real Postgres), and somebody is told
 * at the webhook that is theirs (a server that stands in for Slack).
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "audit.alerting.rules-refresh=PT0.2S",
        // two seconds of patience with the database, instead of forty
        "audit.alerting.retry.initial-interval=200ms",
        "audit.alerting.retry.max-interval=200ms",
        "audit.alerting.retry.max-retries=10",
        "spring.datasource.hikari.connection-timeout=1000"
})
@AutoConfigureMockMvc
@ActiveProfiles("test")
// This context runs an independent dispatcher over TestDatabase. Caching
// it after the webhook closes lets it claim other tests' alerts.
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class AlertingEndToEndTest {

    private static final String ENRICHED = "audit-events-enriched";
    private static final String DEAD_LETTERS = "audit-events-enriched.DLT";

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1");
    private static final FakeServer SLACK = new FakeServer();
    private static final FakeServer GLOBEX = new FakeServer();

    @DynamicPropertySource
    static void environment(DynamicPropertyRegistry registry) {
        registry.add("KAFKA_BOOTSTRAP_SERVERS", KAFKA::getBootstrapServers);
        registry.add("AURORA_JDBC_URL", TestDatabase.container()::getJdbcUrl);
        registry.add("AURORA_USERNAME", () -> "sender");
        registry.add("AURORA_PASSWORD", () -> "local-fixture");
        registry.add("ALERT_SLACK_WEBHOOKS", () -> "acme=" + SLACK.url("/acme") + ",globex=" + GLOBEX.url("/globex"));
        registry.add("ALERT_SLACK_WEBHOOK_URL", () -> SLACK.url("/operator"));
    }

    /** enrichment-service declares this one in production. */
    @TestConfiguration
    static class Topics {
        @Bean
        NewTopic enrichedTopic() {
            return KafkaConnection.topic(ENRICHED, 6, Duration.ofDays(1));
        }
    }

    @Autowired
    private RuleBook rules;
    @Autowired
    private ConsumerFactory<String, AuditEvent> consumers;
    @Autowired
    private MeterRegistry meters;
    @LocalServerPort
    private int port;
    @Autowired
    private MockMvc mockMvc;

    @BeforeEach
    void emptyDatabase() {
        TestDatabase.empty();
        TestDatabase.approve("acme", "slack", SLACK.url("/acme"));
        TestDatabase.approve("globex", "slack", GLOBEX.url("/globex"));
        SLACK.requests().clear();
        GLOBEX.requests().clear();
    }

    @AfterAll
    static void close() {
        SLACK.close();
        GLOBEX.close();
    }

    /** As enrichment-service sends it: the same producer, so the same bytes. */
    private static void publish(AuditEvent event) throws Exception {
        var kafka = new KafkaConnection(KAFKA.getBootstrapServers(), false);
        publish(kafka.producer(Duration.ofSeconds(10)), event.getCustomerId(), event);
    }

    private static void publishBytes(String key, String value) throws Exception {
        publish(new DefaultKafkaProducerFactory<>(
                Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()),
                new StringSerializer(), new ByteArraySerializer()),
                key, value == null ? null : value.getBytes(StandardCharsets.UTF_8));
    }

    private static <T> void publish(ProducerFactory<String, T> producers, String key, T value) throws Exception {
        try {
            new KafkaTemplate<>(producers).send(ENRICHED, key, value).get(10, TimeUnit.SECONDS);
        } finally {
            // Test-owned clients otherwise keep trying to reconnect to a
            // container that no longer exists for the rest of the suite.
            producers.reset();
        }
    }

    /** A rule saved through the API is live after the next refresh. */
    private void awaitRule(String customerId, String ruleId) {
        // The previous test can also have one matching rule in the cached
        // snapshot. Wait for this rule before publishing either copy.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(rules.matching(event("any", customerId).build()))
                        .extracting(match -> match.rule().getRuleId()).containsExactly(ruleId));
    }

    private double events(String result) {
        return meters.counter("auditflow.alerting.events", "result", result).count();
    }

    private static void awaitSent(String eventId) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(alertsFor(eventId)).singleElement().extracting(alert -> alert.get("delivery")).isEqualTo("SENT"));
    }

    @Test
    void oneEventIsOnePageEvenWhenItIsDeliveredTwice() throws Exception {
        save(rule("failures", "acme", "slack").name("Failed login").conditionExpression("action == 'LOGIN_FAILURE'"));
        awaitRule("acme", "failures");
        double before = events("processed");
        AuditEvent event = savedEvent("e1", "acme");

        publish(event);
        awaitSent("e1");
        publish(event);
        await().atMost(Duration.ofSeconds(20)).until(() -> events("processed") == before + 2);
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(1)).until(() -> SLACK.requests().size() == 1);

        assertThat(alertsFor("e1")).singleElement().satisfies(alert -> assertThat(alert)
                .containsEntry("rule_id", "failures").containsEntry("rule_name", "Failed login")
                .containsEntry("notified_channels", "slack").containsEntry("delivery", "SENT").containsEntry("attempts", 1));
        assertThat(SLACK.bodies("/acme")).singleElement().asString()
                .contains("Failed login", "LOGIN_FAILURE",
                        "http://localhost:8080/alerts/" + alertsFor("e1").get(0).get("alert_id"))
                .doesNotContain("jane.doe", "203.0.113.7", "customers_table", "iban");
    }

    @Test
    void deliveryUsesTheSameVisibleTimestampForExplicitAndGeneratedTimes() throws Exception {
        // This reaches the indexed lookup only on real events. A valid rule
        // for the same customer still matches each event and verifies its line.
        save(rule("internal", "acme", "slack").conditionExpression("eventId == 'sample' || #root['arrival' + 'Timestamp']"));
        save(rule("visible", "acme", "slack").conditionExpression("timestamp.nano == 0"));
        awaitRule("acme", "visible");
        for (boolean generated : List.of(true, false)) {
            String id = generated ? "generated" : "explicit";
            var event = save(event(id, "acme").arrivalTimestamp(generated)
                    .timestamp(Instant.parse("2026-07-01T10:15:30.999999999Z")));
            publish(event);
            awaitSent(id);
            assertThat(alertsFor(id)).singleElement().satisfies(row -> assertThat(row)
                    .containsEntry("rule_id", "visible").containsEntry("evidence_sha256", EvidenceJson.digest(event)));
            TestDatabase.timePasses(Duration.ofDays(1));
        }
        assertThat(SLACK.bodies("/acme")).hasSize(2)
                .allSatisfy(body -> assertThat(body).contains("When: 2026-07-01 10:15:31 UTC"));
    }

    @Test
    void overlappingEventIdsOnlyNotifyForEachCustomersExactLine() throws Exception {
        var customers = List.of("acme", "globex");
        double before = events("processed");
        List<AuditEvent> events = new ArrayList<>();
        for (String customer : customers) {
            save(rule("shared-" + customer, customer, "slack"));
            awaitRule(customer, "shared-" + customer);
            AuditEvent canonical = save(event("same", customer).sourceId("source-" + customer)
                    .action("MATCH_" + customer).tags(Map.of("z", "last", "a", "first")));
            events.add(canonical);
            publish(canonical.toBuilder().sourceId("unrelated").build());
            publish(canonical.toBuilder().action("DIFFERENT").build());
        }
        await().atMost(Duration.ofSeconds(20)).until(() -> events("processed") == before + 4);
        assertThat(alertsFor("same")).isEmpty();
        for (AuditEvent canonical : events) {
            publishBytes(canonical.getCustomerId(), new String(EvidenceJson.line(canonical), StandardCharsets.UTF_8));
            publish(canonical);
        }
        await().atMost(Duration.ofSeconds(20)).until(() -> events("processed") == before + 8
                && jdbc().queryForObject("SELECT count(*) FROM alert_history WHERE delivery='SENT'", Integer.class) == 2);
        assertThat(SLACK.requests()).hasSize(1);
        assertThat(GLOBEX.requests()).hasSize(1);
        for (AuditEvent canonical : events) {
            String customer = canonical.getCustomerId();
            var receipt = jdbc().queryForMap("SELECT * FROM alert_history WHERE customer_id=?", customer);
            assertThat(receipt).containsEntry("evidence_key", "customer_id=" + customer + "/same.jsonl")
                    .containsEntry("evidence_sha256", EvidenceJson.digest(canonical))
                    .containsEntry("notified_channels", "slack").containsEntry("attempts", 1);
            FakeServer receiver = customer.equals("acme") ? SLACK : GLOBEX;
            assertThat(receiver.bodies("/" + customer)).singleElement().asString()
                    .contains("MATCH_" + customer, "/alerts/" + receipt.get("alert_id"))
                    .doesNotContain("DIFFERENT", "unrelated", "jane.doe", ".jsonl");
        }
    }

    @Test
    void onlyApprovedDestinationsReceiveTheirOwnCustomersAlerts() throws Exception {
        for (String customer : List.of("acme", "globex", "initech")) {
            save(rule("rule-of-" + customer, customer, "slack"));
            awaitRule(customer, "rule-of-" + customer);
            publish(savedEvent("event-of-" + customer, customer));
        }
        for (String customer : List.of("acme", "globex")) {
            awaitSent("event-of-" + customer);
        }

        await().untilAsserted(() -> assertThat(alertsFor("event-of-initech")).singleElement()
                .satisfies(row -> assertThat(row).containsEntry("delivery", "FAILED").containsEntry("notified_channels", "")));
        assertThat(SLACK.bodies("/acme")).singleElement().asString().contains("rule-of-acme")
                .doesNotContain("globex", "initech");
        assertThat(GLOBEX.bodies("/globex")).singleElement().asString().contains("rule-of-globex")
                .doesNotContain("acme", "initech");
        assertThat(SLACK.bodies("/operator")).isEmpty();
    }

    @Test
    void oneBadRuleDoesNotStopTheOthers() throws Exception {
        jdbc().update("INSERT INTO alert_rules (" + AlertRuleRows.COLUMNS + ") VALUES "
                + "('bad', 'acme', 'Bad', NULL, NULL, NULL, 'action ==', true, 'slack'), "
                + "('unknown', 'acme', 'Unknown', NULL, 'NO_SUCH_TYPE', NULL, NULL, true, 'slack'), "
                + "('fails', 'acme', 'Fails', NULL, NULL, NULL, 'action.substring(50) == \"\"', true, 'slack'), "
                + "('good', 'acme', 'Good', NULL, NULL, NULL, NULL, true, 'slack')");
        awaitRule("acme", "good");

        publish(savedEvent("e1", "acme"));

        awaitSent("e1");
        assertThat(alertsFor("e1").get(0)).containsEntry("rule_id", "good");
    }

    @Test
    void whatCannotBeReadOrRecordedIsDeadLetteredAndTheEventsAroundItAreNot() throws Exception {
        save(rule("everything", "acme", "slack"));
        awaitRule("acme", "everything");
        double droppedBefore = events("dropped");
        double unattributed = meters.counter("auditflow.alerting.unattributed").count();
        // ingestion refuses an id this long, so nothing after it has room for one
        AuditEvent tooLong = event("x".repeat(65), "acme").build();
        String wrongTenant = AuditJson.mapper().writeValueAsString(event("misrouted", "globex").build());
        // What another customer left at the same positions of a topic that had the name before
        jdbc().update("""
                INSERT INTO set_aside_events (consumer, topic, topic_id, partition, record_offset, customer_id, event_id, broker_at)
                SELECT 'alerting', ?, repeat('b', 22), partition, position, 'globex', 'before', now()
                FROM generate_series(0, 5) partition, generate_series(0, 200) position""", ENRICHED);

        publish(savedEvent("first", "acme"));
        publishBytes("acme", "{\"not\": \"an event\"}");
        publish(savedEvent("second", "acme"));
        publish(tooLong);
        publishBytes("acme", wrongTenant);
        publishBytes("acme", null);
        publishBytes("no key", "{\"not\": \"an event\"}");
        publish(savedEvent("third", "acme"));

        await().atMost(Duration.ofSeconds(20)).until(() -> alertsFor("third").size() == 1);
        awaitSent("first");
        assertThat(alertsFor("second")).hasSize(1);
        await().untilAsserted(() -> assertThat(events("dropped")).isEqualTo(droppedBefore + 5));
        assertThat(meters.counter("auditflow.alerting.unattributed").count()).isEqualTo(unattributed + 4);
        assertThat(deadLetters("acme", 1)).containsExactly("{\"replayable\":false}");
        assertThat(deadLetters(null, 4)).containsOnly("{\"replayable\":false}");
        // Only an event that agrees with its key says whose it is. No receipt names an event it cannot prove, or a customer.
        assertThat(jdbc().queryForList("""
                SELECT concat_ws('/', consumer, topic, coalesce(customer_id, '-'), coalesce(event_id, '-'))
                FROM set_aside_events WHERE topic_id = ? ORDER BY customer_id
                """, String.class, enrichedTopicId())).containsExactly("alerting/" + ENRICHED + "/acme/-", "alerting/" + ENRICHED + "/-/-",
                "alerting/" + ENRICHED + "/-/-", "alerting/" + ENRICHED + "/-/-", "alerting/" + ENRICHED + "/-/-");
    }

    @Test
    void theBrokerGivesTheCustomersOfADeadInstanceToAnotherOneInTime() {
        assertThat(consumers.getConfigurationProperties()).containsEntry("session.timeout.ms", 15_000);
    }

    private static String enrichedTopicId() throws Exception {
        try (var admin = Admin.create(new KafkaConnection(KAFKA.getBootstrapServers(), false).adminProperties())) {
            return admin.describeTopics(List.of(ENRICHED)).allTopicNames().get().get(ENRICHED).topicId().toString();
        }
    }

    @Test
    void anUnavailableDatabaseHoldsTheOffsetHoweverLongItTakes() throws Exception {
        save(rule("everything", "globex", "slack"));
        awaitRule("globex", "everything");
        double droppedBefore = events("dropped");
        AuditEvent event = savedEvent("held", "globex");

        jdbc().execute("ALTER ROLE sender NOLOGIN");
        try {
            jdbc().queryForList("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'sender'");
            publish(event);
            // Several times all the retries of an event
            Thread.sleep(40_000);
        } finally {
            jdbc().execute("ALTER ROLE sender LOGIN");
        }

        await().atMost(Duration.ofSeconds(20)).until(() -> alertsFor("held").size() == 1);
        assertThat(events("dropped")).isEqualTo(droppedBefore);
        assertThat(jdbc().queryForObject("SELECT count(*) FROM set_aside_events", Integer.class)).isZero();
    }

    @Test
    void aDatabaseThatIsAwayForAMomentCostsNobodyAnAlert() throws Exception {
        save(rule("everything", "globex", "slack"));
        awaitRule("globex", "everything");
        double droppedBefore = events("dropped");

        whileAlertsCannotBeRecorded(() -> {
            publish(savedEvent("e1", "globex"));
            publish(savedEvent("e2", "globex"));
            Thread.sleep(700);
        });

        awaitSent("e1");
        await().atMost(Duration.ofSeconds(10)).until(() -> alertsFor("e2").size() == 1);
        assertThat(delivery("e2")).isEqualTo("SUPPRESSED");
        assertThat(events("dropped")).isEqualTo(droppedBefore);
    }

    @Test
    void anEventThatStillCannotBeRecordedAfterTheRetriesIsDeadLetteredNotDropped() throws Exception {
        save(rule("everything", "globex", "slack"));
        awaitRule("globex", "everything");
        AuditEvent event = save(event("e1", "globex").query("SELECT doc ?"));

        whileAlertsCannotBeRecorded(() -> {
            publish(event.toBuilder().rawLog("raw-marker").query("SELECT doc #>> '{key,\nsql-marker}'").build());
            assertThat(deadLetters("globex", 1)).containsExactly(
                    AuditJson.mapper().writeValueAsString(event));
        });

        // The replay puts these bytes back where they came from. However often, one person is told once.
        double before = events("processed");
        String letter = deadLetters("globex", 1).get(0);
        publishBytes("globex", letter);
        awaitSent("e1");
        publishBytes("globex", letter);
        await().atMost(Duration.ofSeconds(20)).until(() -> events("processed") == before + 2);
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(1)).until(() -> GLOBEX.requests().size() == 1);
        assertThat(alertsFor("e1")).singleElement().satisfies(alert -> assertThat(alert).containsEntry("attempts", 1));
    }

    /**
     * The probes as ECS and the on-call human will see them: listeners
     * running and both dependencies reachable, so liveness and readiness
     * are UP - and say nothing else, because show-details is never.
     */
    @Test
    void livenessAndReadinessAreUpWhileListenersRunAndDependenciesAnswer() throws Exception {
        mockMvc.perform(get("/actuator/health/liveness"))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"status\":\"UP\"}", true));
        // It can still tell of an outage in the test before
        await().untilAsserted(() -> mockMvc.perform(get("/actuator/health/readiness"))
                .andExpect(status().isOk())
                .andExpect(content().json("{\"status\":\"UP\"}", true)));
    }

    /** Anybody who reaches the port can send these. Here there is nothing to take but the thread of the next probe. */
    @ParameterizedTest
    @CsvSource({"GET, /actuator/health/readiness, application/json", "POST, /actuator, multipart/form-data; boundary=b",
            "POST, /x, multipart/form-data; boundary=b", "PUT, /x, application/x-www-form-urlencoded"})
    void bodiesThatNeverEndDoNotKeepTheNextProbeWaiting(String method, String path, String type) throws Exception {
        List<Socket> open = new ArrayList<>();
        try {
            for (int i = 0; i < 300; i++) {
                Socket socket = new Socket("localhost", port);
                open.add(socket);
                socket.getOutputStream().write((method + " " + path + " HTTP/1.1\r\nHost: localhost\r\n"
                        + "Content-Type: " + type + "\r\nContent-Length: 500\r\n\r\n{").getBytes(StandardCharsets.US_ASCII));
            }
            Thread.sleep(1_000);
            var liveness = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health/liveness"))
                    .timeout(Duration.ofSeconds(3)).build();
            assertThat(HttpClient.newHttpClient().send(liveness, HttpResponse.BodyHandlers.discarding()).statusCode())
                    .isEqualTo(200);
        } finally {
            for (Socket socket : open) {
                socket.close();
            }
        }
    }

    private interface Action {
        void run() throws Exception;
    }

    private static void whileAlertsCannotBeRecorded(Action action) throws Exception {
        jdbc().execute("ALTER TABLE alert_history RENAME TO alert_history_away");
        try {
            action.run();
        } finally {
            jdbc().execute("ALTER TABLE alert_history_away RENAME TO alert_history");
        }
    }

    /** The dead letters with this key, once there are as many as expected. */
    private static List<String> deadLetters(String key, int expected) {
        List<String> found = new ArrayList<>();
        try (Consumer<String, byte[]> consumer = new DefaultKafkaConsumerFactory<>(
                Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers(), "group.id", "reader-" + System.nanoTime(),
                        "auto.offset.reset", "earliest"),
                new StringDeserializer(), new ByteArrayDeserializer()).createConsumer()) {
            consumer.subscribe(List.of(DEAD_LETTERS));
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(200))) {
                    if (Objects.equals(key, record.key())) {
                        found.add(record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8));
                    }
                }
                return found.size() >= expected;
            });
        }
        return found;
    }
}

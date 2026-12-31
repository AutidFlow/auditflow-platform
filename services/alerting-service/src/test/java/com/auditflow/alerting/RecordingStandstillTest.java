package com.auditflow.alerting;

import com.auditflow.alerting.testing.TestDatabase;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.GroupState;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.auditflow.alerting.testing.TestDatabase.jdbc;
import static com.auditflow.alerting.testing.TestDatabase.rule;
import static com.auditflow.alerting.testing.TestDatabase.save;
import static com.auditflow.alerting.testing.TestDatabase.savedEvent;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Two copies as processes of their own. One stands still while it records alerts, with the rules locked. */
@Testcontainers(disabledWithoutDocker = true)
class RecordingStandstillTest {

    private static final String ENRICHED = "audit-events-enriched";

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1");

    @Test
    void aCopyThatStandsStillWhileItRecordsHoldsNobodyUpForLong() throws Exception {
        TestDatabase.empty();
        for (String customer : List.of("still", "neighbour", "other")) {
            save(rule("rule-" + customer, customer, "slack"));
        }
        jdbc().execute("""
                CREATE FUNCTION wait_while_recording() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
                BEGIN
                    PERFORM pg_sleep(3);
                    RETURN NEW;
                END $$;
                CREATE TRIGGER wait_while_recording AFTER INSERT ON alert_history FOR EACH ROW
                    WHEN (NEW.event_id = 'first') EXECUTE FUNCTION wait_while_recording()
                """);
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(KafkaConnection.topic(ENRICHED, 2, Duration.ofDays(1)))).all().get();
        }
        Map<String, Process> copies = new HashMap<>();
        try {
            copies.put("copy-1", start("copy-1"));
            copies.put("copy-2", start("copy-2"));
            await().ignoreExceptionsInstanceOf(ExecutionException.class).atMost(Duration.ofSeconds(90)).until(RecordingStandstillTest::shared);

            publish(0, savedEvent("first", "still"));
            String frozen = await().atMost(Duration.ofSeconds(30)).until(() -> jdbc().queryForList(
                    "SELECT application_name FROM pg_stat_activity WHERE wait_event = 'PgSleep'", String.class),
                    sessions -> sessions.size() == 1).get(0);
            signal(copies.get(frozen), "STOP");
            Instant stopped = Instant.now();
            await().atMost(Duration.ofSeconds(10)).until(() -> jdbc().queryForObject("""
                    SELECT count(*) FROM pg_stat_activity WHERE application_name = ? AND state = 'idle in transaction'
                    """, Integer.class, frozen) > 0);
            CompletableFuture<Duration> change = CompletableFuture.supplyAsync(() -> {
                jdbc().update("UPDATE alert_rules SET name = 'Another name' WHERE rule_id = 'rule-still'");
                return Duration.between(stopped, Instant.now());
            });
            publish(0, savedEvent("second", "still"));
            publish(0, savedEvent("beside", "neighbour"));
            publish(1, savedEvent("apart", "other"));

            await().atMost(Duration.ofSeconds(60)).until(() -> recorded("first", "second", "beside", "apart") == 4);
            Duration waited = Duration.between(stopped, Instant.now());
            System.out.println("All alerts were recorded " + waited.toMillis() + " ms after a copy stood still");
            assertThat(waited).isLessThan(Duration.ofSeconds(30));
            assertThat(change.get(10, TimeUnit.SECONDS)).as("until somebody could change the rule").isLessThan(Duration.ofSeconds(20));

            signal(copies.get(frozen), "CONT");
            await().ignoreExceptionsInstanceOf(ExecutionException.class).atMost(Duration.ofSeconds(60)).until(RecordingStandstillTest::shared);
            publish(0, savedEvent("later-0", "still"));
            publish(1, savedEvent("later-1", "other"));
            await().atMost(Duration.ofSeconds(30)).until(() -> recorded("later-0", "later-1") == 2);
            assertThat(recorded("first", "second", "beside", "apart")).as("each of them once").isEqualTo(4);
            assertThat(jdbc().queryForObject("SELECT count(*) FROM set_aside_events", Integer.class)).isZero();
        } finally {
            copies.values().forEach(Process::destroyForcibly);
            for (Process copy : copies.values()) {
                copy.waitFor();
            }
            jdbc().execute("DROP FUNCTION wait_while_recording() CASCADE");
        }
    }

    private static int recorded(String... events) {
        return jdbc().queryForObject("SELECT count(*) FROM alert_history WHERE event_id = ANY (string_to_array(?, ','))",
                Integer.class, String.join(",", events));
    }

    private static Process start(String name) throws Exception {
        String classes = Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                .filter(entry -> !entry.endsWith("test-classes")).collect(Collectors.joining(File.pathSeparator));
        // A file, because the class path can be longer than a command may be
        Path arguments = Files.createTempFile(name, ".args");
        Files.writeString(arguments, "-Xmx160m -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -cp \"" + classes.replace("\\", "\\\\") + "\"");
        return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "@" + arguments,
                AlertingServiceApplication.class.getName(), "--server.port=0",
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.datasource.url=" + TestDatabase.container().getJdbcUrl(), "--spring.datasource.username=sender",
                "--spring.datasource.password=local-fixture", "--spring.datasource.hikari.maximum-pool-size=5",
                "--spring.datasource.hikari.data-source-properties.ApplicationName=" + name,
                "--logging.level.org.apache.kafka=warn")
                .redirectErrorStream(true).redirectOutput(Files.createTempFile(name, ".log").toFile()).start();
    }

    private static boolean shared() throws Exception {
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            var group = admin.describeConsumerGroups(List.of("alerting-service")).all().get().get("alerting-service");
            return group.groupState() == GroupState.STABLE && group.members().size() == 2
                    && group.members().stream().allMatch(member -> member.assignment().topicPartitions().size() == 1);
        }
    }

    private static void publish(int partition, AuditEvent event) throws Exception {
        var producers = new KafkaConnection(KAFKA.getBootstrapServers(), false).<AuditEvent>producer(Duration.ofSeconds(10));
        try {
            new KafkaTemplate<>(producers).send(ENRICHED, partition, event.getCustomerId(), event).get(10, TimeUnit.SECONDS);
        } finally {
            producers.reset();
        }
    }

    private static void signal(Process process, String signal) throws Exception {
        assertThat(new ProcessBuilder("kill", "-" + signal, Long.toString(process.pid())).start().waitFor()).isZero();
    }
}

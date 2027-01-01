package com.auditflow.ingestion;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.Map;
import java.util.stream.IntStream;

import static com.auditflow.ingestion.TestEvents.event;
import static com.auditflow.ingestion.TestEvents.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers(disabledWithoutDocker = true)
@DirtiesContext
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.profiles.active=local",
        "audit.ingestion.tokens=load-01=first,load-02=second",
        "audit.ingestion.backlog.enabled=true",
        "audit.ingestion.backlog.max-per-partition=500"
})
class IngestionBacklogTest {
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1")
            .withEnv("CLUSTER_ID", "QXVkaXRGbG93RGVtb1YwMQ");

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Test
    void onlyTheBusyPartitionPausesAndItResumesAfterCommit(@LocalServerPort int port) {
        String path = "/api/v1/events";
        var first = new HttpSource(port, "first");
        var second = new HttpSource(port, "second");
        String payload = json(event("shared-id", "load-01"));
        String other = json(event("shared-id", "load-02"));
        String batch = json(IntStream.range(0, 500).mapToObj(i -> event("initial-" + i, "load-01")).toList());
        await().atMost(Duration.ofSeconds(15)).until(() -> first.post(path + "/batch", batch).statusCode() == 200);

        var paused = first.post(path, payload);
        assertThat(paused.statusCode()).isEqualTo(429);
        assertThat(paused.headers().firstValue("Retry-After")).contains("1");
        assertThat(paused.body()).doesNotContain("load-", "partition", "enrichment");
        assertThat(first.post(path, other).statusCode()).isEqualTo(403);
        assertThat(second.post(path, other).statusCode()).isEqualTo(202);

        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "enrichment-service",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
                new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.partitionsFor("audit-events").stream()
                    .map(info -> new TopicPartition(info.topic(), info.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var ends = consumer.endOffsets(partitions);
            assertThat(ends.values().stream().mapToLong(Long::longValue).sum()).isEqualTo(501);
            assertThat(ends.values().stream().filter(n -> n > 0)).hasSize(2);
            await().until(() -> {
                consumer.poll(Duration.ofMillis(100));
                return partitions.stream().allMatch(p -> consumer.position(p) == ends.get(p));
            });
            assertThat(first.post(path, payload).statusCode()).isEqualTo(429);
            consumer.commitSync();
            await().until(() -> first.post(path, payload).statusCode() == 202);
        }
    }
}

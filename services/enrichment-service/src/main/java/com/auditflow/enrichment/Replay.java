package com.auditflow.enrichment;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.EventPrivacy;
import com.auditflow.common.model.Identifiers;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.springframework.boot.logging.LogLevel;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Puts one customer's set-aside events back on the topic that enrichment, or
 * alerting, reads. A one-shot job with no Spring application, HTTP listener or
 * event workers.
 *
 * <p>It republishes the dead letter's own bytes under the customer's key, so
 * the event has the same digest as before. Storage takes one that it already
 * has for a replay, and alerting has one alert per rule and event. Running it
 * again is safe.
 *
 * <p>What it cannot attribute to the customer beyond doubt it refuses. It
 * counts only letters under this customer's key and says nothing of others.
 */
public final class Replay {

    private static final String USAGE = "Usage: --customer=<id> [--consumer=enrichment|alerting] [--execute]";
    /** What each consumer reads. Its dead letters are in the topic with .DLT behind the name. */
    private static final Map<String, String> TOPICS = Map.of("enrichment", "audit-events", "alerting", "audit-events-enriched");
    private static final Duration PATIENCE = Duration.ofSeconds(30);

    private Replay() {
    }

    public static void main(String[] args) {
        // Without an application nobody has configured logging, and Kafka's clients say a lot at DEBUG
        LoggingSystem.get(Replay.class.getClassLoader()).setLogLevel(LoggingSystem.ROOT_LOGGER_NAME, LogLevel.WARN);
        System.out.println(run(args, System.getenv()));
    }

    static String run(String[] args, Map<String, String> environment) {
        String customer = null;
        String consumer = null;
        boolean execute = false;
        for (String arg : args) {
            if (arg.equals("--execute")) {
                execute = true;
            } else if (customer == null && arg.startsWith("--customer=")) {
                customer = arg.substring("--customer=".length());
            } else if (consumer == null && arg.startsWith("--consumer=")) {
                consumer = arg.substring("--consumer=".length());
            } else {
                throw new IllegalArgumentException(USAGE);
            }
        }
        String topic = TOPICS.get(consumer == null ? "enrichment" : consumer);
        if (!Identifiers.isValid(customer) || topic == null) {
            throw new IllegalArgumentException(USAGE);
        }
        String brokers = environment.get("KAFKA_BOOTSTRAP_SERVERS");
        if (brokers == null || brokers.isBlank()) {
            throw new IllegalArgumentException("Missing KAFKA_BOOTSTRAP_SERVERS");
        }
        boolean aws = List.of(environment.getOrDefault("SPRING_PROFILES_ACTIVE", "").split(",")).contains("aws");
        return replay(new KafkaConnection(brokers, aws), topic, customer, execute);
    }

    private static String replay(KafkaConnection kafka, String topic, String customer, boolean execute) {
        var producers = kafka.evidenceProducer(PATIENCE);
        try (Consumer<String, byte[]> letters = kafka.reader(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))) {
            List<TopicPartition> partitions = letters.partitionsFor(topic + ".DLT").stream()
                    .map(info -> new TopicPartition(info.topic(), info.partition())).toList();
            letters.assign(partitions);
            letters.seekToBeginning(partitions);
            // Fixed now: what fails again must not come round in the same run
            Map<TopicPartition, Long> end = letters.endOffsets(partitions);
            KafkaTemplate<String, byte[]> target = new KafkaTemplate<>(producers);
            Set<String> seen = new HashSet<>();
            int refused = 0;
            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (end.entrySet().stream().anyMatch(entry -> letters.position(entry.getKey()) < entry.getValue())) {
                List<byte[]> events = new ArrayList<>();
                var polled = letters.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, byte[]> letter : polled) {
                    if (!customer.equals(letter.key())
                            || letter.offset() >= end.get(new TopicPartition(letter.topic(), letter.partition()))) {
                        continue;
                    }
                    if (!isReplayable(letter, topic, customer)) {
                        refused++;
                    } else if (seen.add(EvidenceJson.sha256(letter.value()))) {
                        events.add(letter.value());
                    }
                }
                if (execute) {
                    publish(target, topic, customer, events);
                }
                if (!polled.isEmpty()) {
                    deadline = System.nanoTime() + PATIENCE.toNanos();
                } else if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("The dead-letter topic does not answer. Run the same command again");
                }
            }
            return execute ? "republished=" + seen.size() + " refused=" + refused
                    : "Dry run: replayable=" + seen.size() + " refused=" + refused + ". Add --execute to republish.";
        } finally {
            producers.reset();
        }
    }

    private static void publish(KafkaTemplate<String, byte[]> target, String topic, String customer, List<byte[]> events) {
        // All of a customer's events go to one partition, in this order
        var sends = events.stream().map(event -> target.send(new ProducerRecord<>(topic, customer, event)))
                .toArray(CompletableFuture[]::new);
        try {
            CompletableFuture.allOf(sends).get(PATIENCE.toSeconds() + 5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted. Run the same command again");
        } catch (Exception e) {
            throw new IllegalStateException("Not every event was acknowledged. Run the same command again");
        }
    }

    /** Exactly what AuditDeadLetters writes for an event of this customer that came from this topic. */
    private static boolean isReplayable(ConsumerRecord<String, byte[]> letter, String topic, String customer) {
        Header[] headers = letter.headers().toArray();
        if (headers.length != 3
                || !isHeader(headers[0], "kafka_dlt-original-topic", topic.getBytes(StandardCharsets.UTF_8))
                || !isHeader(headers[1], "kafka_dlt-original-partition",
                        ByteBuffer.allocate(4).putInt(letter.partition()).array())
                || !headers[2].key().equals("kafka_dlt-original-offset")
                || headers[2].value() == null || headers[2].value().length != 8 || letter.value() == null) {
            return false;
        }
        AuditEvent event;
        try {
            event = AuditJson.mapper().readValue(letter.value(), AuditEvent.class);
        } catch (RuntimeException unreadable) {
            return false;
        }
        return event != null && customer.equals(event.getCustomerId()) && Identifiers.isValid(event.getEventId())
                && (event.getSourceId() == null || Identifiers.isValid(event.getSourceId()))
                // The same instance when there was nothing left to remove
                && EventPrivacy.minimize(event) == event;
    }

    private static boolean isHeader(Header header, String key, byte[] value) {
        return header.key().equals(key) && Arrays.equals(header.value(), value);
    }
}

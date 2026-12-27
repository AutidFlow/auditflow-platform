package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * The raw topic as the broker has it now. A topic that is deleted and created
 * again has the same name and the same offsets, but never the same ID.
 */
@Component
class RawTopic {

    private static final long TIMEOUT_SECONDS = 5;

    /** @param offsets the end of each partition */
    record Ends(String topicId, Map<Integer, Long> offsets) {
    }

    private final KafkaConnection kafka;
    private final String name;
    private Admin admin;

    RawTopic(KafkaConnection kafka, @Value("${audit.ingestion.topic}") String name) {
        this.kafka = kafka;
        this.name = name;
    }

    String name() {
        return name;
    }

    /** Asks the broker. Every record that was read before belongs to this topic if storage knows this ID. */
    String id() {
        return id(describe());
    }

    Ends ends() {
        TopicDescription topic = describe();
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        topic.partitions().forEach(partition -> latest.put(new TopicPartition(name, partition.partition()), OffsetSpec.latest()));
        Map<Integer, Long> ends = new HashMap<>();
        await(admin().listOffsets(latest).all()).forEach((partition, end) -> ends.put(partition.partition(), end.offset()));
        return new Ends(id(topic), ends);
    }

    private TopicDescription describe() {
        return await(admin().describeTopics(List.of(name)).allTopicNames()).get(name);
    }

    private static String id(TopicDescription topic) {
        if (topic.topicId().equals(Uuid.ZERO_UUID)) {
            throw new KafkaRetries.Held("The broker gives topics no ID");
        }
        return topic.topicId().toString();
    }

    private <T> T await(Future<T> answer) {
        try {
            return answer.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while asking for the topic", e);
        } catch (Exception e) {
            close();
            throw new IllegalStateException("State of the topic unknown", e);
        }
    }

    private synchronized Admin admin() {
        if (admin == null) {
            admin = Admin.create(kafka.adminProperties());
        }
        return admin;
    }

    /** Left alone without a broker, an admin client spins. The next question starts with a new one. */
    @PreDestroy
    synchronized void close() {
        if (admin != null) {
            admin.close(Duration.ZERO);
            admin = null;
        }
    }
}

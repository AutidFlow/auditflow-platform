package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.common.kafka.TopicAdmin;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/** The raw topic as the broker has it now. Without an answer, or without an ID, nothing goes on. */
@Component
class RawTopic {

    /** @param offsets the end of each partition */
    record Ends(String topicId, Map<Integer, Long> offsets) {
    }

    private final TopicAdmin broker;
    private final String name;

    RawTopic(KafkaConnection kafka, @Value("${audit.ingestion.topic}") String name) {
        this.broker = new TopicAdmin(kafka, Duration.ofSeconds(5));
        this.name = name;
    }

    String name() {
        return name;
    }

    /** Asks the broker. Every record that was read before belongs to this topic if storage knows this ID. */
    String id() {
        return id(broker.describe(name));
    }

    Ends ends() {
        TopicDescription topic = broker.describe(name);
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        topic.partitions().forEach(partition -> latest.put(new TopicPartition(name, partition.partition()), OffsetSpec.latest()));
        Map<Integer, Long> ends = new HashMap<>();
        broker.ask(client -> client.listOffsets(latest).all())
                .forEach((partition, end) -> ends.put(partition.partition(), end.offset()));
        return new Ends(id(topic), ends);
    }

    private static String id(TopicDescription topic) {
        String id = TopicAdmin.id(topic);
        if (id == null) {
            throw new KafkaRetries.Held("The broker gives topics no ID");
        }
        return id;
    }

    @PreDestroy
    void close() {
        broker.close();
    }
}

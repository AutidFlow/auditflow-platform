package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.common.kafka.TopicAdmin;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.LogTruncationException;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The raw topic as the broker has it now. Without an answer, or without an ID, nothing goes on. */
@Component
class RawTopic {

    private static final Duration ANSWER = Duration.ofSeconds(5);

    /** @param offsets the end of each partition */
    record Ends(String topicId, Map<Integer, Long> offsets) {
    }

    /**
     * How far storage holds a partition.
     *
     * @param next      the first offset that is not stored
     * @param epoch     leader epoch of the record before it, or null if nobody kept it
     * @param timestamp of the same record, or null
     */
    record Position(long next, Integer epoch, Long timestamp) {
    }

    private final KafkaConnection kafka;
    private final TopicAdmin broker;
    private final String name;
    private Consumer<String, byte[]> reader;

    RawTopic(KafkaConnection kafka, @Value("${audit.ingestion.topic}") String name) {
        this.kafka = kafka;
        this.broker = new TopicAdmin(kafka, ANSWER);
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
        return new Ends(id(topic), ends(topic.partitions().stream().map(TopicPartitionInfo::partition).toList()));
    }

    Map<Integer, Long> ends(Collection<Integer> partitions) {
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        partitions.forEach(partition -> latest.put(new TopicPartition(name, partition), OffsetSpec.latest()));
        Map<Integer, Long> ends = new HashMap<>();
        broker.ask(client -> client.listOffsets(latest).all())
                .forEach((partition, end) -> ends.put(partition.partition(), end.offset()));
        return ends;
    }

    /**
     * A broker can lose a log and keep the topic with its ID. The new log may be longer
     * by the time anybody looks, so its end proves nothing. The last stored record does:
     * another one at its offset has another time. If it has expired, its leader epoch is
     * left. The broker knows where each one ended, but a lone broker that restarts goes
     * on in the same one, so the epoch cannot replace the record.
     *
     * @param end asked for after the position was read
     * @return null if the log is the one that was stored, or else where it begins
     */
    synchronized Long breaksAt(int partition, Position held, long end) {
        if (held.next() == 0) {
            return null;
        }
        try {
            return compare(new TopicPartition(name, partition), held, end);
        } catch (KafkaException e) {
            close(reader);
            reader = null;
            throw e;
        }
    }

    private Long compare(TopicPartition partition, Position held, long end) {
        if (reader == null) {
            // One record is enough. The broker sends the whole batch that has it, but no more
            reader = kafka.reader(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none", ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1,
                    ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 1, ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1));
        }
        reader.assign(List.of(partition));
        boolean same = end >= held.next();
        if (same && held.timestamp() != null) {
            try {
                ConsumerRecord<?, ?> last = read(partition, held.next() - 1);
                if (last.timestamp() == held.timestamp()
                        && (held.epoch() == null || last.leaderEpoch().filter(epoch -> !epoch.equals(held.epoch())).isEmpty())) {
                    return null;
                }
                same = false;
            } catch (OffsetOutOfRangeException e) {
                // Expired
            }
        }
        long start = reader.beginningOffsets(List.of(partition), ANSWER).get(partition);
        if (start > held.next()) {
            throw new KafkaRetries.Held("What followed on the stored records has expired");
        }
        if (same && held.epoch() != null) {
            reader.seek(partition, new OffsetAndMetadata(held.next(), Optional.of(held.epoch()), ""));
            try {
                reader.position(partition, ANSWER);
            } catch (LogTruncationException e) {
                same = false;
            }
        }
        return same ? null : start;
    }

    private ConsumerRecord<?, ?> read(TopicPartition partition, long offset) {
        reader.seek(partition, offset);
        long deadline = System.nanoTime() + ANSWER.toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<?, ?> record : reader.poll(Duration.ofMillis(200))) {
                return record;
            }
        }
        throw new KafkaRetries.Held("The broker did not send the last stored record");
    }

    private static String id(TopicDescription topic) {
        String id = TopicAdmin.id(topic);
        if (id == null) {
            throw new KafkaRetries.Held("The broker gives topics no ID");
        }
        return id;
    }

    @PreDestroy
    synchronized void close() {
        broker.close();
        close(reader);
        reader = null;
    }

    private static void close(Consumer<?, ?> reader) {
        if (reader != null) {
            reader.close(CloseOptions.timeout(Duration.ZERO));
        }
    }
}

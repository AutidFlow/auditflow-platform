package com.auditflow.ingestion.intake;

import com.auditflow.common.kafka.KafkaConnection;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Admission feedback from enrichment's committed offsets. No broker round trip
 * on the HTTP path. A late partition slows only sources that would add to it.
 * The producer still chooses the partition and must acknowledge every record.
 */
@Component
@EnableScheduling
@ConditionalOnProperty(name = "audit.ingestion.backlog.enabled", havingValue = "true")
final class KafkaBacklog {
    private static final Logger log = LoggerFactory.getLogger(KafkaBacklog.class);

    private final Admin admin;
    private final String topic;
    private final String group;
    private final PartitionBudget budget;
    private long peak;
    private long lastLog;
    private boolean failed;

    KafkaBacklog(KafkaConnection connection, @Value("${audit.ingestion.topic}") String topic,
                 @Value("${audit.ingestion.backlog.group:enrichment-service}") String group,
                 @Value("${audit.ingestion.max-in-flight:150}") int inFlight,
                 @Value("${audit.ingestion.backlog.max-per-partition:8000}") long limit) {
        if (limit < EventIntake.MAX_BATCH_EVENTS || group.isBlank()) {
            throw new IllegalArgumentException("Backlog requires a group and room for a full event batch");
        }
        this.topic = topic;
        this.group = group;
        this.budget = new PartitionBudget(limit, Duration.ofSeconds(2), inFlight);
        this.admin = Admin.create(connection.adminProperties());
    }

    boolean reserve(Map<String, Long> counts, int permits) {
        return budget.reserve(counts, permits);
    }

    void finished(Map<String, Long> counts) {
        budget.finished(counts);
    }

    static long outstanding(long start, long end, OffsetAndMetadata committed) {
        // Match auto.offset.reset=earliest when a group is new or retention
        // has overtaken its last commit. Expired offsets cannot be consumed.
        long next = committed == null ? start : committed.offset();
        if (next < start || next > end) next = start;
        return Math.max(0, end - next);
    }

    @Scheduled(fixedDelayString = "${audit.ingestion.backlog.sample-ms:250}")
    void sample() {
        try {
            var description = admin.describeTopics(List.of(topic)).allTopicNames().get(2, TimeUnit.SECONDS).get(topic);
            var requests = new HashMap<TopicPartition, OffsetSpec>();
            for (var p : description.partitions()) {
                requests.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest());
            }
            budget.beginSample();
            var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata();
            var earliest = new HashMap<TopicPartition, OffsetSpec>();
            requests.keySet().forEach(p -> earliest.put(p, OffsetSpec.earliest()));
            var beginnings = admin.listOffsets(earliest).all();
            var committed = offsets.get(2, TimeUnit.SECONDS);
            // Read the end *after* commits. Otherwise a fast consumer can
            // overtake the snapshot and look like an offset reset to start.
            var latest = admin.listOffsets(requests).all();
            var starts = beginnings.get(2, TimeUnit.SECONDS);
            var ends = latest.get(2, TimeUnit.SECONDS);
            long[] lag = new long[requests.size()];
            for (var partition : requests.keySet()) {
                lag[partition.partition()] = outstanding(starts.get(partition).offset(),
                        ends.get(partition).offset(), committed.get(partition));
            }
            long now = System.nanoTime();
            budget.update(lag, now);
            failed = false;
            long total = Arrays.stream(lag).sum();
            if (total > peak || (total > 0 && now - lastLog >= Duration.ofSeconds(10).toNanos())) {
                peak = Math.max(peak, total);
                log.info("Enrichment backlog total={} largest={} peakTotal={}", total, Arrays.stream(lag).max().orElse(0), peak);
                lastLog = now;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            if (!failed) log.warn("Enrichment backlog unavailable. Intake pauses after 10s without a fresh sample. Check topic and consumer group access.");
            failed = true;
        }
    }

    @PreDestroy
    void close() {
        admin.close(Duration.ofSeconds(2));
    }
}

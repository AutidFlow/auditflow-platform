package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaRetries;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * How far this database holds the raw topic, per partition: everything below
 * the stored offset is either stored or set aside.
 *
 * <p>The broker has a committed offset of its own. It can be ahead, when the
 * database was restored from a backup, and then the events in between are
 * missing here while the consumer would never read them again. So before
 * each batch, and every few seconds without one, the position is compared
 * with what storage says. Storage wins. That covers a new assignment and a
 * database that was replaced under a running consumer alike. No
 * position proves nothing either, whatever the broker says: the backup may
 * be older than this table. Then everything that is retained is read again.
 *
 * <p>Nothing writes to the raw topic in transactions and nothing
 * compacts it, so its offsets have no holes: a record further on than
 * storage expects means that some are missing.
 */
@Component
class ProcessingProgress implements KafkaConsumerAdapter.Progress {

    private static final Logger log = LoggerFactory.getLogger(ProcessingProgress.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final String topic;

    ProcessingProgress(JdbcTemplate jdbc, @Value("${audit.ingestion.topic}") String topic) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        this.topic = topic;
    }

    /** @return next offset per partition */
    Map<Integer, Long> stored() {
        Map<Integer, Long> stored = new TreeMap<>();
        jdbc.query("SELECT partition, next_offset FROM processing_progress WHERE topic = ?",
                row -> { stored.put(row.getInt(1), row.getLong(2)); }, topic);
        return stored;
    }

    @Override
    public boolean continues(List<? extends ConsumerRecord<?, ?>> records, Consumer<?, ?> consumer) {
        Map<TopicPartition, Long> next = next(records, consumer);
        if (next.isEmpty()) {
            return true;
        }
        Map<Integer, Long> stored = stored();
        Map<TopicPartition, Long> back = new HashMap<>();
        next.forEach((partition, position) -> {
            // Zero moves nothing, but creates a missing row and returns it
            long held = stored.containsKey(partition.partition())
                    ? stored.get(partition.partition()) : record(partition.partition(), 0);
            if (held < position) {
                back.put(partition, goBack(partition, position, held, consumer));
            } else if (held > position && held > consumer.endOffsets(List.of(partition)).get(partition)) {
                // Another topic under the same name, or a broker that lost records. Nobody
                // can tell which of the events in storage this offset stands for.
                log.error("Storage is at {}, beyond the end of {}. Nothing is processed or confirmed", held, partition);
                throw new KafkaRetries.Held("Storage is beyond the end of the topic");
            }
        });
        if (back.isEmpty()) {
            return true;
        }
        // Skip the batch as a whole. The other partitions only read theirs again.
        next.forEach((partition, position) -> consumer.seek(partition, back.getOrDefault(partition, position)));
        return false;
    }

    /** @return the first offset after what is stored that can still be read */
    private long goBack(TopicPartition partition, long position, long held, Consumer<?, ?> consumer) {
        long earliest = consumer.beginningOffsets(List.of(partition)).get(partition);
        if (held >= earliest) {
            log.warn("Storage holds {} up to {}, the consumer was at {}. Going back", partition, held, position);
            return held;
        }
        // The first record that is left. What is gone came before it.
        OffsetAndTimestamp first = consumer.offsetsForTimes(Map.of(partition, 0L)).get(partition);
        transaction.executeWithoutResult(status -> {
            jdbc.queryForList("SELECT record_processing_interruption(least(?, clock_timestamp()), 'RECORDS_EXPIRED')",
                    first == null ? null : new Timestamp(first.timestamp()));
            record(partition.partition(), earliest);
        });
        log.error("Records {} to {} of {} expired before they were stored", held, earliest - 1, partition);
        return earliest;
    }

    @EventListener
    void onIdle(ListenerContainerIdleEvent idle) {
        try {
            continues(List.of(), idle.getConsumer());
        } catch (RuntimeException e) {
            // Tried again at the next one, and before any record is processed
            log.error("Position not verified: {}", KafkaRetries.cause(e));
        }
    }

    @Override
    public void passed(List<? extends ConsumerRecord<?, ?>> records) {
        // Sorted, so that two consumers that overlap in a rebalance lock in the same order
        Map<Integer, Long> first = new TreeMap<>();
        Map<Integer, Long> next = new HashMap<>();
        for (ConsumerRecord<?, ?> record : records) {
            first.putIfAbsent(record.partition(), record.offset());
            next.put(record.partition(), record.offset() + 1);
        }
        transaction.executeWithoutResult(status -> first.forEach((partition, offset) -> {
            // Zero moves nothing, but locks the row and returns it
            if (record(partition, 0) < offset) {
                throw new KafkaRetries.Held("Storage went back while a batch was processed");
            }
            record(partition, next.get(partition));
        }));
    }

    private static Map<TopicPartition, Long> next(List<? extends ConsumerRecord<?, ?>> records, Consumer<?, ?> consumer) {
        Map<TopicPartition, Long> next = new HashMap<>();
        records.forEach(record -> next.putIfAbsent(new TopicPartition(record.topic(), record.partition()), record.offset()));
        consumer.assignment().forEach(partition -> next.computeIfAbsent(partition, consumer::position));
        return next;
    }

    private long record(int partition, long next) {
        return jdbc.queryForObject("SELECT record_processing_progress(?, ?, ?)", Long.class, topic, partition, next);
    }
}

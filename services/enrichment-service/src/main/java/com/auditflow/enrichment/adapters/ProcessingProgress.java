package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.enrichment.adapters.RawTopic.Position;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
 * <p>An offset means something only in one topic. Another one under the same
 * name has the same offsets for other events, so with every batch the broker
 * is asked for the ID. If it is not the one storage was filled from, nothing
 * is processed until the owner has called {@code accept_replaced_topic}.
 *
 * <p>The same topic can lose its log, and then it too gives the offsets to
 * other events. So the last stored record's time and leader epoch are kept
 * with the position and compared with the broker's log. If they differ,
 * the database remembers it, and nothing is processed until the owner has
 * called {@code accept_lost_log}. A report counts an accepted event as
 * stored only if the log was found intact after that.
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
    private final RawTopic topic;
    private final Counter replaced;
    private final Counter lost;
    /** The ID of the topic that this consumer thread's batch was read from. */
    private final ThreadLocal<String> followed = new ThreadLocal<>();

    ProcessingProgress(JdbcTemplate jdbc, RawTopic topic, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        this.topic = topic;
        this.replaced = Counter.builder("auditflow.enrichment.topic.replaced")
                .description("Times that work was refused because the raw topic is not the one storage was filled from")
                .register(registry);
        this.lost = Counter.builder("auditflow.enrichment.log.lost")
                .description("Times that work was refused because the raw topic lost records that storage was filled from")
                .register(registry);
    }

    /**
     * @param topicId of the topic that has the name now
     * @return position per partition, without those that no topic was recorded for
     */
    Map<Integer, Position> stored(String topicId) {
        Map<Integer, Position> stored = new TreeMap<>();
        jdbc.query("SELECT partition, next_offset, topic_id, broken_at, leader_epoch, last_timestamp FROM processing_progress"
                        + " WHERE topic = ? AND topic_id IS NOT NULL",
                row -> {
                    if (!topicId.equals(row.getString(3))) {
                        replaced.increment();
                        log.error("{} was replaced: its ID is {}, storage was filled from {}. Nothing is processed or confirmed",
                                topic.name(), topicId, row.getString(3));
                        throw new KafkaRetries.Held("The topic was replaced");
                    }
                    if (row.getObject(4) != null) {
                        throw lost(row.getInt(1));
                    }
                    stored.put(row.getInt(1), new Position(row.getLong(2),
                            row.getObject(5, Integer.class), row.getObject(6, Long.class)));
                }, topic.name());
        return stored;
    }

    /** What this thread passes from now on is from this topic. */
    Map<Integer, Position> follow(String topicId) {
        followed.remove();
        Map<Integer, Position> stored = stored(topicId);
        followed.set(topicId);
        return stored;
    }

    /** @return the ID of the topic that this thread's batch is from */
    String followed() {
        String topicId = followed.get();
        if (topicId == null) {
            throw new KafkaRetries.Held("The topic was not verified");
        }
        return topicId;
    }

    @Override
    public boolean continues(List<? extends ConsumerRecord<?, ?>> records, Consumer<?, ?> consumer) {
        Map<TopicPartition, Long> next = next(records, consumer);
        if (next.isEmpty()) {
            return true;
        }
        Map<Integer, Position> stored = follow(topic.id());
        Map<Integer, Position> claimed = new TreeMap<>();
        Map<TopicPartition, Long> back = new HashMap<>();
        next.forEach((partition, position) -> {
            // Zero moves nothing, but creates a missing row and returns it
            Position held = stored.containsKey(partition.partition())
                    ? stored.get(partition.partition()) : new Position(record(partition.partition(), 0, null), null, null);
            if (held.next() < position) {
                back.put(partition, goBack(partition, position, held.next(), consumer));
            } else if (records.isEmpty() || records.stream().anyMatch(record -> record.partition() == partition.partition())) {
                claimed.put(partition.partition(), held);
            }
        });
        if (back.isEmpty()) {
            requireIntact(followed(), claimed, topic.ends(claimed.keySet()), null);
            return true;
        }
        // Skip the batch as a whole. The other partitions only read theirs again.
        next.forEach((partition, position) -> consumer.seek(partition, back.getOrDefault(partition, position)));
        return false;
    }

    /**
     * Compares every position with the broker and records which hold.
     *
     * @param now the database's clock, read before this
     * @return the ends of the topic, asked for after that
     */
    RawTopic.Ends verify(Timestamp now) {
        String topicId = topic.id();
        // Before the ends, or a position that moves on in between looks as if it were beyond them
        Map<Integer, Position> stored = stored(topicId);
        RawTopic.Ends ends = topic.ends();
        if (!topicId.equals(ends.topicId())) {
            throw new KafkaRetries.Held("The topic was replaced meanwhile");
        }
        requireIntact(topicId, stored, ends.offsets(), now);
        return ends;
    }

    /** One loss often hits several partitions. The owner accepts all of them at once, so look at each. */
    private void requireIntact(String topicId, Map<Integer, Position> stored, Map<Integer, Long> ends, Timestamp verified) {
        RuntimeException failure = null;
        for (Map.Entry<Integer, Position> entry : stored.entrySet()) {
            int partition = entry.getKey();
            Position held = entry.getValue();
            try {
                Long breaksAt = topic.breaksAt(partition, held, ends.get(partition));
                if (breaksAt != null || verified != null) {
                    jdbc.queryForList("SELECT record_position_check(?, ?, ?, ?, coalesce(?::timestamptz, clock_timestamp()), ?::bigint)",
                            topic.name(), topicId, partition, held.next(), verified, breaksAt);
                }
                if (breaksAt != null) {
                    log.error("Storage holds {}-{} up to {}. The broker has another log, from {} to {}",
                            topic.name(), partition, held.next(), breaksAt, ends.get(partition));
                    failure = lost(partition);
                }
            } catch (RuntimeException e) {
                failure = failure == null ? e : failure;
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private KafkaRetries.Held lost(int partition) {
        lost.increment();
        log.error("{}-{} lost its log. Nothing is processed or confirmed", topic.name(), partition);
        return new KafkaRetries.Held("The topic lost its log");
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
        long next = jdbc.queryForObject("SELECT record_expired_records(?, ?, ?, ?, least(?, clock_timestamp()))", Long.class,
                topic.name(), followed(), partition.partition(), earliest,
                first == null ? null : new Timestamp(first.timestamp()));
        log.error("Records {} to {} of {} expired before they were stored", held, earliest - 1, partition);
        return next;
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
        Map<Integer, ConsumerRecord<?, ?>> last = new HashMap<>();
        for (ConsumerRecord<?, ?> record : records) {
            first.putIfAbsent(record.partition(), record.offset());
            last.put(record.partition(), record);
        }
        transaction.executeWithoutResult(status -> first.forEach((partition, offset) -> {
            // Zero moves nothing, but locks the row and returns it
            if (record(partition, 0, null) < offset) {
                throw new KafkaRetries.Held("Storage went back while a batch was processed");
            }
            record(partition, last.get(partition).offset() + 1, last.get(partition));
        }));
    }

    private static Map<TopicPartition, Long> next(List<? extends ConsumerRecord<?, ?>> records, Consumer<?, ?> consumer) {
        Map<TopicPartition, Long> next = new HashMap<>();
        records.forEach(record -> next.putIfAbsent(new TopicPartition(record.topic(), record.partition()), record.offset()));
        consumer.assignment().forEach(partition -> next.computeIfAbsent(partition, consumer::position));
        return next;
    }

    /** @param last the record before next, or null if that moves nothing */
    private long record(int partition, long next, ConsumerRecord<?, ?> last) {
        return jdbc.queryForObject("SELECT record_processing_progress(?, ?, ?, ?, ?::integer, ?::bigint)", Long.class,
                topic.name(), followed(), partition, next,
                last == null ? null : last.leaderEpoch().orElse(null), last == null ? null : last.timestamp());
    }
}

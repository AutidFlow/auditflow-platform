package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Stores no more events than may wait for publication.
 *
 * <p>From the first event on that there is no room for, a partition is not read any further. Its offset
 * stays, so its backlog grows where intake sees it, and intake refuses before it accepts too much.
 * Later events of the partition wait as well, also those of other customers: to store them first would
 * move the offset past the one that waits. The other partitions go on.
 *
 * <p>This happens between the consumer and Spring. An interceptor of the listener would be too late: the
 * container commits what it polled, whatever the interceptor leaves of it. Spring resumes only what it
 * paused itself, so these pauses are the gate's alone.
 */
@Component
class PublicationGate {

    private static final Logger log = LoggerFactory.getLogger(PublicationGate.class);
    private static final Duration CHECK = Duration.ofMillis(250);

    /** @param customer whose event is next, or empty if the backlog was not known */
    private record Hold(Consumer<?, ?> consumer, Optional<String> customer) {
    }

    private final PublicationBacklog backlog;
    private final Map<TopicPartition, Hold> held = new ConcurrentHashMap<>();
    /** Every consumer has a thread of its own. */
    private final ThreadLocal<Long> checked = ThreadLocal.withInitial(System::nanoTime);

    PublicationGate(PublicationBacklog backlog, MeterRegistry registry) {
        this.backlog = backlog;
        Gauge.builder("auditflow.enrichment.publication.held", held, Map::size)
                .description("Raw partitions of this task that wait until fewer stored events wait for publication")
                .register(registry);
    }

    /** @return the same consumer, except that a poll returns only what may be stored */
    @SuppressWarnings("unchecked")
    Consumer<String, AuditEvent> limit(Consumer<String, AuditEvent> consumer) {
        return (Consumer<String, AuditEvent>) Proxy.newProxyInstance(Consumer.class.getClassLoader(), new Class<?>[]{Consumer.class},
                (proxy, method, arguments) -> {
                    boolean poll = method.getName().equals("poll");
                    if (poll) {
                        goOn(consumer);
                    }
                    try {
                        Object result = method.invoke(consumer, arguments);
                        return poll ? admitted((ConsumerRecords<String, AuditEvent>) result, consumer) : result;
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    /** Before each poll. */
    private void goOn(Consumer<?, ?> consumer) {
        // A partition that another consumer has now is not paused there
        held.entrySet().removeIf(entry -> entry.getValue().consumer() == consumer && !consumer.paused().contains(entry.getKey()));
        if (held.values().stream().noneMatch(hold -> hold.consumer() == consumer)
                || System.nanoTime() - checked.get() < CHECK.toNanos()) {
            return;
        }
        try {
            PublicationBacklog.Snapshot now = backlog.now();
            held.entrySet().removeIf(entry -> {
                boolean again = entry.getValue().consumer() == consumer
                        && entry.getValue().customer().map(now::hasRoomAgain).orElse(true);
                if (again) {
                    consumer.resume(List.of(entry.getKey()));
                }
                return again;
            });
        } catch (RuntimeException e) {
            log.warn("Publication backlog not known, partitions still wait: {}", KafkaRetries.cause(e));
        }
        checked.set(System.nanoTime());
    }

    private ConsumerRecords<String, AuditEvent> admitted(ConsumerRecords<String, AuditEvent> records, Consumer<?, ?> consumer) {
        if (records.isEmpty()) {
            return records;
        }
        PublicationBacklog.Snapshot now;
        try {
            now = backlog.now();
        } catch (RuntimeException e) {
            log.warn("Publication backlog not known, nothing is stored: {}", KafkaRetries.cause(e));
            records.partitions().forEach(partition -> hold(partition, records.records(partition).get(0), Optional.empty(), consumer));
            return ConsumerRecords.empty();
        }
        Map<TopicPartition, List<ConsumerRecord<String, AuditEvent>>> admitted = new HashMap<>();
        Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>(records.nextOffsets());
        for (TopicPartition partition : records.partitions()) {
            List<ConsumerRecord<String, AuditEvent>> all = records.records(partition);
            int count = 0;
            while (count < all.size() && customer(all.get(count)).map(now::admit).orElse(true)) {
                count++;
            }
            if (count > 0) {
                admitted.put(partition, all.subList(0, count));
            }
            if (count < all.size()) {
                ConsumerRecord<String, AuditEvent> first = all.get(count);
                next.put(partition, new OffsetAndMetadata(first.offset()));
                hold(partition, first, customer(first), consumer);
            }
        }
        return new ConsumerRecords<>(admitted, next);
    }

    /** Empty for a record that is set aside, because it is never published. See {@code KafkaConnection.event}. */
    private static Optional<String> customer(ConsumerRecord<String, AuditEvent> record) {
        return Optional.ofNullable(record.value()).map(AuditEvent::getCustomerId).filter(customer -> customer.equals(record.key()));
    }

    private void hold(TopicPartition partition, ConsumerRecord<?, ?> first, Optional<String> customer, Consumer<?, ?> consumer) {
        consumer.seek(partition, first.offset());
        consumer.pause(List.of(partition));
        held.put(partition, new Hold(consumer, customer));
        checked.set(System.nanoTime());
    }

    @Scheduled(fixedDelayString = "${audit.enrichment.publication.report-interval:15s}")
    void report() {
        if (!held.isEmpty()) {
            log.warn("Raw partitions {} wait until fewer stored events wait for publication",
                    held.keySet().stream().map(TopicPartition::partition).sorted().toList());
        }
    }
}

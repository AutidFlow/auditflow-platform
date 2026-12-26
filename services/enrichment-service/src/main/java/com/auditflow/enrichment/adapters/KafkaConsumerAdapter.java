package com.auditflow.enrichment.adapters;

import com.auditflow.common.interfaces.DataSink;
import com.auditflow.common.interfaces.EventProcessor;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.annotation.AnnotationAwareOrderComparator;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Consumes raw events a batch at a time, runs each through the processors,
 * and writes the batch to every {@link DataSink}.
 *
 * <p>Sink order is deliberate and enforced here rather than assumed:
 * evidence to S3, then a transaction for the queryable row, the durable
 * publication obligation and the position. An alert must never precede the evidence.
 *
 * <p>Kafka's offset passes an event only when every sink has it. When one
 * does not take a batch, the exception that leaves here names the first
 * event that is to blame, which is what lets the container retry and in the
 * end dead-letter that event alone (see {@link KafkaConsumerConfig}).
 * Those before it are done, those after it are delivered again. Every sink
 * makes the second time harmless.
 */
@Component
public class KafkaConsumerAdapter {

    /** Events, by {@code result}: through every sink, or given up on. */
    public static final String EVENTS = "auditflow.enrichment.events";
    /** Writes of one batch to one sink, by {@code sink}; only successful ones are timed. */
    public static final String SINK_WRITES = "auditflow.enrichment.sink.writes";
    /** Writes that threw, by {@code sink}. */
    public static final String SINK_FAILURES = "auditflow.enrichment.sink.failures";

    /** What storage remembers of the topic. It decides where to go on, not the broker's committed offset. */
    interface Progress {

        /** @return false if the consumer had to go back, and these records come again later */
        boolean continues(List<? extends ConsumerRecord<?, ?>> records, Consumer<?, ?> consumer);

        /**
         * Every one of these is stored, or set aside, and so is everything before them.
         * Joins the transaction that does it.
         */
        void passed(List<? extends ConsumerRecord<?, ?>> records);
    }

    private final List<EventProcessor> processors;
    private final List<DataSink> sinks;
    private final Progress progress;
    private final MeterRegistry registry;
    private final Counter processed;

    KafkaConsumerAdapter(List<EventProcessor> processors, List<DataSink> sinks, Progress progress, MeterRegistry registry) {
        this.progress = progress;
        this.registry = registry;
        this.processed = Counter.builder(EVENTS)
                .description("Events enriched and written to every sink, or dead-lettered")
                .tag("result", "processed")
                .register(registry);
        this.processors = processors.stream()
                .sorted(Comparator.comparingInt(EventProcessor::order))
                .toList();
        // Spring usually injects @Order-annotated beans in order, but sorting
        // here makes the guarantee the adapter's own rather than the
        // container's - and lets a test hand them over shuffled.
        List<DataSink> ordered = new ArrayList<>(sinks);
        AnnotationAwareOrderComparator.sort(ordered);
        this.sinks = List.copyOf(ordered);
    }

    @KafkaListener(topics = "${audit.ingestion.topic}")
    void onBatch(List<ConsumerRecord<String, AuditEvent>> records, Consumer<?, ?> consumer) {
        boolean continues;
        try {
            continues = progress.continues(records, consumer);
        } catch (RuntimeException e) {
            // Named, or the container would retry and set aside the whole batch
            throw new BatchListenerFailedException("not started", new KafkaRetries.Held("Position not verified", e), 0);
        }
        if (continues) {
            onBatch(records);
        }
    }

    void onBatch(List<ConsumerRecord<String, AuditEvent>> records) {
        List<AuditEvent> events = new ArrayList<>(records.size());
        for (ConsumerRecord<String, AuditEvent> record : records) {
            try {
                events.add(enrich(KafkaConnection.event(record)));
            } catch (RuntimeException e) {
                store(records, events);
                throw new BatchListenerFailedException("not enriched", e, events.size());
            }
        }
        store(records, events);
    }

    private AuditEvent enrich(AuditEvent event) {
        for (EventProcessor processor : processors) {
            event = processor.process(event);
        }
        return event;
    }

    /**
     * All at once if it goes well. If not, one event on its own: when that
     * fails too it is to blame, or a sink is down, and either way there is
     * nothing more to do now. When it succeeds the culprit is further on,
     * and the steps double until they reach it. Going on one by one would
     * find it as well, but at the price of a write per event, and one bad
     * event per batch is something a single customer can arrange.
     */
    private void store(List<ConsumerRecord<String, AuditEvent>> records, List<AuditEvent> events) {
        int done = 0;
        int step = events.size();
        while (done < events.size()) {
            List<AuditEvent> next = events.subList(done, Math.min(done + step, events.size()));
            try {
                writeToEverySink(next, records.subList(done, done + next.size()));
                done += next.size();
                step *= 2;
            } catch (RuntimeException e) {
                // In an outage a second attempt can only leave one more object without an upload receipt
                if (next.size() == 1 || KafkaRetries.mustHold(e)) {
                    throw new BatchListenerFailedException("not stored", e, done);
                }
                step = 1;
            }
        }
    }

    private void writeToEverySink(List<AuditEvent> events, List<? extends ConsumerRecord<?, ?>> records) {
        // A retry may split the batch, changing the content and key of each
        // object. Share evidence only within this attempt.
        EvidenceBatch evidence = null;
        for (DataSink sink : sinks) {
            Timer.Sample sample = Timer.start(registry);
            try {
                if (sink instanceof EvidenceSink target) {
                    if (evidence == null) {
                        evidence = EvidenceBatch.of(events);
                    }
                    if (sink instanceof StorageSink storage) {
                        storage.writeEvidence(evidence, () -> progress.passed(records));
                    } else {
                        target.writeEvidence(evidence);
                    }
                } else {
                    sink.write(events);
                }
            } catch (RuntimeException e) {
                registry.counter(SINK_FAILURES, "sink", sink.sinkName()).increment();
                throw e;
            }
            sample.stop(Timer.builder(SINK_WRITES)
                    .description("Successful writes of one batch to one sink")
                    .tag("sink", sink.sinkName())
                    .register(registry));
        }
        processed.increment(events.size());
    }
}

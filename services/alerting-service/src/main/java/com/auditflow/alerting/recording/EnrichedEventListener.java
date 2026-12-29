package com.auditflow.alerting.recording;

import com.auditflow.alerting.matching.Match;
import com.auditflow.alerting.matching.RuleBook;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.Identifiers;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.stream.Stream;

/**
 * The feed: enriched events, a batch at a time, each matched against its
 * customer's rules and the alerts recorded. Nothing else happens on this
 * thread. Every customer on the partition waits behind it, so it must not
 * wait for anybody's Slack.
 *
 * <p>Kafka's offset passes an event only when its alerts are committed.
 * When a batch is not taken, the exception that leaves here names the first
 * event that is to blame, which lets the container retry and in the end
 * dead-letter that one alone (see {@link KafkaConsumerConfig}). Those before
 * it are done, those after it are delivered again.
 */
@Component
class EnrichedEventListener {

    /** Enriched events by {@code result}: {@code processed} here, {@code dropped} when they are dead-lettered. */
    static final String EVENTS = "auditflow.alerting.events";

    private final RuleBook rules;
    private final AlertOutbox outbox;
    private final Counter processed;

    EnrichedEventListener(RuleBook rules, AlertOutbox outbox, MeterRegistry registry) {
        this.rules = rules;
        this.outbox = outbox;
        this.processed = Counter.builder(EVENTS)
                .description("Enriched events consumed, matched against rules or given up on")
                .tag("result", "processed")
                .register(registry);
    }

    @KafkaListener(topics = "${audit.alerting.enriched-topic}")
    void onBatch(List<ConsumerRecord<String, AuditEvent>> records) {
        try {
            outbox.record(records.stream().flatMap(this::matches).toList());
            processed.increment(records.size());
        } catch (RuntimeException batchFailed) {
            recordOneByOne(records);
        }
    }

    private void recordOneByOne(List<ConsumerRecord<String, AuditEvent>> records) {
        for (ConsumerRecord<String, AuditEvent> record : records) {
            try {
                outbox.record(matches(record).toList());
                processed.increment();
            } catch (RuntimeException e) {
                throw new BatchListenerFailedException("not recorded", e, record);
            }
        }
    }

    private Stream<Match> matches(ConsumerRecord<String, AuditEvent> record) {
        AuditEvent event = KafkaConnection.event(record);
        // A malformed ID would otherwise look like a valid but unrelated
        // event when the outbox checks it against committed evidence.
        if (!Identifiers.isValid(event.getEventId())) {
            throw new DataIntegrityViolationException("Invalid event ID");
        }
        return rules.matching(event).stream();
    }
}

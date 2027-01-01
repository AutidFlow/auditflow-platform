package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.AuditDeadLetters;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Consuming raw events, and what happens when handling one fails.
 *
 * <p>With no error handler configured, Spring's default retried a record
 * nine more times with no pause between attempts and then <b>logged and
 * moved on</b>. Both halves are wrong here. Ten immediate attempts are over
 * in milliseconds, so the ordinary reason a sink throws - S3 or Aurora
 * briefly unreachable - is not survived at all. And when they run out the
 * event is gone: the offset is committed, nothing was written to S3, to
 * Aurora, or to the enriched topic, and the only trace is a log line. For a
 * system whose product is a complete audit trail, "dropped it, logged it"
 * is the wrong answer.
 *
 * <p>So: back off exponentially over roughly 40 seconds, which covers a
 * restart or a short outage while staying well inside the five-minute
 * {@code max.poll.interval.ms} that would otherwise trigger a rebalance.
 * Then publish whatever still cannot be handled to a dead-letter topic,
 * where it can be inspected and replayed, with a receipt in the database.
 * Nothing is silently discarded. When the database is what failed, no
 * record is given up on: the offset stays until there is one again.
 *
 * <p>All of that is about one event. {@link KafkaConsumerAdapter} says
 * which one of the batch it was.
 */
@Configuration
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    private static final int FETCH_AT_LEAST_BYTES = 64 * 1024;
    /**
     * How long the partitions of a consumer that was killed belong to nobody else. With Kafka's default of
     * 45 seconds their customers would wait longer than an alert may take. One that is only slow gives them
     * back too, which is harmless: storage says where to go on, and refuses what does not follow on it.
     */
    private static final Duration SESSION = Duration.ofSeconds(10);
    private static final Duration IDLE_CHECK = Duration.ofSeconds(5);
    /** Shorter than Spring's five seconds, or a consumer that has only waiting partitions would notice late that it can go on. */
    private static final Duration POLL = Duration.ofMillis(500);

    @Bean
    public ConsumerFactory<String, AuditEvent> auditEventConsumerFactory(
            KafkaConnection kafka, @Value("${spring.kafka.consumer.group-id}") String groupId,
            @Value("${audit.enrichment.max-poll-records:500}") int maxPollRecords,
            MeterRegistry meterRegistry) {
        if (maxPollRecords < 1 || maxPollRecords > 1000) {
            throw new IllegalArgumentException("audit.enrichment.max-poll-records must be between 1 and 1000");
        }
        ConsumerFactory<String, AuditEvent> factory = kafka.consumer(groupId, AuditEvent.class);
        // Every batch leaves an object in S3 that stays for a year. When
        // little is going on, the broker would answer each poll with the one
        // event it has. This makes it wait up to half a second
        // (fetch.max.wait.ms, the default) for more to come.
        factory.updateConfigs(Map.of(
                ConsumerConfig.FETCH_MIN_BYTES_CONFIG, FETCH_AT_LEAST_BYTES,
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, (int) SESSION.toMillis(),
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords));
        factory.addListener(new ConsumerLag(meterRegistry, groupId));
        return factory;
    }

    @Bean
    public ProducerFactory<Object, Object> deadLetterProducerFactory(
            KafkaConnection kafka, @Value("${audit.enrichment.delivery-timeout:10s}") Duration deliveryTimeout) {
        return kafka.deadLetterProducer(AuditEvent.class, deliveryTimeout);
    }

    @Bean
    public KafkaTemplate<Object, Object> deadLetterKafkaTemplate(
            ProducerFactory<Object, Object> deadLetterProducerFactory) {
        return new KafkaTemplate<>(deadLetterProducerFactory);
    }

    @Bean
    public NewTopic deadLetterTopic(
            @Value("${audit.enrichment.dead-letter-topic:audit-events.DLT}") String topic,
            @Value("${audit.enrichment.dead-letter-topic-partitions:6}") int partitions,
            @Value("${audit.enrichment.dead-letter-topic-retention:7d}") Duration retention) {
        return KafkaConnection.topic(topic, partitions, retention);
    }

    @Bean
    public DefaultErrorHandler auditEventErrorHandler(
            KafkaTemplate<Object, Object> deadLetterKafkaTemplate,
            JdbcTemplate jdbc, ProcessingProgress progress,
            MeterRegistry meterRegistry,
            @Value("${audit.enrichment.dead-letter-topic:audit-events.DLT}") String deadLetterTopic,
            @Value("${audit.enrichment.delivery-timeout:10s}") Duration deliveryTimeout,
            @Value("${audit.enrichment.retry.initial-interval:500ms}") Duration initialInterval,
            @Value("${audit.enrichment.retry.multiplier:2.0}") double multiplier,
            @Value("${audit.enrichment.retry.max-interval:8s}") Duration maxInterval,
            @Value("${audit.enrichment.retry.max-retries:8}") int maxRetries) {

        // Same partition on the DLT as on the source topic, so per-key
        // ordering survives the trip and an operator can find the record.
        AuditDeadLetters deadLetters = new AuditDeadLetters(deadLetterKafkaTemplate, deadLetterTopic, deliveryTimeout,
                jdbc, "enrichment", progress::followed, record -> progress.passed(List.of(record)), meterRegistry);

        // The data-loss alarm in the infra repo reads this counter: any
        // non-zero minute means an event the pipeline could not store is
        // sitting on the DLT waiting for a human.
        Counter deadLettered = Counter.builder(KafkaConsumerAdapter.EVENTS)
                .description("Events enriched and written to every sink, or dead-lettered")
                .tag("result", "dead_lettered")
                .register(meterRegistry);

        DefaultErrorHandler handler = KafkaRetries.handler(log, initialInterval, multiplier, maxInterval, maxRetries,
                (record, exception) -> {
                    // Dead-lettering is not routine: it means an audit event was not
                    // enriched and not stored. Say so at ERROR, with enough to find
                    // the record, before the recoverer publishes it.
                    log.error("Dead-lettering {}-{}@{} to {}: {}",
                            record.topic(), record.partition(), record.offset(), deadLetterTopic, KafkaRetries.cause(exception));
                    deadLetters.setAside(record);
                    deadLettered.increment();
                });
        // A value Postgres has no room for, or a customer id that cannot be a
        // folder: no better in 40 seconds, and everyone else on the partition
        // would wait them out. Only these. Spring calls more errors
        // non-transient, and a database that is failing over reports some.
        handler.addNotRetryableExceptions(DataIntegrityViolationException.class, IllegalArgumentException.class);
        return handler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, AuditEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, AuditEvent> auditEventConsumerFactory,
            DefaultErrorHandler auditEventErrorHandler,
            PublicationGate gate,
            @Value("${audit.enrichment.concurrency:2}") int concurrency) {
        ConcurrentKafkaListenerContainerFactory<String, AuditEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
        auditEventConsumerFactory.addPostProcessor(gate::limit);
        factory.setConsumerFactory(auditEventConsumerFactory);
        factory.setCommonErrorHandler(auditEventErrorHandler);
        factory.setBatchListener(true);
        factory.getContainerProperties().setPollTimeout(POLL.toMillis());
        // A customer's events share a partition and a partition has one
        // consumer, so they stay in order whatever this is.
        factory.setConcurrency(concurrency);
        // Without traffic nothing else compares the position with storage
        factory.getContainerProperties().setIdleEventInterval(IDLE_CHECK.toMillis());
        factory.getContainerProperties().setIdleBeforeDataMultiplier(1);
        return factory;
    }
}

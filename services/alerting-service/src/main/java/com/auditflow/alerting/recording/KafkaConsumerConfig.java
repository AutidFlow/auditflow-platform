package com.auditflow.alerting.recording;

import com.auditflow.common.kafka.AuditDeadLetters;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.common.kafka.TopicAdmin;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;

import java.time.Duration;

/**
 * Consuming enriched events, and what happens when one cannot be recorded.
 *
 * <p>The evidence and the queryable row are safe by the time an event gets
 * here, but whether it should have alerted anybody is not. Dropping it
 * after the retries would mean a page that nobody misses. So, as in
 * enrichment: back off for about 40 seconds, which covers a database
 * failover, then publish the event to a dead-letter topic, where it can be
 * looked at, with a receipt in the database. When the database is what
 * failed, no event is given up on: the offset stays until there is one again.
 */
@Configuration
class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    @Bean
    KafkaConnection kafkaConnection(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                                    @Value("${audit.kafka.msk-iam:false}") boolean mskIam) {
        return new KafkaConnection(bootstrapServers, mskIam);
    }

    @Bean
    ConsumerFactory<String, AuditEvent> enrichedEventConsumerFactory(
            KafkaConnection kafka, @Value("${spring.kafka.consumer.group-id}") String groupId,
            MeterRegistry meterRegistry) {
        ConsumerFactory<String, AuditEvent> factory = kafka.consumer(groupId, AuditEvent.class);
        // Kafka client metrics into the registry; the aws profile exports
        // only records.lag.max of them.
        factory.addListener(new MicrometerConsumerListener<>(meterRegistry));
        return factory;
    }

    @Bean
    KafkaAdmin alertingKafkaAdmin(KafkaConnection kafka,
                                  @Value("${spring.kafka.admin.auto-create:true}") boolean autoCreate) {
        return kafka.admin(autoCreate);
    }

    @Bean
    NewTopic deadLetterTopic(@Value("${audit.alerting.dead-letter-topic}") String topic,
                             @Value("${audit.alerting.dead-letter-topic-partitions}") int partitions,
                             @Value("${audit.alerting.dead-letter-topic-retention}") Duration retention) {
        return KafkaConnection.topic(topic, partitions, retention);
    }

    @Bean
    ProducerFactory<Object, Object> deadLetterProducerFactory(
            KafkaConnection kafka, @Value("${audit.alerting.delivery-timeout}") Duration deliveryTimeout) {
        return kafka.deadLetterProducer(AuditEvent.class, deliveryTimeout);
    }

    @Bean
    TopicAdmin enrichedTopicAdmin(KafkaConnection kafka) {
        return new TopicAdmin(kafka, Duration.ofSeconds(5));
    }

    @Bean
    DefaultErrorHandler enrichedEventErrorHandler(
            ProducerFactory<Object, Object> deadLetterProducerFactory,
            JdbcTemplate jdbc,
            TopicAdmin enrichedTopicAdmin,
            MeterRegistry meterRegistry,
            @Value("${audit.alerting.enriched-topic}") String enrichedTopic,
            @Value("${audit.alerting.dead-letter-topic}") String deadLetterTopic,
            @Value("${audit.alerting.delivery-timeout}") Duration deliveryTimeout,
            @Value("${audit.alerting.retry.initial-interval}") Duration initialInterval,
            @Value("${audit.alerting.retry.multiplier}") double multiplier,
            @Value("${audit.alerting.retry.max-interval}") Duration maxInterval,
            @Value("${audit.alerting.retry.max-retries}") int maxRetries) {

        // Same partition as on the source topic, so a customer's events stay
        // in order and an operator can find the record.
        AuditDeadLetters deadLetters = new AuditDeadLetters(
                new KafkaTemplate<>(deadLetterProducerFactory), deadLetterTopic, deliveryTimeout,
                jdbc, "alerting", () -> topicId(enrichedTopicAdmin, enrichedTopic), record -> { }, meterRegistry);

        // An alarm in the infra repo reads this counter: any non-zero minute
        // means events nobody checked against the rules.
        Counter dropped = Counter.builder(EnrichedEventListener.EVENTS)
                .description("Enriched events consumed, matched against rules or given up on")
                .tag("result", "dropped")
                .register(meterRegistry);

        DefaultErrorHandler handler = KafkaRetries.handler(log, initialInterval, multiplier, maxInterval, maxRetries,
                (record, exception) -> {
                    log.error("Dead-lettering {}-{}@{} to {}; no alert was raised for it: {}",
                            record.topic(), record.partition(), record.offset(), deadLetterTopic, KafkaRetries.cause(exception));
                    deadLetters.setAside(record);
                    dropped.increment();
                });
        // A value Postgres has no room for is no better in 40 seconds, and
        // everyone else on the partition would wait them out.
        handler.addNotRetryableExceptions(DataIntegrityViolationException.class);
        return handler;
    }

    /** A topic that was created again gives the positions of its receipts to other events. */
    private static String topicId(TopicAdmin broker, String topic) {
        String id = TopicAdmin.id(broker.describe(topic));
        if (id == null) {
            throw new KafkaRetries.Held("The broker gives topics no ID");
        }
        return id;
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, AuditEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, AuditEvent> enrichedEventConsumerFactory,
            DefaultErrorHandler enrichedEventErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, AuditEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(enrichedEventConsumerFactory);
        factory.setCommonErrorHandler(enrichedEventErrorHandler);
        factory.setBatchListener(true);
        return factory;
    }
}

package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaConnection;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.time.Duration;

/** The enriched topic alerting-service consumes: its producer and its declaration. */
@Configuration
public class EnrichedKafkaProducerConfig {

    @Bean
    public KafkaConnection kafkaConnection(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                                           @Value("${audit.kafka.msk-iam:false}") boolean mskIam) {
        return new KafkaConnection(bootstrapServers, mskIam);
    }

    @Bean
    public ProducerFactory<String, byte[]> enrichedEventProducerFactory(
            KafkaConnection kafka, @Value("${audit.enrichment.delivery-timeout:10s}") Duration deliveryTimeout) {
        return kafka.evidenceProducer(deliveryTimeout);
    }

    @Bean
    public KafkaTemplate<String, byte[]> enrichedEventKafkaTemplate(
            ProducerFactory<String, byte[]> enrichedEventProducerFactory) {
        return new KafkaTemplate<>(enrichedEventProducerFactory);
    }

    @Bean
    public KafkaAdmin enrichmentKafkaAdmin(KafkaConnection kafka,
                                           @Value("${spring.kafka.admin.auto-create:true}") boolean autoCreate) {
        return kafka.admin(autoCreate);
    }

    @Bean
    public NewTopic enrichedEventsTopic(@Value("${audit.enrichment.enriched-topic:audit-events-enriched}") String topic,
                                        @Value("${audit.enrichment.enriched-topic-partitions:6}") int partitions,
                                        @Value("${audit.enrichment.enriched-topic-retention:7d}") Duration retention) {
        return KafkaConnection.topic(topic, partitions, retention);
    }
}

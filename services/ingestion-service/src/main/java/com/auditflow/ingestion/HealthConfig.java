package com.auditflow.ingestion;

import com.auditflow.common.health.KafkaClusterHealthIndicator;
import com.auditflow.common.kafka.KafkaConnection;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * Ingestion's health indicators. The bean name is the indicator id:
 * {@code kafkaClusterHealthIndicator} is {@code kafkaCluster} in
 * {@code management.endpoint.health.group.readiness.include}.
 *
 * <p>Built from {@link KafkaConnection}'s properties so the probe reaches
 * the broker exactly as the producer does - same bootstrap servers, same
 * MSK IAM settings under the {@code aws} profile. No listeners here
 * (ingestion only produces), so no listener indicator.
 */
@Configuration
public class HealthConfig {

    @Bean(destroyMethod = "close")
    public KafkaClusterHealthIndicator kafkaClusterHealthIndicator(
            KafkaConnection kafka,
            @Value("${audit.health.kafka-timeout:3s}") Duration timeout) {
        return new KafkaClusterHealthIndicator(kafka.adminProperties(), timeout);
    }
}

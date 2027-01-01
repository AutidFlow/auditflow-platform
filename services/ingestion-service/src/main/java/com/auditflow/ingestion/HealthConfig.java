package com.auditflow.ingestion;

import com.auditflow.common.health.KafkaClusterHealthIndicator;
import com.auditflow.common.health.PolledHealth;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.ingestion.intake.AcceptedLedger;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.Optional;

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

    @Bean
    public PolledHealth kafkaClusterHealthIndicator(
            KafkaConnection kafka,
            @Value("${audit.health.kafka-timeout:3s}") Duration timeout) {
        return new PolledHealth(new KafkaClusterHealthIndicator(kafka.adminProperties(), timeout));
    }

    /** Without the ID of its topic no event is accepted. Local intake has no ledger and needs none. */
    @Bean
    public HealthIndicator acceptedLedgerHealthIndicator(Optional<AcceptedLedger> ledger) {
        return () -> (ledger.isEmpty() || ledger.get().topicId() != null ? Health.up() : Health.down()).build();
    }
}

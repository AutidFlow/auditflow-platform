package com.auditflow.enrichment;

import com.auditflow.common.health.KafkaClusterHealthIndicator;
import com.auditflow.common.health.KafkaListenersHealthIndicator;
import com.auditflow.common.health.PolledHealth;
import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.web.RequestThreads;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.jdbc.health.DataSourceHealthIndicator;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import javax.sql.DataSource;
import java.time.Duration;

/**
 * Enrichment's health indicators. Bean names are the indicator ids used in
 * {@code management.endpoint.health.group.*.include}:
 * {@code kafkaListenersHealthIndicator} is {@code kafkaListeners} (in
 * liveness - a stopped consumer is a defect of this process),
 * {@code kafkaClusterHealthIndicator} is {@code kafkaCluster} (in
 * readiness - a dependency, never a reason to kill the task).
 *
 * <p>The cluster probe is built from {@link KafkaConnection}'s properties, so it
 * reaches the broker exactly as this service's own Kafka clients do - same
 * bootstrap servers, same MSK IAM settings under the {@code aws} profile.
 */
@Configuration
public class HealthConfig {

    @Bean
    public PolledHealth kafkaClusterHealthIndicator(
            KafkaConnection kafka,
            @Value("${audit.health.kafka-timeout:3s}") Duration timeout) {
        return new PolledHealth(new KafkaClusterHealthIndicator(kafka.adminProperties(), timeout));
    }

    /** Takes the place of Boot's own {@code db} indicator, which takes a connection of the pool for each request. */
    @Bean
    public PolledHealth dbHealthIndicator(DataSource database) {
        return new PolledHealth(new DataSourceHealthIndicator(database));
    }

    @Bean
    public KafkaListenersHealthIndicator kafkaListenersHealthIndicator(KafkaListenerEndpointRegistry registry) {
        return new KafkaListenersHealthIndicator(registry);
    }

    /** Health is all that this port has. Bodies that never end must not take every thread from the next probe. */
    @Bean
    static WebServerFactoryCustomizer<TomcatServletWebServerFactory> requestThreads(
            @Value("${server.tomcat.threads.max:200}") int threads) {
        return tomcat -> new RequestThreads(threads, threads / 4, threads / 5, Duration.ofSeconds(20)).guard(tomcat);
    }
}

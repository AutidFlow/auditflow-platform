package com.auditflow.ingestion;

import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.ingestion.security.SecurityConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.ProducerListener;

import java.time.Duration;
import java.util.concurrent.ExecutionException;

/**
 * Ingestion's side of Kafka: one producer and the topic it writes to. What
 * an acknowledgement from that producer means - replicated, or failed
 * within the timeout - is {@link KafkaConnection}'s promise.
 */
@Configuration
public class KafkaConfig {

    // Reserved for fresh, isolated demo and test brokers. Never accept a configurable expected ID.
    private static final String SYNTHETIC_CLUSTER = "QXVkaXRGbG93RGVtb1YwMQ";

    @Bean
    @Lazy(false)
    public KafkaConnection kafkaConnection(Environment environment,
                                           @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                                           @Value("${audit.kafka.msk-iam:false}") boolean mskIam,
                                           @Value("${audit.ingestion.topic:audit-events}") String topic) {
        if (!SecurityConfig.localOnly(environment)) {
            return new KafkaConnection(bootstrapServers, mskIam);
        }
        // Reject extra bootstrap addresses and production transport before opening any client.
        if (mskIam || !"audit-events".equals(topic) || !localBroker(bootstrapServers)) {
            throw new IllegalStateException("Invalid synthetic Kafka destination");
        }
        KafkaConnection connection = new KafkaConnection(bootstrapServers, false);
        requireSyntheticCluster(connection, bootstrapServers);
        return connection;
    }

    private static boolean localBroker(String endpoint) {
        return "kafka:19092".equals(endpoint)
                || endpoint.matches("(localhost|127\\.0\\.0\\.1|host\\.docker\\.internal):[1-9][0-9]{0,4}");
    }

    private static void requireSyntheticCluster(KafkaConnection connection, String bootstrap) {
        try (Admin admin = Admin.create(connection.adminProperties())) {
            var cluster = admin.describeCluster(new DescribeClusterOptions().timeoutMs(10_000));
            var brokers = cluster.nodes().get();
            // Clients follow advertised listeners. Do not accept redirection to another broker.
            if (!SYNTHETIC_CLUSTER.equals(cluster.clusterId().get()) || brokers.size() != 1
                    || brokers.stream().anyMatch(node -> !bootstrap.equals(node.host() + ":" + node.port()))) {
                throw new IllegalStateException("Local intake requires the synthetic Kafka cluster");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Synthetic Kafka verification interrupted", interrupted);
        } catch (ExecutionException unavailable) {
            throw new IllegalStateException("Cannot verify the synthetic Kafka cluster", unavailable);
        }
    }

    /**
     * Gives up on a record when the request that brought it does. By then
     * the source has been told to send it again.
     */
    @Bean
    public ProducerFactory<String, AuditEvent> auditEventProducerFactory(
            KafkaConnection kafka, @Value("${audit.ingestion.ack-timeout:10s}") Duration ackTimeout) {
        return kafka.producer(ackTimeout);
    }

    @Bean
    public KafkaTemplate<String, AuditEvent> auditEventKafkaTemplate(
            ProducerFactory<String, AuditEvent> auditEventProducerFactory,
            @Value("${audit.ingestion.topic:audit-events}") String topic) {
        KafkaTemplate<String, AuditEvent> template = new KafkaTemplate<>(auditEventProducerFactory);
        template.setDefaultTopic(topic);
        // Spring's own listener logs an error for every record that fails.
        // EventPublisher logs one line for the request they came in.
        template.setProducerListener(new ProducerListener<>() {
        });
        return template;
    }

    @Bean
    public KafkaAdmin auditKafkaAdmin(KafkaConnection kafka,
                                      @Value("${spring.kafka.admin.auto-create:true}") boolean autoCreate) {
        return kafka.admin(autoCreate);
    }

    @Bean
    public NewTopic auditEventsTopic(@Value("${audit.ingestion.topic:audit-events}") String topic,
                                     @Value("${audit.ingestion.topic-partitions:6}") int partitions,
                                     @Value("${audit.ingestion.topic-retention:7d}") Duration retention) {
        return KafkaConnection.topic(topic, partitions, retention);
    }
}

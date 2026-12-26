package com.auditflow.common.kafka;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AlertRule;
import com.auditflow.common.model.AuditEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.support.serializer.SerializationUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaConnectionTest {

    private final KafkaConnection kafka = new KafkaConnection("broker:9092", false);

    @Test
    void aSubscriberWaitsForTheUpstreamTopicDeclaration() {
        assertThat(kafka.consumer("g", AuditEvent.class).getConfigurationProperties())
                .containsEntry(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false)
                .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    }

    @Test
    void aCompletedSendMeansReplicatedAndASlowOneFailsInBoundedTime() {
        Map<String, Object> props = kafka.producer(Duration.ofSeconds(10)).getConfigurationProperties();

        assertThat(props)
                .containsEntry(ProducerConfig.ACKS_CONFIG, "all")
                .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
                .containsEntry(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10_000)
                .containsEntry(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000L);
    }

    /** Kafka rejects delivery.timeout < linger + request.timeout when the client is built, not when configured. */
    @Test
    void aShortDeliveryTimeoutIsStillAValidProducerConfiguration() {
        Map<String, Object> props = kafka.producer(Duration.ofMillis(500)).getConfigurationProperties();

        int delivery = (int) props.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG);
        int linger = (int) props.get(ProducerConfig.LINGER_MS_CONFIG);
        int request = (int) props.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG);
        assertThat(delivery).isGreaterThanOrEqualTo(linger + request);
    }

    @Test
    void recordsCarryNoClassNames() {
        RecordHeaders headers = new RecordHeaders();

        valueSerializer().serialize("t", headers, event());

        assertThat(headers.toArray()).isEmpty();
    }

    /**
     * A producer that can reach the topic could once name the class its
     * record became, within the trusted package. The consumer decides now.
     */
    @Test
    void aTypeHeaderDoesNotChooseWhatTheRecordBecomes() {
        RecordHeaders headers = new RecordHeaders();
        headers.add("__TypeId__", AlertRule.class.getName().getBytes(StandardCharsets.UTF_8));

        Object value = valueDeserializer().deserialize("t", headers, valueSerializer().serialize("t", event()));

        assertThat(value).isInstanceOf(AuditEvent.class);
    }

    @Test
    void bytesThatAreNotAnEventBecomeAFailureForThatRecordOnly() {
        RecordHeaders headers = new RecordHeaders();

        Object value = valueDeserializer().deserialize("t", headers, "not json".getBytes(StandardCharsets.UTF_8));

        assertThat(value).isNull();
        assertThat(headers.lastHeader(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER)).isNotNull();
    }

    /** common-lib's own test classpath has no MSK library, which is the case being tested. */
    @Test
    void askingForIamWithoutTheLoginModuleFailsAtConstruction() {
        assertThatThrownBy(() -> new KafkaConnection("broker:9098", true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("aws-msk-iam-auth");
    }

    private Serializer<AuditEvent> valueSerializer() {
        return ((DefaultKafkaProducerFactory<String, AuditEvent>) kafka.<AuditEvent>producer(Duration.ofSeconds(1)))
                .getValueSerializer();
    }

    private Deserializer<AuditEvent> valueDeserializer() {
        return ((DefaultKafkaConsumerFactory<String, AuditEvent>) kafka.consumer("g", AuditEvent.class))
                .getValueDeserializer();
    }

    private static AuditEvent event() {
        return AuditEvent.builder().eventId("e").customerId("c").type(EventType.API_CALL)
                .timestamp(Instant.parse("2026-09-01T10:15:30Z")).build();
    }
}

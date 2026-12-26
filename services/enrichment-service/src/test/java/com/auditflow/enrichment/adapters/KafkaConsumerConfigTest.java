package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaConnection;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class KafkaConsumerConfigTest {
    private final KafkaConsumerConfig config = new KafkaConsumerConfig();
    private final KafkaConnection connection = new KafkaConnection("localhost:9092", false);

    @Test
    void largerPollsStillRequireTheListenerToCommitProcessedRecords() {
        for (int size : new int[]{500, 1000}) {
            var factory = config.auditEventConsumerFactory(connection, "test", size, new SimpleMeterRegistry());
            assertThat(factory.getConfigurationProperties())
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, size)
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                    .containsEntry(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        }
    }

    @Test
    void refusesInvalidOrOversizedPollsBeforeCreatingConsumers() {
        for (int size : new int[]{0, 1001}) {
            assertThatIllegalArgumentException().isThrownBy(() ->
                    config.auditEventConsumerFactory(connection, "test", size, new SimpleMeterRegistry()));
        }
    }
}

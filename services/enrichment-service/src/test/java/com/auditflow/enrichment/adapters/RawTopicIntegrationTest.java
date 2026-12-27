package com.auditflow.enrichment.adapters;

import com.auditflow.common.kafka.KafkaConnection;
import com.auditflow.common.kafka.KafkaRetries;
import com.auditflow.enrichment.adapters.RawTopic.Position;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

@Testcontainers(disabledWithoutDocker = true)
class RawTopicIntegrationTest {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1");

    private final long now = System.currentTimeMillis();

    /** A real loss is in ProcessingRecoveryIntegrationTest. Here storage claims what the log never had. */
    @Test
    void aPositionHoldsOnlyWithTheRecordBeforeItOrItsLeaderEpoch() throws Exception {
        KafkaConnection kafka = new KafkaConnection(KAFKA.getBootstrapServers(), false);
        RawTopic topic = new RawTopic(kafka, "raw");
        try (Admin admin = Admin.create(kafka.adminProperties());
             var producer = kafka.evidenceProducer(Duration.ofSeconds(10)).createProducer()) {
            admin.createTopics(List.of(KafkaConnection.topic("raw", 1, Duration.ofDays(1)))).all().get();
            for (long time = 1; time <= 4; time++) {
                producer.send(new ProducerRecord<>("raw", 0, now + time, "acme", new byte[0])).get();
            }
            assertThat(breaksAt(topic, 0, null, null)).isNull();
            assertThat(breaksAt(topic, 3, 0, now + 3)).isNull();
            assertThat(breaksAt(topic, 3, 0, now + 2)).as("another record").isZero();
            assertThat(breaksAt(topic, 3, 7, now + 3)).as("of another leader").isZero();
            assertThat(breaksAt(topic, 5, 0, now + 5)).as("beyond the end").isZero();
            assertThat(breaksAt(topic, 3, null, null)).as("from before either was kept").isNull();
            assertThat(breaksAt(topic, 5, null, null)).isZero();

            admin.deleteRecords(Map.of(new TopicPartition("raw", 0), RecordsToDelete.beforeOffset(3))).all().get();
            assertThat(breaksAt(topic, 3, 0, now + 3)).as("the record has expired, its epoch is known").isNull();
            assertThat(breaksAt(topic, 3, 7, now + 3)).as("an epoch that the log never had").isEqualTo(3);
            assertThatExceptionOfType(KafkaRetries.Held.class).isThrownBy(() -> breaksAt(topic, 2, 0, now + 2));
        } finally {
            topic.close();
        }
    }

    private static Long breaksAt(RawTopic topic, long next, Integer epoch, Long timestamp) {
        return topic.breaksAt(0, new Position(next, epoch, timestamp), topic.ends().offsets().get(0));
    }
}

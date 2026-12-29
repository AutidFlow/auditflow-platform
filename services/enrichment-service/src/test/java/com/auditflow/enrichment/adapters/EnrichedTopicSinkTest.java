package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AuditEvent;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.mock.MockProducerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** With Kafka's own mock producer, which acknowledges when it is told to. */
@Timeout(30)
class EnrichedTopicSinkTest {

    private final MockProducer<String, byte[]> kafka =
            new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
    private final List<EnrichedTopicSink.Line> events =
            List.of(event("1", "acme"), event("2", "globex"), event("3", "acme"));

    @Test
    void sendsTheWholeBatchBeforeItWaitsForAnyOfIt() throws Exception {
        CompletableFuture<Void> write = CompletableFuture.runAsync(() -> sink(Duration.ofSeconds(20)).write(events));
        while (kafka.history().size() < 3) {
            Thread.sleep(10);
        }
        assertThat(write).isNotDone();

        while (kafka.completeNext()) {
            // each of the three is acknowledged
        }

        assertThatCode(write::get).doesNotThrowAnyException();
        assertThat(kafka.history()).extracting(ProducerRecord::topic).containsOnly("audit-events-enriched");
        assertThat(kafka.history()).extracting(ProducerRecord::key).containsExactly("acme", "globex", "acme");
        assertThat(kafka.history()).extracting(record ->
                AuditJson.mapper().readValue(record.value(), AuditEvent.class).getRawLog()).containsOnlyNulls();
    }

    @Test
    void aRawLineCannotFollowValidLinesIntoAnEnrichedSend() {
        var unsafe = AuditEvent.builder().eventId("4").customerId("acme").timestamp(Instant.EPOCH)
                .type(EventType.AUTH_EVENT).rawLog("excluded-marker").build();
        byte[] bytes = AuditJson.mapper().writeValueAsBytes(unsafe);
        assertThatThrownBy(() -> sink(Duration.ofMillis(100)).write(
                List.of(events.get(0), new EnrichedTopicSink.Line("acme", "4", EvidenceJson.sha256(bytes), bytes))))
                .isInstanceOf(IllegalStateException.class).hasMessage("Invalid publication evidence");
        assertThat(kafka.history()).isEmpty();
    }

    @Test
    void oneEventKafkaDoesNotTakeFailsTheBatch() throws Exception {
        CompletableFuture<Void> write = CompletableFuture.runAsync(() -> sink(Duration.ofSeconds(20)).write(events));
        while (kafka.history().size() < 3) {
            Thread.sleep(10);
        }

        kafka.completeNext();
        kafka.errorNext(new IllegalStateException("not enough replicas"));
        kafka.completeNext();

        assertThatThrownBy(write::get).hasRootCauseMessage("not enough replicas");
    }

    @Test
    void anAcknowledgementThatNeverComesFailsTheBatch() {
        assertThatThrownBy(() -> sink(Duration.ofMillis(100)).write(events))
                .isInstanceOf(IllegalStateException.class);
    }

    private EnrichedTopicSink sink(Duration ackTimeout) {
        return new EnrichedTopicSink(new KafkaTemplate<>(new MockProducerFactory<>(() -> kafka)),
                "audit-events-enriched", ackTimeout);
    }

    private static EnrichedTopicSink.Line event(String eventId, String customerId) {
        var event = AuditEvent.builder().eventId(eventId).customerId(customerId).timestamp(Instant.now())
                .type(EventType.AUTH_EVENT).rawLog("the line as the source wrote it").build();
        return new EnrichedTopicSink.Line(customerId, eventId, EvidenceJson.digest(event), EvidenceJson.line(event));
    }
}

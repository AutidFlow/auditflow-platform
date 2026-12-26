package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.interfaces.DataSink;
import com.auditflow.common.interfaces.EventProcessor;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.core.Ordered;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.serializer.DeserializationException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class KafkaConsumerAdapterTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final List<String> writes = new ArrayList<>();
    private final Sink first = new Sink("first", 10);
    private final Storage second = new Storage("second", 20);
    private final Progress progress = new Progress();

    @Test
    void everySinkGetsTheWholeBatchAtOnceAndInItsDeclaredOrder() {
        consumer().onBatch(records(3));

        assertThat(writes).containsExactly("first[0, 1, 2]", "second[0, 1, 2]");
    }

    @Test
    void evidenceIsSharedWithinEachAttemptAndRebuiltForRetrySubsets() {
        List<EvidenceBatch> objects = new ArrayList<>();
        List<EvidenceBatch> rows = new ArrayList<>();
        second.failures = 1;
        KafkaConsumerAdapter consumer = new KafkaConsumerAdapter(List.of(), List.of(
                second, new Recorder("objects", objects), new Recorder("rows", rows)), progress, registry);

        consumer.onBatch(records(3));

        assertThat(objects).hasSize(3);
        assertThat(rows).hasSameSizeAs(objects);
        for (int i = 0; i < objects.size(); i++) {
            assertThat(rows.get(i)).isSameAs(objects.get(i));
        }
        assertThat(objects).extracting(batch -> batch.lines().stream().map(line -> line.event().getEventId()).toList())
                .containsExactly(ids(3), List.of("0"), List.of("1", "2"));
        assertThat(second.stored).extracting(AuditEvent::getEventId).containsExactlyElementsOf(ids(3));
        assertThat(registry.get(KafkaConsumerAdapter.SINK_WRITES).tag("sink", "objects").timer().count()).isEqualTo(3);
    }

    @Test
    void standaloneEvidenceWritesStillAcceptEventLists() {
        List<EvidenceBatch> batches = new ArrayList<>();
        DataSink sink = new Recorder("objects", batches);
        AuditEvent event = records(1).get(0).value();

        sink.write(List.of(event));

        assertThat(batches).hasSize(1);
        assertThat(batches.get(0).lines()).extracting(EvidenceBatch.Line::event).containsExactly(event);
    }

    @Test
    void processorsRunInTheirDeclaredOrderBeforeAnySink() {
        KafkaConsumerAdapter consumer = new KafkaConsumerAdapter(
                List.of(processor(20, action -> action + "-late"), processor(10, action -> action + "-early")),
                List.of(first), progress, registry);

        consumer.onBatch(records(1));

        assertThat(first.stored).extracting(AuditEvent::getAction).containsExactly("SELECT-early-late");
    }

    @Test
    void theEventASinkRefusesIsNamedAndEverythingBeforeItIsStored() {
        second.refused = "37";

        BatchListenerFailedException failure = failureOf(records(100));

        assertThat(failure.getIndex()).isEqualTo(37);
        assertThat(second.stored).extracting(AuditEvent::getEventId).containsExactlyElementsOf(ids(37));
        assertThat(progress.offsets).containsExactlyElementsOf(LongStream.range(0, 37).boxed().toList());
    }

    @Test
    void oneBadEventCostsAFewDozenWritesAndNotOnePerEvent() {
        second.refused = "499";

        assertThat(failureOf(records(500)).getIndex()).isEqualTo(499);

        assertThat(writes).filteredOn(write -> write.startsWith("first")).hasSizeLessThan(50);
    }

    @Test
    void aSinkThatIsDownIsAskedTwiceAndNotOncePerEvent() {
        first.refused = "0";

        assertThat(failureOf(records(500)).getIndex()).isZero();

        assertThat(writes).hasSize(2);
        assertThat(second.stored).isEmpty();
    }

    @Test
    void aSinkThatRecoversWithinTheBatchLosesNothing() {
        second.failures = 1;

        consumer().onBatch(records(10));

        assertThat(second.stored).extracting(AuditEvent::getEventId).containsExactlyElementsOf(ids(10));
    }

    @Test
    void bytesThatAreNotAnEventAreNamedAfterTheOnesBeforeThemAreStored() {
        List<ConsumerRecord<String, AuditEvent>> records = new ArrayList<>(records(5));
        // what the deserializer leaves of a record it could not read
        records.set(2, new ConsumerRecord<>("audit-events", 0, 2, "acme", null));

        BatchListenerFailedException failure = failureOf(records);

        assertThat(failure.getIndex()).isEqualTo(2);
        assertThat(failure).hasCauseInstanceOf(DeserializationException.class);
        assertThat(second.stored).extracting(AuditEvent::getEventId).containsExactly("0", "1");
        assertThat(progress.offsets).containsExactly(0L, 1L);
    }

    @Test
    void aMissingOrMismatchedTenantKeyNeverReachesAnySink() {
        AuditEvent event = records(1).get(0).value();
        for (String key : new String[]{null, "globex", ""}) {
            var failure = failureOf(List.of(new ConsumerRecord<>("audit-events", 0, 0, key, event)));
            assertThat(failure).hasCauseInstanceOf(DeserializationException.class);
            assertThat(failure.getIndex()).isZero();
        }
        assertThat(writes).isEmpty();
    }

    @Test
    void metersCountEventsButTimeBatches() {
        second.refused = "2";

        failureOf(records(3));

        // the batch, then 0, then 1 and 2 together, then 1, then 2
        assertThat(registry.get("auditflow.enrichment.events").tag("result", "processed").counter().count())
                .isEqualTo(2);
        assertThat(registry.get("auditflow.enrichment.sink.writes").tag("sink", "first").timer().count())
                .isEqualTo(5);
        assertThat(registry.get("auditflow.enrichment.sink.writes").tag("sink", "second").timer().count())
                .isEqualTo(2);
        assertThat(registry.get("auditflow.enrichment.sink.failures").tag("sink", "second").counter().count())
                .isEqualTo(3);
    }

    /** Hands the sinks over in the wrong order: sorting them is the consumer's job. */
    private KafkaConsumerAdapter consumer() {
        return new KafkaConsumerAdapter(List.of(), List.of(second, first), progress, registry);
    }

    private BatchListenerFailedException failureOf(List<ConsumerRecord<String, AuditEvent>> records) {
        return catchThrowableOfType(BatchListenerFailedException.class, () -> consumer().onBatch(records));
    }

    private static List<ConsumerRecord<String, AuditEvent>> records(int count) {
        return IntStream.range(0, count).mapToObj(i -> new ConsumerRecord<>("audit-events", 0, i, "acme",
                AuditEvent.builder().eventId(String.valueOf(i)).customerId("acme")
                        .timestamp(Instant.EPOCH).type(EventType.DATABASE_QUERY).action("SELECT").build())).toList();
    }

    private static List<String> ids(int count) {
        return IntStream.range(0, count).mapToObj(String::valueOf).toList();
    }

    private static EventProcessor processor(int order, UnaryOperator<String> action) {
        return new EventProcessor() {
            @Override
            public AuditEvent process(AuditEvent event) {
                return event.toBuilder().action(action.apply(event.getAction())).build();
            }

            @Override
            public int order() {
                return order;
            }
        };
    }

    /** Fails the test when a record passes that storage does not have. */
    private final class Progress implements KafkaConsumerAdapter.Progress {

        private final List<Long> offsets = new ArrayList<>();

        @Override
        public boolean continues(List<? extends ConsumerRecord<?, ?>> records, Consumer<?, ?> consumer) {
            return true;
        }

        @Override
        public void passed(List<? extends ConsumerRecord<?, ?>> records) {
            records.forEach(record -> {
                assertThat(second.stored).contains((AuditEvent) record.value());
                offsets.add(record.offset());
            });
        }
    }

    private record Recorder(String sinkName, List<EvidenceBatch> batches) implements EvidenceSink, Ordered {
        @Override
        public void writeEvidence(EvidenceBatch evidence) {
            batches.add(evidence);
        }

        @Override
        public int getOrder() {
            return 10;
        }
    }

    /** Takes a batch or refuses all of it, like a statement or a transaction does. */
    private class Sink implements DataSink, Ordered {

        private final String name;
        private final int order;
        final List<AuditEvent> stored = new ArrayList<>();
        String refused;
        int failures;

        private Sink(String name, int order) {
            this.name = name;
            this.order = order;
        }

        @Override
        public void write(List<AuditEvent> events) {
            writes.add(name + events.stream().map(AuditEvent::getEventId).toList());
            if (failures-- > 0 || events.stream().anyMatch(event -> event.getEventId().equals(refused))) {
                throw new IllegalStateException("refused");
            }
            stored.addAll(events);
        }

        @Override
        public String sinkName() {
            return name;
        }

        @Override
        public int getOrder() {
            return order;
        }
    }

    /** The rows and the position, both or neither. */
    private final class Storage extends Sink implements StorageSink {

        private Storage(String name, int order) {
            super(name, order);
        }

        @Override
        public void writeEvidence(EvidenceBatch evidence, Runnable position) {
            write(evidence.lines().stream().map(EvidenceBatch.Line::event).toList());
            position.run();
        }
    }
}

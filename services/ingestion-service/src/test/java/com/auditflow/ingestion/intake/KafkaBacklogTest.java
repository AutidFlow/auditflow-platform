package com.auditflow.ingestion.intake;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class KafkaBacklogTest {
    @Test
    void expiredOffsetsNeverCreatePhantomBacklogAfterRetention() {
        assertThat(KafkaBacklog.outstanding(12000, 12000, null)).isZero();
        assertThat(KafkaBacklog.outstanding(12000, 12000, new OffsetAndMetadata(42))).isZero();
        assertThat(KafkaBacklog.outstanding(12000, 13500, new OffsetAndMetadata(42))).isEqualTo(1500);
        assertThat(KafkaBacklog.outstanding(12000, 13500, new OffsetAndMetadata(13000))).isEqualTo(500);
        assertThat(KafkaBacklog.outstanding(12000, 13500, new OffsetAndMetadata(18000))).isEqualTo(1500);
    }

    @Test
    void waitingBatchesLeaveBytesForUnrelatedPartitions() throws Exception {
        var budget = new PartitionBudget(500, Duration.ofSeconds(4), 150);
        budget.update(new long[]{500}, System.nanoTime());
        var queued = CompletableFuture.supplyAsync(() -> budget.reserve(Map.of("one", 50L), 45));
        await().until(() -> budget.waiting() == 1);
        assertThat(budget.reserve(Map.of("two", 50L), 6)).isFalse();
        assertThat(budget.reserve(Map.of("three", 10L), 64)).isFalse();
        budget.update(new long[]{0}, System.nanoTime());
        assertThat(queued.get(2, TimeUnit.SECONDS)).isTrue();
        // Large requests are eligible for immediate service when the partition has room.
        assertThat(budget.reserve(Map.of("three", 10L), 64)).isTrue();
    }

    @Test
    void refusesWhenMetricsAreMissingOrStaleInsteadOfAssumingAnEmptyQueue() {
        var budget = new PartitionBudget(10, Duration.ZERO, 150);
        assertThat(budget.reserve(Map.of("c", 1L), 1)).isFalse();
        assertThat(budget.reserve(Map.of(), 1)).isTrue();
        budget.update(new long[]{0}, System.nanoTime() - Duration.ofSeconds(11).toNanos());
        assertThat(budget.reserve(Map.of("c", 1L), 1)).isFalse();
        budget.update(new long[]{0}, System.nanoTime());
        assertThat(budget.reserve(Map.of("c", 1L), 1)).isTrue();
    }

    @Test
    void batchesShareRemainingCapacityUntilAnotherSample() {
        var budget = new PartitionBudget(8000, Duration.ZERO, 150);
        budget.update(new long[]{7500}, System.nanoTime());
        assertThat(budget.reserve(Map.of("c", 250L, "other", 251L), 1)).isFalse();
        assertThat(budget.reserve(Map.of("c", 250L, "other", 249L), 1)).isTrue();
        assertThat(budget.reserve(Map.of("c", 1L), 1)).isTrue();
        assertThat(budget.reserve(Map.of("c", 1L), 1)).isFalse();
        assertThat(budget.waiting()).isZero();
        budget.finished(Map.of("c", 251L, "other", 249L));
        budget.beginSample();
        budget.update(new long[]{7499}, System.nanoTime());
        assertThat(budget.reserve(Map.of("c", 500L), 1)).isTrue();
    }

    @Test
    void overlappingSampleCannotSpendInflightCapacityAgain() {
        var budget = new PartitionBudget(500, Duration.ZERO, 150);
        var request = Map.of("a", 500L);
        budget.update(new long[]{0}, System.nanoTime());
        assertThat(budget.reserve(request, 1)).isTrue();
        budget.beginSample();
        budget.finished(request);
        budget.update(new long[]{0}, System.nanoTime());
        assertThat(budget.reserve(request, 1)).isFalse();
        budget.beginSample();
        budget.update(new long[]{0}, System.nanoTime());
        assertThat(budget.reserve(request, 1)).isTrue();
        budget.finished(request);
    }

    @Test
    void aFastWriterCannotOvertakeAnOlderWaiterOrTakeAnotherCustomersPlace() throws Exception {
        var budget = new PartitionBudget(500, Duration.ofSeconds(4), 150);
        budget.update(new long[]{500}, System.nanoTime());
        var first = CompletableFuture.supplyAsync(() -> budget.reserve(Map.of("c", 500L), 1));
        await().until(() -> budget.waiting() == 1);
        assertThat(budget.reserve(Map.of("c", 1L), 1)).isFalse();
        var other = CompletableFuture.supplyAsync(() -> budget.reserve(Map.of("other", 1L), 1));
        await().until(() -> budget.waiting() == 2);
        budget.update(new long[]{0}, System.nanoTime());
        assertThat(first.get(2, TimeUnit.SECONDS)).isTrue();
        assertThat(other.isDone()).isFalse();
        budget.finished(Map.of("c", 500L));
        budget.beginSample();
        budget.update(new long[]{499}, System.nanoTime());
        assertThat(other.get(2, TimeUnit.SECONDS)).isTrue();
        assertThat(budget.waiting()).isZero();
    }

    @Test
    void partitionChangesReleaseExistingWaitersWithoutAdmittingOnStaleTopology() throws Exception {
        var budget = new PartitionBudget(50, Duration.ofSeconds(4), 150);
        budget.update(new long[]{50}, System.nanoTime());
        var pending = CompletableFuture.supplyAsync(() -> budget.reserve(Map.of("c", 1L), 1));
        await().until(() -> budget.waiting() == 1);
        budget.update(new long[]{0, 0}, System.nanoTime());
        assertThat(pending.get(2, TimeUnit.SECONDS)).isFalse();
        assertThat(budget.waiting()).isZero();
        assertThat(budget.reserve(Map.of("c", 1L), 1)).isTrue();
    }
}

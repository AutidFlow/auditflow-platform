package com.auditflow.alerting.delivery;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.stream.IntStream;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class DeliverySettingsTest {

    @Test
    void rejectsAnImmediatelyExpiredLeaseAndAttemptLimitsOutsideTheDatabaseRange() {
        assertThatIllegalArgumentException().isThrownBy(() ->
                new DeliverySettings(1, Duration.ofNanos(999_999), ofMillis(25), 2, ofSeconds(1)));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new DeliverySettings(1, ofSeconds(1), ofMillis(25), 0, ofSeconds(1)));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new DeliverySettings(1, ofSeconds(1), ofMillis(25), 32768, ofSeconds(1)));
    }

    @Test
    void slowReceiversCannotHaveEveryWorkerUnlessThereIsOnlyOne() {
        assertThat(IntStream.of(1, 2, 3, 8).map(workers ->
                new DeliverySettings(workers, ofSeconds(1), ofMillis(25), 1, ofSeconds(1)).slowWorkers()))
                .containsExactly(1, 1, 1, 4);
    }
}

package com.auditflow.common.health;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@Timeout(20)
class PolledHealthTest {

    private static final Duration SHORT = Duration.ofMillis(20);
    private static final Duration LONG = Duration.ofMinutes(1);

    @Test
    void howeverManyAskTheDependencyIsAskedOnce() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        try (var health = new PolledHealth(() -> Health.up().withDetail("asked", asked.incrementAndGet()).build(), LONG, LONG)) {
            for (int i = 0; i < 1_000; i++) {
                assertThat(health.health().getStatus()).isEqualTo(Status.UP);
            }
        }
        assertThat(asked).hasValue(1);
    }

    @Test
    void aDependencyThatFailsAndComesBackIsNoticed() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        try (var health = new PolledHealth(() -> {
            if (asked.incrementAndGet() % 10 < 5) {
                return Health.up().build();
            }
            throw new IllegalStateException("gone");
        }, SHORT, LONG)) {
            for (Status expected : new Status[]{Status.UP, Status.DOWN, Status.UP}) {
                while (!health.health().getStatus().equals(expected)) {
                    Thread.sleep(1);
                }
            }
        }
    }

    @Test
    void nobodyWaitsForADependencyThatHangsAndItIsNotUpForEver() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        CountDownLatch never = new CountDownLatch(1);
        try (var health = new PolledHealth(() -> {
            if (asked.incrementAndGet() > 1) {
                try {
                    never.await();
                } catch (InterruptedException closed) {
                    Thread.currentThread().interrupt();
                }
            }
            return Health.up().build();
        }, SHORT, Duration.ofSeconds(1))) {
            assertThat(health.health().getStatus()).isEqualTo(Status.UP);
            while (health.health().getStatus().equals(Status.UP)) {
                Thread.sleep(10);
            }
            assertThat(health.health().getStatus()).isEqualTo(Status.DOWN);
            assertThat(asked).hasValue(2);
        }
    }
}

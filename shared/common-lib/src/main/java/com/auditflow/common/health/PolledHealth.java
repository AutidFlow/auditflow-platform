package com.auditflow.common.health;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Asks a dependency every few seconds and tells everybody the last answer.
 * Anybody can ask for our health, without a token and as often as they like. If
 * each request asked the dependency itself, those that wait for one that is gone
 * would soon have all the threads, and liveness would get none.
 */
public final class PolledHealth implements HealthIndicator, AutoCloseable {

    private static final Duration PAUSE = Duration.ofSeconds(5);
    /** More than a pause and the longest look at a dependency. Then that look hangs. */
    private static final Duration OUTDATED = Duration.ofSeconds(20);

    private record Answer(Health health, long at) {
    }

    private final HealthIndicator dependency;
    private final Duration outdated;
    private final ScheduledExecutorService poll = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "health-poll");
        thread.setDaemon(true);
        return thread;
    });
    private volatile Answer last;

    /** Asks once before it returns, so that nobody gets to ask before there is an answer. */
    public PolledHealth(HealthIndicator dependency) {
        this(dependency, PAUSE, OUTDATED);
    }

    PolledHealth(HealthIndicator dependency, Duration pause, Duration outdated) {
        this.dependency = dependency;
        this.outdated = outdated;
        ask();
        poll.scheduleWithFixedDelay(this::ask, pause.toMillis(), pause.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void ask() {
        Health health;
        try {
            health = dependency.health();
        } catch (RuntimeException e) {
            health = Health.down(e).build();
        }
        last = new Answer(health, System.nanoTime());
    }

    @Override
    public Health health() {
        Answer answer = last;
        return System.nanoTime() - answer.at() < outdated.toNanos() ? answer.health() : Health.down().build();
    }

    @Override
    public void close() throws Exception {
        poll.shutdownNow();
        if (dependency instanceof AutoCloseable closeable) {
            closeable.close();
        }
    }
}

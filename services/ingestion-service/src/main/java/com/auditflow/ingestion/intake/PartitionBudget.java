package com.auditflow.ingestion.intake;

import org.apache.kafka.common.utils.Utils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Approximate room left between measurements. Each accepted batch spends
 * this instance's share immediately, so an entire burst cannot slip through
 * on one low reading. No network call or event data is held by this object.
 */
final class PartitionBudget {
    private static final long MAX_AGE = Duration.ofSeconds(10).toNanos();
    static final int MAX_WAITERS = 48;
    static final int MAX_PER_PARTITION = 12;

    private final long limit;
    private final long waitNanos;
    private final int maxWaitingPermits;
    private int waitingPermits;
    private Window[] windows = new Window[0];
    private long sampledAt;
    private int waiting;
    private final Map<String, Long> publishing = new HashMap<>();
    private final Map<String, Long> unobserved = new HashMap<>();

    private static final class Window {
        long available;
        int waitingPermits;
        final ArrayDeque<String> queue = new ArrayDeque<>();
    }

    PartitionBudget(long limit, Duration wait, int inFlight) {
        if (limit < 1 || wait.isNegative() || inFlight < 1) throw new IllegalArgumentException("Invalid partition budget");
        this.limit = limit;
        this.waitNanos = wait.toNanos();
        this.maxWaitingPermits = waitingPermits(inFlight);
    }

    // Queued requests keep their InFlight slots. One partition may use
    // at most a third of those permits while waiting, all together two thirds.
    static int waitingPermits(int inFlight) {
        return inFlight / 3 * 2;
    }

    // A sample may miss a write whose acknowledgement is still in flight.
    // Charge it until the first sample begun after the attempt completes.
    // A write observed twice here costs capacity for at most one poll.
    synchronized void beginSample() {
        unobserved.clear();
        unobserved.putAll(publishing);
    }

    synchronized void update(long[] lag, long now) {
        if (lag.length != windows.length) {
            windows = new Window[lag.length];
            Arrays.setAll(windows, i -> new Window());
        }
        for (int i = 0; i < lag.length; i++) {
            windows[i].available = Math.max(0, limit - lag[i]);
        }
        if (windows.length > 0) {
            unobserved.forEach((tenant, n) -> {
                Window window = windows[partition(tenant, windows.length)];
                window.available = Math.max(0, window.available - n);
            });
        }
        unobserved.clear();
        sampledAt = now;
        notifyAll();
    }

    // Kafka's default partitioner for non-null StringSerializer keys. This
    // predicts available capacity. The producer still chooses the partition.
    static int partition(String key, int size) {
        return Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % size;
    }

    synchronized boolean reserve(Map<String, Long> counts, int permits) {
        if (!admit(counts, permits)) return false;
        counts.forEach((tenant, n) -> {
            publishing.merge(tenant, n, Long::sum);
            unobserved.merge(tenant, n, Long::sum);
        });
        return true;
    }

    synchronized void finished(Map<String, Long> counts) {
        counts.forEach((tenant, n) -> publishing.compute(tenant,
                (key, held) -> n.equals(held) ? null : held - n));
    }

    private boolean admit(Map<String, Long> counts, int permits) {
        if (permits < 1) throw new IllegalArgumentException("A request holds at least one permit");
        if (counts.isEmpty()) return true;
        if (windows.length == 0 || System.nanoTime() - sampledAt > MAX_AGE) return false;
        if (counts.size() > 1) return reserveMixed(counts);

        var request = counts.entrySet().iterator().next();
        String tenant = request.getKey();
        long size = request.getValue();
        int index = partition(tenant, windows.length);
        var window = windows[index];
        if (window.queue.isEmpty() && size <= window.available) {
            window.available -= size;
            return true;
        }
        // One waiting batch per customer. Bound both space and time inside
        // InFlight. A stopped partition cannot occupy the entire HTTP pool.
        if (size > limit || waiting >= MAX_WAITERS || window.queue.size() >= MAX_PER_PARTITION
                || permits > maxWaitingPermits - waitingPermits
                || permits > maxWaitingPermits / 2 - window.waitingPermits
                || window.queue.contains(tenant)) return false;
        waiting++;
        waitingPermits += permits;
        window.waitingPermits += permits;
        window.queue.addLast(tenant);
        long deadline = System.nanoTime() + waitNanos;
        try {
            while (index < windows.length && windows[index] == window) {
                long now = System.nanoTime();
                if (deadline - now <= 0 || now - sampledAt > MAX_AGE) return false;
                if (tenant.equals(window.queue.peekFirst()) && size <= window.available) {
                    window.available -= size;
                    return true;
                }
                TimeUnit.NANOSECONDS.timedWait(this, deadline - now);
            }
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            waiting--;
            waitingPermits -= permits;
            window.waitingPermits -= permits;
            window.queue.remove(tenant);
            notifyAll();
        }
    }

    // Only possible in open development mode. Take all or none, never wait
    // on one partition while holding capacity on another.
    private boolean reserveMixed(Map<String, Long> counts) {
        long[] needed = new long[windows.length];
        counts.forEach((key, n) -> needed[partition(key, windows.length)] += n);
        for (int i = 0; i < windows.length; i++) {
            if (needed[i] > 0 && (needed[i] > windows[i].available || !windows[i].queue.isEmpty())) return false;
        }
        for (int i = 0; i < windows.length; i++) windows[i].available -= needed[i];
        return true;
    }

    synchronized int waiting() {
        return waiting;
    }
}

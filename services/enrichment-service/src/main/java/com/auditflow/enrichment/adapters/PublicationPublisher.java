package com.auditflow.enrichment.adapters;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Raw offsets are independent. The pending receipt is the publisher's restart point. */
@Component
class PublicationPublisher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(PublicationPublisher.class);
    // Leave the remainder of the pool for ingestion, retention and readiness checks.
    private static final int WORKERS = 2;
    private final PublicationQueue queue;
    private final EnrichedTopicSink sink;
    /** Customers that had a turn since all the others had one. Only one worker uses it. */
    private final Set<String> served = new HashSet<>();
    private volatile ExecutorService workers;

    PublicationPublisher(PublicationQueue queue, EnrichedTopicSink sink) {
        this.queue = queue;
        this.sink = sink;
    }

    @Override
    public void start() {
        workers = Executors.newFixedThreadPool(WORKERS, new CustomizableThreadFactory("publication-"));
        // What waits longest is published first. But a few customers with a long backlog, such as after a repair,
        // would keep all workers for as long as that lasts. So one worker serves the customers in turn.
        workers.execute(() -> drain(this::nextInTurn));
        for (int i = 1; i < WORKERS; i++) {
            workers.execute(() -> drain(queue::claim));
        }
    }

    @Override
    public boolean isRunning() {
        return workers != null && !workers.isShutdown();
    }

    @Override
    public void stop() {
        workers.shutdown();
        try {
            if (!workers.awaitTermination(20, TimeUnit.SECONDS)) {
                workers.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private void drain(Supplier<Optional<PublicationQueue.Claim>> claims) {
        while (isRunning()) {
            try {
                if (publish(claims.get())) {
                    continue;
                }
            } catch (PublicationQueue.Refused refused) {
                // Tried again and again, in case the evidence is repaired
                log.error("Publication {} failed its check. It is not sent, and neither is anything later of its customer", refused.id());
            } catch (RuntimeException failure) {
                // A claimed batch stays pending until its lease expires. Never quote the payload.
                log.warn("Publication interrupted, will retry ({})", failure.getClass().getSimpleName());
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private Optional<PublicationQueue.Claim> nextInTurn() {
        var next = queue.claim(served);
        if (next.isEmpty() && !served.isEmpty()) {
            served.clear();
            next = queue.claim();
        }
        next.ifPresent(claim -> served.add(claim.customerId()));
        return next;
    }

    boolean publish() {
        return publish(queue.claim());
    }

    private boolean publish(Optional<PublicationQueue.Claim> next) {
        if (next.isEmpty()) {
            return false;
        }
        if (!queue.publish(next.get(), sink)) {
            log.warn("Publication lease expired before settlement");
        }
        return true;
    }
}

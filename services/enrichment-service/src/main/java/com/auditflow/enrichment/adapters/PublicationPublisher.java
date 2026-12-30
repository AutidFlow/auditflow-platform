package com.auditflow.enrichment.adapters;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Raw offsets are independent. The pending receipt is the publisher's restart point. */
@Component
class PublicationPublisher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(PublicationPublisher.class);
    // Leave the remainder of the pool for ingestion, retention and readiness checks.
    private static final int WORKERS = 2;
    private final PublicationQueue queue;
    private final EnrichedTopicSink sink;
    private volatile ExecutorService workers;

    PublicationPublisher(PublicationQueue queue, EnrichedTopicSink sink) {
        this.queue = queue;
        this.sink = sink;
    }

    @Override
    public void start() {
        workers = Executors.newFixedThreadPool(WORKERS, new CustomizableThreadFactory("publication-"));
        for (int i = 0; i < WORKERS; i++) {
            workers.execute(this::drain);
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

    private void drain() {
        while (isRunning()) {
            try {
                if (publish()) {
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

    boolean publish() {
        var next = queue.claim();
        if (next.isEmpty()) {
            return false;
        }
        if (!queue.publish(next.get(), sink)) {
            log.warn("Publication lease expired before settlement");
        }
        return true;
    }
}

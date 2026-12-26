package com.auditflow.agent;

import com.auditflow.agent.collector.CommittableCollector;
import com.auditflow.agent.publish.IngestionPublisher;
import com.auditflow.common.interfaces.EventCollector;
import com.auditflow.common.model.AuditEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Poll loop: every configured collector gathers its new events and the
 * batch goes through the authenticated ingestion endpoint. Delivery is
 * at-least-once toward ingestion (a failed publish is retried on the next
 * poll via the collector's checkpoint) and deduplicated downstream by the
 * deterministic event ids + the Aurora sink's idempotent insert.
 */
@Component
public class AgentRunner {

    private static final Logger log = LoggerFactory.getLogger(AgentRunner.class);

    private final List<EventCollector> collectors;
    private final IngestionPublisher publisher;

    public AgentRunner(List<EventCollector> collectors, IngestionPublisher publisher) {
        this.collectors = collectors;
        this.publisher = publisher;
    }

    @Scheduled(fixedDelayString = "${agent.poll-ms:15000}")
    public void poll() {
        for (EventCollector collector : collectors) {
            try {
                // Drain a backlog promptly without starving the next collector.
                for (int page = 0; page < 20 && publisher.ready(); page++) {
                    if (!publisher.verifyEnrollment()) {
                        break;
                    }
                    List<AuditEvent> events = collector.collect();
                    // an empty batch (all rows filtered as noise) still moves the
                    // checkpoint and proves its period - nothing happened in it
                    var refused = publisher.publish(events);
                    if (refused.isEmpty()) {
                        break;
                    }
                    if (!(collector instanceof CommittableCollector committable)) {
                        break;
                    }
                    // Claim a period only after the broker has all of it, and forget
                    // the page only after the claim. A failure repeats both.
                    if (!publisher.record(committable.coverage(refused.get()))) {
                        break;
                    }
                    // Even a page containing only filtered rows must not advance
                    // while a binding has been withdrawn or cannot be revalidated.
                    if (!publisher.verifyEnrollment()) {
                        break;
                    }
                    committable.commit();
                    if (!committable.isBehind()) {
                        break;
                    }
                }
            } catch (Exception e) {
                log.warn("{}: collection failed - will retry next poll ({})",
                        collector.sourceName(), e.getClass().getSimpleName());
            }
        }
    }
}

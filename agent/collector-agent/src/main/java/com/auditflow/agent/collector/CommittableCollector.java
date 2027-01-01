package com.auditflow.agent.collector;

import com.auditflow.common.interfaces.EventCollector;

import java.time.Instant;
import java.util.List;

/**
 * An {@link EventCollector} whose read position only advances when the
 * runner confirms the collected batch was delivered - the seam that makes
 * agent delivery at-least-once instead of lossy.
 */
public interface CommittableCollector extends EventCollector {

    /**
     * What delivering the last collected batch proves. The same batch gives
     * the same claims, because the registry recognises a repetition by them.
     *
     * @param refused when each event happened that ingestion will never take
     */
    List<CoverageClaim> coverage(List<Instant> refused);

    /** Called by the runner after the last collected batch was published and its coverage recorded. */
    void commit();

    /** Another bounded page is waiting, even if the last one held only driver chatter. */
    default boolean isBehind() {
        return false;
    }
}

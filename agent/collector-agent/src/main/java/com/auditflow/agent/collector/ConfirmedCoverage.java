package com.auditflow.agent.collector;

import java.time.Instant;
import java.util.Optional;

/** What the registry already has about this source. */
public interface ConfirmedCoverage {

    /**
     * @return how far coverage was confirmed, or empty when the registry says that it never was
     * @throws IllegalStateException when it does not say. That is not the same as never
     */
    Optional<Instant> confirmedThrough();
}

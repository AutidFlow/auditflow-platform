package com.auditflow.ingestion.intake;

import com.auditflow.common.ratelimit.TokenBucketLimiter;
import com.auditflow.ingestion.intake.RefusedException.Limit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;

/**
 * Counts in this process only. The synthetic local profile has no database that
 * copies could share, so it is for one copy of intake.
 */
@Component
@Profile("local")
final class LocalLimits implements IntakeLimits {

    private static final Logger log = LoggerFactory.getLogger(LocalLimits.class);

    /** Far more tenants than one deployment has; it bounds what open mode can be made to remember. */
    private static final int MAX_TRACKED_TENANTS = 10_000;

    private final TokenBucketLimiter eventRate;
    private final boolean limitsRoom;
    private final PartitionBudget budget;

    LocalLimits(@Value("${audit.ingestion.tenant-rate-limit.events-per-second:2000}") double eventsPerSecond,
                @Value("${audit.ingestion.tenant-rate-limit.burst:20000}") long burst,
                @Value("${audit.ingestion.backlog.enabled:false}") boolean limitsRoom,
                @Value("${audit.ingestion.backlog.max-per-partition:8000}") long room,
                @Value("${audit.ingestion.max-in-flight:150}") int inFlight) {
        this.eventRate = new TokenBucketLimiter(burst, eventsPerSecond, MAX_TRACKED_TENANTS);
        this.limitsRoom = limitsRoom;
        this.budget = new PartitionBudget(room, Duration.ofSeconds(2), inFlight);
    }

    @Override
    public Claim admit(Map<String, Long> sizes, int permits, int submitted) {
        sizes.forEach((tenant, count) -> {
            TokenBucketLimiter.Decision decision = eventRate.tryAcquire(tenant, count);
            if (!decision.allowed()) {
                log.info("Refused {} event(s): {} is over its event rate", submitted, tenant);
                throw RefusedException.tooMany(Limit.CUSTOMER_RATE, submitted, decision.retryAfterSeconds());
            }
        });
        if (!limitsRoom) {
            return () -> { };
        }
        if (!budget.reserve(sizes, permits)) {
            throw RefusedException.tooMany(Limit.PARTITION_ROOM, submitted, 1);
        }
        return () -> budget.finished(sizes);
    }

    @Override
    public void beginReading() {
        budget.beginSample();
    }

    @Override
    public void read(long[] waiting) {
        budget.update(waiting, System.nanoTime());
    }
}

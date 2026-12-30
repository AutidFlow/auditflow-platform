package com.auditflow.ingestion.api;

import com.auditflow.ingestion.intake.Receipt;
import com.auditflow.ingestion.intake.RefusedException;
import com.auditflow.ingestion.intake.RefusedException.Limit;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;

/**
 * What happened to each event a source posted. One counter,
 * {@code auditflow.ingestion.events}, with one {@code result} tag - five
 * CloudWatch metrics in total:
 *
 * <ul>
 *   <li>{@code accepted} - Kafka has it, and the ledger says whose it is.</li>
 *   <li>{@code invalid} - malformed, or against one of the rules.</li>
 *   <li>{@code tenant_mismatch} - in a request that claimed another
 *       customer's id: a source trying to write somebody else's trail.</li>
 *   <li>{@code rate_limited} - its tenant was over its event rate.</li>
 *   <li>{@code publish_failed} - Kafka did not acknowledge it in time,
 *       the ledger could not take it, or too much was waiting for Kafka
 *       already. The alarm is on this one: a sustained rate means sources
 *       are holding on to evidence that the pipeline is not taking in.</li>
 * </ul>
 *
 * <p>Every event of a refused request counts. A request refused before its
 * events could be counted is one, the least it can have held. Requests that
 * a filter turned away (no token, too many from one address) are not here.
 *
 * <p>A second counter, {@code auditflow.ingestion.refused}, says why valid
 * events were refused. Its tag {@code limit} is one of {@link Limit}: seven more
 * CloudWatch metrics. The sources get no hint of it.
 *
 * <p>No {@code customerId} tag on purpose. Per-tenant volume is a question
 * the operator view already answers from the database, and a tag that grows
 * with the customer list is a CloudWatch bill that grows with it.
 */
@Component
class IngestionMetrics {

    private final Counter accepted;
    private final Counter invalid;
    private final Counter tenantMismatch;
    private final Counter rateLimited;
    private final Counter publishFailed;
    private final Map<Limit, Counter> byLimit = new EnumMap<>(Limit.class);

    /** All of them exist from the start, so an alarm sees zero and not "no data". */
    IngestionMetrics(MeterRegistry registry) {
        this.accepted = counter(registry, "accepted");
        this.invalid = counter(registry, "invalid");
        this.tenantMismatch = counter(registry, "tenant_mismatch");
        this.rateLimited = counter(registry, "rate_limited");
        this.publishFailed = counter(registry, "publish_failed");
        for (Limit limit : Limit.values()) {
            byLimit.put(limit, Counter.builder("auditflow.ingestion.refused")
                    .description("Audit events refused because a limit was reached or could not be checked")
                    .tag("limit", limit.name().toLowerCase(Locale.ROOT))
                    .register(registry));
        }
    }

    private static Counter counter(MeterRegistry registry, String result) {
        return Counter.builder("auditflow.ingestion.events")
                .description("Audit events posted to the ingestion endpoints, by outcome")
                .tag("result", result)
                .register(registry);
    }

    void answered(Receipt receipt) {
        accepted.increment(receipt.accepted());
        invalid.increment(receipt.rejected().size());
    }

    void refused(RefusedException refusal) {
        Counter counter = switch (refusal.reason()) {
            case MALFORMED, TOO_LARGE -> invalid;
            case TENANT_MISMATCH -> tenantMismatch;
            case RATE_LIMITED -> rateLimited;
            case NOT_STORED -> publishFailed;
        };
        counter.increment(refusal.events());
        if (refusal.limit() != null) {
            byLimit.get(refusal.limit()).increment(refusal.events());
        }
    }
}

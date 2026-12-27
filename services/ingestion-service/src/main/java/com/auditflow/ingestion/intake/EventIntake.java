package com.auditflow.ingestion.intake;

import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.Identifiers;
import com.auditflow.common.ratelimit.TokenBucketLimiter;
import com.auditflow.common.sql.SqlRedactor;
import com.auditflow.ingestion.intake.Receipt.Rejection;
import com.auditflow.ingestion.intake.RefusedException.Reason;
import com.auditflow.ingestion.intake.Submission.Unreadable;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Decides what becomes evidence. Everything accepted here ends up in a
 * bucket where nothing can be deleted for a year, so what must not be stored
 * has to be stopped here.
 *
 * <p>Each event gets its own answer: one that breaks a rule is handed back
 * with the reason, and the others are stored. Three things refuse the
 * request as a whole: an event that claims another tenant, a tenant over its
 * rate, and Kafka not having acknowledged everything or the ledger not having
 * it on record.
 */
@Component
public class EventIntake {

    public static final int MAX_BATCH_EVENTS = 500;

    private static final Logger log = LoggerFactory.getLogger(EventIntake.class);

    /**
     * How far ahead of our clock a source's may be. A little is normal. An
     * event dated next week is a broken clock, or somebody putting evidence
     * where the report on today will not look.
     */
    private static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);

    /** Far more tenants than one deployment has; it bounds what open mode can be made to remember. */
    private static final int MAX_TRACKED_TENANTS = 10_000;

    private final Validator validator;
    private final EventPublisher publisher;
    private final Duration maxAge;
    private final TokenBucketLimiter eventRate;
    private final Optional<KafkaBacklog> backlog;
    private final Optional<AcceptedLedger> ledger;

    EventIntake(Validator validator, EventPublisher publisher,
                @Value("${audit.ingestion.max-age:400d}") Duration maxAge,
                @Value("${audit.ingestion.tenant-rate-limit.events-per-second:2000}") double eventsPerSecond,
                @Value("${audit.ingestion.tenant-rate-limit.burst:20000}") long burst,
                Optional<KafkaBacklog> backlog, Optional<AcceptedLedger> ledger) {
        this.backlog = backlog;
        this.ledger = ledger;
        this.validator = validator;
        this.publisher = publisher;
        this.maxAge = maxAge;
        this.eventRate = new TokenBucketLimiter(burst, eventsPerSecond, MAX_TRACKED_TENANTS);
    }

    /**
     * In-process callers have no HTTP body occupying the shared buffer pool.
     */
    Receipt accept(Source source, List<? extends Submission> submissions) {
        return accept(source, submissions, 1, null);
    }

    /**
     * Takes in the events of one request. When this returns, Kafka has every
     * event the receipt does not list as rejected, and the ledger says whose they are.
     *
     * @param permits request body capacity still held during a possible partition wait
     * @param credential what proved the source, or null in open mode
     * @throws RefusedException when the request is refused as a whole. Sending all of it again
     *                          is safe whatever had been stored by then: an event id counts once
     */
    public Receipt accept(Source source, List<? extends Submission> submissions, int permits,
                          @Nullable String credential) {
        Instant now = Instant.now();
        List<AuditEvent> events = new ArrayList<>(submissions.size());
        List<Rejection> rejected = new ArrayList<>();
        for (int i = 0; i < submissions.size(); i++) {
            Submission submission = submissions.get(i);
            if (submission instanceof IngestEventRequest event) {
                source.checkOwnership(event.customerId(), event.sourceId(), submissions.size());
                Map<String, String> problems = problems(event, now);
                if (problems.isEmpty()) {
                    events.add(toAuditEvent(event, source, now));
                } else {
                    String eventId = Identifiers.isValid(event.eventId()) ? event.eventId() : null;
                    rejected.add(new Rejection(i, eventId, Submission.invalid(problems)));
                }
            } else if (submission instanceof Unreadable unreadable) {
                rejected.add(new Rejection(i, null, unreadable.problem()));
            }
        }
        // Authenticate the whole request before spending quota or joining
        // the partition queue. A refusal never reveals the queue depth.
        Map<String, Long> sizes = events.stream().collect(
                Collectors.groupingBy(AuditEvent::getCustomerId, Collectors.counting()));
        refuseOverRate(sizes, submissions.size());
        if (backlog.isPresent() && !backlog.get().reserve(sizes, permits)) {
            throw new RefusedException(Reason.RATE_LIMITED, submissions.size(), 1,
                    "too many events; try again in 1 s");
        }
        try {
            if (!store(events, credential)) {
                throw RefusedException.notStored(submissions.size(), "the events could not be stored; send the request again");
            }
        } finally {
            backlog.ifPresent(guard -> guard.finished(sizes));
        }
        return new Receipt(events.size(), rejected);
    }

    private boolean store(List<AuditEvent> events, @Nullable String credential) {
        if (events.isEmpty() || ledger.isEmpty()) {
            return publisher.append(events).isPresent();
        }
        // Read before sending, and again before the entry is made. If the topic is replaced in
        // between, nobody can say which of the two has the events, and both count from 0.
        String topicId = ledger.get().topicId();
        return topicId != null && publisher.append(events)
                .filter(batches -> ledger.get().record(credential, topicId, batches)).isPresent();
    }

    /**
     * All tenants share one topic. The request limit in front of us counts
     * addresses, and a batch is one request, so without this a single tenant
     * could keep enrichment busy for everybody.
     */
    private void refuseOverRate(Map<String, Long> sizes, int submitted) {
        sizes.forEach((tenant, count) -> {
            TokenBucketLimiter.Decision decision = eventRate.tryAcquire(tenant, count);
            if (!decision.allowed()) {
                log.info("Refused {} event(s): {} is over its event rate", submitted, tenant);
                throw new RefusedException(Reason.RATE_LIMITED, submitted, decision.retryAfterSeconds(),
                        "too many events; try again in " + decision.retryAfterSeconds() + " s");
            }
        });
    }

    /** Field name to what is wrong with it; empty for an event that may be stored. */
    private Map<String, String> problems(IngestEventRequest event, Instant now) {
        Map<String, String> problems = new TreeMap<>();
        for (ConstraintViolation<IngestEventRequest> violation : validator.validate(event)) {
            // Two complaints about one field come in no particular order.
            // Always reporting the same one keeps the answer repeatable.
            problems.merge(violation.getPropertyPath().toString(), violation.getMessage(),
                    (one, other) -> one.compareTo(other) < 0 ? one : other);
        }
        Instant occurredAt = event.occurredAt();
        if (occurredAt != null && occurredAt.isAfter(now.plus(MAX_CLOCK_SKEW))) {
            problems.put("occurredAt", "is in the future");
        } else if (occurredAt != null && occurredAt.isBefore(now.minus(maxAge))) {
            // The nightly purge would delete it hours after we called it stored.
            problems.put("occurredAt", "is more than " + maxAge.toDays() + " days ago, longer than events are kept");
        }
        return problems;
    }

    private static AuditEvent toAuditEvent(IngestEventRequest event, Source source, Instant now) {
        return AuditEvent.builder()
                .eventId(event.eventId())
                .customerId(event.customerId())
                .sourceId(source.sourceId())
                .userId(event.userId())
                .sessionId(event.sessionId())
                .type(event.type())
                .resource(event.resource())
                .action(event.action())
                // Here and not in enrichment: a topic is storage too.
                .query(SqlRedactor.ANY.redact(event.query()))
                .ipAddress(event.ipAddress())
                .userAgent(event.userAgent())
                .timestamp(event.occurredAt() == null ? now : event.occurredAt())
                .arrivalTimestamp(event.occurredAt() == null)
                .build();
    }
}

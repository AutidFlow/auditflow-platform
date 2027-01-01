package com.auditflow.ingestion.intake;

import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.Identifiers;
import com.auditflow.common.sql.SqlRedactor;
import com.auditflow.ingestion.intake.Receipt.Rejection;
import com.auditflow.ingestion.intake.Submission.Unreadable;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.jspecify.annotations.Nullable;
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

    /**
     * How far ahead of our clock a source's may be. A little is normal. An
     * event dated next week is a broken clock, or somebody putting evidence
     * where the report on today will not look.
     */
    private static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);

    private final Validator validator;
    private final EventPublisher publisher;
    private final Duration maxAge;
    private final IntakeLimits limits;
    private final Optional<AcceptedLedger> ledger;

    EventIntake(Validator validator, EventPublisher publisher,
                @Value("${audit.ingestion.max-age:400d}") Duration maxAge,
                IntakeLimits limits, Optional<AcceptedLedger> ledger) {
        this.limits = limits;
        this.ledger = ledger;
        this.validator = validator;
        this.publisher = publisher;
        this.maxAge = maxAge;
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
        try (var claim = limits.admit(sizes, permits, submissions.size())) {
            if (!store(events, credential)) {
                throw RefusedException.notStored(null, submissions.size(), "the events could not be stored; send the request again");
            }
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

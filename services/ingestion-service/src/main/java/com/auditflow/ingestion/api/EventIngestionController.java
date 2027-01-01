package com.auditflow.ingestion.api;

import com.auditflow.common.web.ApiError;
import com.auditflow.ingestion.intake.EventIntake;
import com.auditflow.ingestion.intake.Receipt;
import com.auditflow.ingestion.intake.Source;
import com.auditflow.ingestion.intake.Submission;
import com.auditflow.ingestion.security.IngestTokenFilter;
import org.jspecify.annotations.Nullable;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.InputStream;
import java.util.List;
import java.util.function.Function;

/**
 * Where sources post their events, one or up to 500 at a time. The two
 * endpoints differ in the shape of the body and of the answer and in nothing
 * else: one event is a batch of one.
 *
 * <p>A success means Kafka has the events and the ledger says so.
 * Anything else means the source still owns them: 503 and 429 say when to
 * send the same request again, which is always safe.
 */
@RestController
@RequestMapping(path = "/api/v1/events", consumes = MediaType.APPLICATION_JSON_VALUE)
class EventIngestionController {

    private final InFlight inFlight;
    private final EventIntake intake;
    private final IngestionMetrics metrics;

    EventIngestionController(InFlight inFlight, EventIntake intake, IngestionMetrics metrics) {
        this.inFlight = inFlight;
        this.intake = intake;
        this.metrics = metrics;
    }

    /** 202 without a body when the event is stored, 400 with what is wrong with it when it cannot be. */
    @PostMapping
    ResponseEntity<ApiError> one(@RequestAttribute(IngestTokenFilter.SOURCE_ATTRIBUTE) Source source,
                                 @RequestHeader(name = IngestTokenFilter.TOKEN_HEADER, required = false) @Nullable String credential,
                                 InputStream body) {
        Receipt receipt = receive(source, credential, body, EventReader.MAX_EVENT_BYTES, EventReader::one);
        return receipt.rejected().isEmpty()
                ? ResponseEntity.accepted().build()
                : ResponseEntity.badRequest().body(receipt.rejected().get(0).problem());
    }

    /**
     * 200 with a {@link Receipt}, also when some or all of the events were
     * rejected: the others are stored, and sending a rejected one again
     * changes nothing.
     */
    @PostMapping("/batch")
    Receipt batch(@RequestAttribute(IngestTokenFilter.SOURCE_ATTRIBUTE) Source source,
                  @RequestHeader(name = IngestTokenFilter.TOKEN_HEADER, required = false) @Nullable String credential,
                  InputStream body) {
        return receive(source, credential, body, EventReader.MAX_BATCH_BYTES, EventReader::batch);
    }

    private Receipt receive(Source source, @Nullable String credential, InputStream body, int maxBytes,
                            Function<InputStream, List<Submission>> reader) {
        try (InFlight.Slot slot = inFlight.enter(source)) {
            var submissions = reader.apply(slot.read(body, maxBytes));
            if (submissions.stream().anyMatch(Submission.Unreadable.class::isInstance)) {
                EventReader.verifyOwnership(slot.replay(), source, submissions.size());
            }
            slot.discardBody();
            Receipt receipt = intake.accept(source, submissions, slot.permits(), credential);
            metrics.answered(receipt);
            return receipt;
        }
    }
}

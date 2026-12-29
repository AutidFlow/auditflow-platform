package com.auditflow.ingestion.api;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.ratelimit.TokenBucketLimiter;
import com.auditflow.ingestion.intake.Source;
import com.auditflow.ingestion.security.IngestTokenFilter;
import com.auditflow.ingestion.security.SourceAuthority;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectReader;

import java.io.IOException;
import java.io.InputStream;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Collector preflight and the period it has delivered. The filter verifies all
 * three binding assertions before any log is read. Coverage goes to the source
 * the credential proves. No field of a claim can name another one.
 */
@RestController
class EnrollmentController {

    private static final int MAX_CLAIM_BYTES = 1024;
    /** The database judges a claim. This only keeps out what no driver can send to it. */
    private static final Instant LAST_TIME = Instant.parse("9999-01-01T00:00:00Z");
    /** Far more sources than one deployment has. */
    private static final int MAX_TRACKED_SOURCES = 10_000;
    private static final ObjectReader CLAIM = AuditJson.mapper().rebuild()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build()
            .readerFor(Claim.class);

    private final SourceAuthority authority;
    private final TokenBucketLimiter rate;
    private final Duration bodyTimeout;
    private final Set<String> inProgress = ConcurrentHashMap.newKeySet();

    EnrollmentController(SourceAuthority authority,
                         @Value("${audit.ingestion.coverage-rate-limit.requests-per-second:10}") double requestsPerSecond,
                         @Value("${audit.ingestion.coverage-rate-limit.burst:100}") long burst,
                         @Value("${audit.ingestion.body-timeout:20s}") Duration bodyTimeout) {
        this.authority = authority;
        this.bodyTimeout = bodyTimeout;
        this.rate = new TokenBucketLimiter(burst, requestsPerSecond, MAX_TRACKED_SOURCES);
    }

    record Claim(Instant from, Instant to, @Nullable String reason) {
    }

    /** @param confirmedThrough null when nothing was ever recorded, and then it says so instead of leaving it out */
    @JsonInclude(JsonInclude.Include.ALWAYS)
    record Coverage(@Nullable Instant confirmedThrough) {
    }

    @GetMapping("/api/v1/source/verify")
    ResponseEntity<Void> verify(@RequestAttribute(IngestTokenFilter.SOURCE_ATTRIBUTE) Source source) {
        return source.mysqlInstance() == null ? ResponseEntity.status(403).build()
                : ResponseEntity.noContent().header("Cache-Control", "no-store").build();
    }

    @GetMapping("/api/v1/source/coverage")
    ResponseEntity<Coverage> coverage(@RequestAttribute(IngestTokenFilter.SOURCE_ATTRIBUTE) Source source,
                                      @RequestHeader(IngestTokenFilter.TOKEN_HEADER) String credential) {
        return answer(source, () -> authority.confirmedThrough(source, credential));
    }

    @PostMapping(path = "/api/v1/source/coverage", consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<Coverage> record(@RequestAttribute(IngestTokenFilter.SOURCE_ATTRIBUTE) Source source,
                                    @RequestHeader(IngestTokenFilter.TOKEN_HEADER) String credential,
                                    InputStream body) {
        return answer(source, () -> {
            Claim claim = read(body);
            return authority.recordCoverage(source, credential, claim.from(), claim.to(), claim.reason());
        });
    }

    private Claim read(InputStream body) {
        try {
            byte[] json = new BodyReader(body, bodyTimeout).next(MAX_CLAIM_BYTES + 1);
            if (json.length > MAX_CLAIM_BYTES) {
                throw new ResponseStatusException(HttpStatus.CONTENT_TOO_LARGE, "a claim has at most " + MAX_CLAIM_BYTES + " bytes");
            }
            Claim claim = CLAIM.readValue(json);
            if (claim != null && claim.from() != null && claim.to() != null
                    && !claim.from().isBefore(Instant.EPOCH) && !claim.from().isAfter(claim.to())
                    && claim.to().isBefore(LAST_TIME)) {
                return claim;
            }
        } catch (JacksonException e) {
            // answered below, without repeating any of it
        } catch (IOException e) {
            throw new ResponseStatusException(HttpStatus.REQUEST_TIMEOUT, "the claim did not arrive; send it again");
        }
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                "send one JSON object with from, to and optionally reason, where from and to are ISO-8601 times in order");
    }

    private interface Decision {
        @Nullable Instant make() throws SQLException;
    }

    /**
     * What the database says about a failure stays here. Only its kind is for the source.
     *
     * <p>The database lets one claim of a source in at a time. The others would
     * wait there with a connection each, so they are turned away here, before
     * a claim is read. A source that never sends the end of one waits alone.
     */
    private ResponseEntity<Coverage> answer(Source source, Decision decision) {
        if (source.mysqlInstance() == null) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "only a database source can confirm coverage");
        }
        if (!inProgress.add(source.sourceId())) {
            throw tooMany("another coverage request of this source is in progress");
        }
        try {
            if (!rate.tryAcquire(source.sourceId()).allowed()) {
                throw tooMany("too many coverage requests");
            }
            return ResponseEntity.ok().header("Cache-Control", "no-store").body(new Coverage(decision.make()));
        } catch (SQLException e) {
            String state = e.getSQLState() == null ? "" : e.getSQLState();
            throw switch (state) {
                case "42501" -> new ResponseStatusException(HttpStatus.FORBIDDEN, "no active database source for this credential");
                case "22023" -> new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "the period or its reason is not valid, or it ends in the future");
                default -> new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "coverage unavailable");
            };
        } finally {
            inProgress.remove(source.sourceId());
        }
    }

    private static ResponseStatusException tooMany(String reason) {
        return new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, reason + "; try again later");
    }
}

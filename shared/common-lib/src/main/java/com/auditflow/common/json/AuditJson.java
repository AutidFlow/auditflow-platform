package com.auditflow.common.json;

import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * The one JSON form of the domain model: what travels on Kafka, what is
 * locked in the S3 evidence bucket, and what the seed-rules file is read as.
 *
 * <p>There used to be two. Kafka records went through spring-kafka's own
 * mapper, which wrote {@code timestamp} as decimal seconds, and evidence
 * went through whichever mapper Spring Boot had configured, which wrote
 * ISO-8601. Same event, two shapes, and neither chosen on purpose. Evidence
 * in particular is hashed when it is stored, so its bytes must depend
 * on this class and nothing else - not on a Boot default that moves with an
 * upgrade.
 *
 * <p>Reading stays liberal: a timestamp in either old form is accepted, and
 * an unknown field is ignored, so a producer one version ahead or behind
 * during a rolling deploy does not dead-letter anyone's events.
 */
public final class AuditJson {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .disable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            // most events lack most optional fields, and evidence is kept for years
            .changeDefaultPropertyInclusion(inclusion -> inclusion.withValueInclusion(JsonInclude.Include.NON_NULL))
            .build();

    private AuditJson() {
    }

    /** Immutable and thread-safe, like every Jackson 3 mapper. */
    public static JsonMapper mapper() {
        return MAPPER;
    }
}

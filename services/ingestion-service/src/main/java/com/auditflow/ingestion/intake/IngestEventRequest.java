package com.auditflow.ingestion.intake;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.Identifiers;
import com.auditflow.common.sql.SqlRedactor;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.time.Instant;

/**
 * One audit event as a source sends it. Kept apart from
 * {@link com.auditflow.common.model.AuditEvent} so the public contract can
 * change at another pace than the internal model.
 *
 * <p>The rules are what every step after this one can hold: the lengths are
 * those of the columns, and the text is text that Postgres and UTF-8 can
 * represent. Without them the source is told "safely stored" about an event
 * that then fails at the database, is retried while its partition waits, and
 * ends in the dead-letter topic. A 400 is something the source can act on.
 *
 * @param eventId    the source's own id for it. Sending the same id again stores nothing twice, so a source
 *                   that got no answer can simply repeat itself
 * @param customerId the tenant, which has to be the one the token belongs to
 * @param query      the statement, for a database event. Its values are replaced with {@code ?} before
 *                   anything is stored: see {@link SqlRedactor}
 * @param sourceId   optional assertion, checked against the authenticated source
 * @param rawLog     retained only to reject nonempty raw input with a safe field error
 * @param occurredAt when it happened at the source, ISO-8601; left out, it is the time of arrival. The two
 *                   differ most when the evidence matters most: a collector catching up after an outage
 *                   would otherwise stamp an hour of history with the minute it caught up, and reports are
 *                   cut by this time
 */
public record IngestEventRequest(
        @NotNull @Pattern(regexp = Identifiers.REGEX, message = NOT_AN_ID) String eventId,
        @NotNull @Pattern(regexp = Identifiers.REGEX, message = NOT_AN_ID) String customerId,
        @Pattern(regexp = Identifiers.REGEX, message = NOT_AN_ID) String sourceId,
        @Size(max = 64) @Pattern(regexp = LINE, message = NOT_A_LINE) String userId,
        @Size(max = 64) @Pattern(regexp = LINE, message = NOT_A_LINE) String sessionId,
        @NotNull EventType type,
        @Size(max = 512) @Pattern(regexp = LINE, message = NOT_A_LINE) String resource,
        @Size(max = 128) @Pattern(regexp = LINE, message = NOT_A_LINE) String action,
        @Size(max = 4000) @Pattern(regexp = TEXT, message = NOT_TEXT) String query,
        @Size(max = 45) @Pattern(regexp = LINE, message = NOT_A_LINE) String ipAddress,
        @Size(max = 512) @Pattern(regexp = LINE, message = NOT_A_LINE) String userAgent,
        @Size(max = 0, message = "raw logs are not accepted") String rawLog,
        Instant occurredAt
) implements Submission {

    private static final String NOT_AN_ID = "must be " + Identifiers.DESCRIPTION;

    /**
     * Text anything can store. The NUL is Postgres' one forbidden character.
     * Half a surrogate pair, which JSON can spell as an escape, is not a
     * character at all and cannot be written as UTF-8.
     */
    private static final String TEXT = "[^\\x00\\p{Cs}]*";
    private static final String NOT_TEXT = "must not contain a NUL or half a surrogate pair";

    /**
     * Text that will be read as one line of a log, a table or a CSV file. A
     * line break in it would forge the next line, and the characters that
     * switch the direction of writing make it read as something it is not.
     */
    private static final String LINE = "[^\\p{Cc}\\p{Cs}\\u202A-\\u202E\\u2066-\\u2069]*";
    private static final String NOT_A_LINE =
            "must be one line, without control characters or characters that change the direction of text";
}

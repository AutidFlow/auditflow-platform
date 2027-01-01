package com.auditflow.ingestion.api;

import com.auditflow.ingestion.intake.IngestEventRequest;
import com.auditflow.ingestion.intake.RefusedException;
import com.auditflow.ingestion.intake.RefusedException.Reason;
import com.auditflow.ingestion.intake.Submission;
import com.auditflow.ingestion.intake.Submission.Unreadable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

class EventReaderTest {

    @Test
    void oneEventIsRead() {
        List<Submission> events = EventReader.one(body("""
                {"eventId": "evt-1", "customerId": "acme", "type": "AUTH_EVENT",
                 "occurredAt": "2026-09-01T12:00:00+02:00", "aFieldFromTheFuture": {"nested": [1, 2]}}
                """));

        assertThat(events).singleElement().isInstanceOfSatisfying(IngestEventRequest.class, event -> {
            assertThat(event.eventId()).isEqualTo("evt-1");
            assertThat(event.occurredAt()).isEqualTo(Instant.parse("2026-09-01T10:00:00Z"));
        });
    }

    /** The parser has to find its way out of a broken element, however deep in it the problem was. */
    @Test
    void anElementThatIsNotAnEventDoesNotTakeItsNeighboursAlong() {
        List<Submission> events = EventReader.batch(body("""
                [{"eventId": "evt-0"},
                 {"eventId": "evt-1", "type": "NO_SUCH_TYPE", "extra": [{"a": [1]}]},
                 {"eventId": {"$ne": [1, {"x": 2}]}, "type": "API_CALL"},
                 null, 5, "evt", "", [], [{"eventId": "evt-7"}],
                 {"eventId": "evt-9"}]
                """));

        assertThat(events).hasSize(10);
        assertThat(events.get(0)).isInstanceOf(IngestEventRequest.class);
        assertThat(fields(events.get(1))).containsOnlyKeys("type");
        assertThat(fields(events.get(1)).get("type")).startsWith("must be one of [DATABASE_QUERY, ");
        assertThat(fields(events.get(2))).containsExactly(Map.entry("eventId", "must be text"));
        assertThat(events.subList(3, 9)).allSatisfy(element ->
                assertThat(((Unreadable) element).problem().message()).isEqualTo("an event is a JSON object"));
        assertThat(((IngestEventRequest) events.get(9)).eventId()).isEqualTo("evt-9");
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"yesterday\"", "\"2026-09-01\"", "\"\"", "\" \"", "true", "{}", "[]", "-1e40",
            "99999999999999999999999999", "\"+9999999999-12-31T23:59:59Z\""})
    void aTimeThatIsNoTimeIsAProblemOfThatField(String occurredAt) {
        List<Submission> events = EventReader.batch(body("[{\"occurredAt\": " + occurredAt + "}, {}]"));

        assertThat(fields(events.get(0)))
                .containsExactly(Map.entry("occurredAt", "must be an ISO-8601 time, for example 2026-09-01T12:00:00Z"));
        assertThat(events.get(1)).isInstanceOf(IngestEventRequest.class);
    }

    /** Enum constants have numbers too, and they change when somebody sorts the list. */
    @ParameterizedTest
    @ValueSource(strings = {"2", "\"2\"", "\"\"", "\"auth_event\""})
    void aTypeIsOneOfTheNames(String type) {
        assertThat(fields(EventReader.one(body("{\"type\": " + type + "}")).get(0))).containsOnlyKeys("type");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "``", "` `", "{", "not json", "{}{}", "{} x", "{\"eventId\": \"a\nb\"}", "{\"eventId\": \"a\""})
    void aBodyThatIsNotOneJsonValueIsRefused(String json) {
        assertMalformed(() -> EventReader.one(body(json)), "send one event, as a JSON object");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "``", "{}", "null", "[]", "[", "[{}", "[{},", "[{},]", "[{}] x", "[{}][{}]", "[{\"eventId\": "})
    void aBodyThatIsNotAnArrayOfEventsIsRefused(String json) {
        assertMalformed(() -> EventReader.batch(body(json)), "send a JSON array of 1 to 500 events");
    }

    @Test
    void aBatchHoldsUpToFiveHundredEvents() {
        assertThat(EventReader.batch(body(Collections.nCopies(500, "{}").toString()))).hasSize(500);
        assertMalformed(() -> EventReader.batch(body(Collections.nCopies(501, "{}").toString())),
                "send a JSON array of 1 to 500 events");
    }

    private static Map<String, String> fields(Submission submission) {
        return ((Unreadable) submission).problem().fields();
    }

    private static void assertMalformed(Runnable reading, String expected) {
        assertThatExceptionOfType(RefusedException.class).isThrownBy(reading::run)
                .withMessage(expected)
                .satisfies(e -> assertThat(e.reason()).isEqualTo(Reason.MALFORMED));
    }

    private static InputStream body(String json) {
        return new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8));
    }
}

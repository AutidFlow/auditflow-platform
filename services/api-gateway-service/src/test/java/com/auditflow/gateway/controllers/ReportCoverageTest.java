package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** What a report may claim about its own period, from the ledger to the last byte. */
class ReportCoverageTest extends DatabaseTest {

    private static final Instant FROM = Instant.parse("2026-08-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-09-01T00:00:00Z");
    private static final Instant BEFORE = day(-10);
    private static final Instant AFTER = day(40);

    /** Midnight UTC, so many days into the period. */
    private static Instant day(int days) {
        return FROM.plusSeconds(days * 86_400L);
    }

    private ResultActions summary(String customer) throws Exception {
        return mockMvc.perform(as(customer, get("/api/v1/reports/soc2/summary"))
                .param("from", FROM.toString()).param("to", TO.toString())).andExpect(status().isOk());
    }

    private void source(String id, String customer, String kind, Instant enrolled, Instant retired) {
        boolean mysql = kind.equals("mysql");
        insert("ingestion_sources", "source_id", id, "customer_id", customer, "kind", kind, "approval_ref", "A",
                "mysql_instance", mysql ? UUID.randomUUID() : null, "dedicated", mysql,
                "enrolled_at", enrolled, "retired_at", retired);
    }

    private void span(String source, String customer, int number, Instant from, Instant to, String reason) {
        span(source, customer, number, from, from, to, reason);
    }

    private void span(String source, String customer, int number, Instant claimed, Instant from, Instant to, String reason) {
        insert("source_coverage", "customer_id", customer, "source_id", source, "span", number, "claimed_from", claimed,
                "covered_from", from, "covered_to", to, "opened_because", reason, "confirmed_at", to);
    }

    /** One database that covers the whole period and more, all of it stored. */
    private void covered(String customer) {
        source(customer + "-db", customer, "mysql", BEFORE, null);
        span(customer + "-db", customer, 1, BEFORE, AFTER, "FIRST_ENROLLMENT");
    }

    @Test
    void aPeriodThatEverySourceCoveredAndThatIsStoredIsComplete() throws Exception {
        covered("acme");

        summary("acme")
                .andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(TO.toString()))
                .andExpect(jsonPath("$.coverage.sources[0].sourceId").value("acme-db"))
                .andExpect(jsonPath("$.coverage.sources[0].kind").value("mysql"));
        // the same database says nothing about a customer without a source
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty())
                .andExpect(jsonPath("$.coverage.sourceCount").value(0));
    }

    @Test
    void aBreakBetweenTwoSpansIsAGapWithItsReason() throws Exception {
        source("acme-db", "acme", "mysql", BEFORE, null);
        span("acme-db", "acme", 1, BEFORE, day(10), "FIRST_ENROLLMENT");
        span("acme-db", "acme", 2, day(12), day(20), "CHECKPOINT_LOST");
        // dated inside the span before it, and one that nobody can date
        span("acme-db", "acme", 3, day(18), day(20), day(25), "EVENTS_REFUSED");
        span("acme-db", "acme", 4, day(25), AFTER, "LOG_REPLACED");
        // before and after the period
        source("acme-old", "acme", "mysql", BEFORE, null);
        span("acme-old", "acme", 1, BEFORE.minusSeconds(60), BEFORE, "FIRST_ENROLLMENT");
        span("acme-old", "acme", 2, day(-1), AFTER, "RECORDING_OFF");
        span("acme-old", "acme", 3, AFTER.plusSeconds(60), AFTER.plusSeconds(120), "LEDGER_BEHIND");
        covered("other-co");

        summary("acme")
                .andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(day(10).toString()))
                .andExpect(jsonPath("$.coverage.sources[0].sourceId").value("acme-db"))
                .andExpect(jsonPath("$.coverage.sources[0].status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.sources[0].gapCount").value(3))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[*].from").value(equalTo(
                        List.of(day(10).toString(), day(18).toString(), day(25).toString()))))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[*].to").value(equalTo(
                        List.of(day(12).toString(), day(20).toString(), day(25).toString()))))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[*].reason").value(equalTo(
                        List.of("CHECKPOINT_LOST", "EVENTS_REFUSED", "LOG_REPLACED"))))
                .andExpect(jsonPath("$.coverage.sources[1].status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.sources[1].gapCount").value(0));
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.sources[*].sourceId").value(equalTo(List.of("other-co-db"))));
    }

    /** Both ends of a gap belong to it, and a first page can already begin with a loss. */
    @ParameterizedTest
    @CsvSource({"31,33", "-3,0", "0,0"})
    void aGapThatOnlyTouchesThePeriodCounts(int gapFrom, int gapTo) throws Exception {
        source("acme-db", "acme", "mysql", BEFORE, null);
        span("acme-db", "acme", 1, BEFORE, day(gapFrom), "FIRST_ENROLLMENT");
        span("acme-db", "acme", 2, day(gapTo), AFTER, "CHECKPOINT_LOST");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"));
    }

    @Test
    void aFirstSpanThatBeginsWithALossIsAKnownBreak() throws Exception {
        source("acme-db", "acme", "mysql", BEFORE, null);
        span("acme-db", "acme", 1, day(3), AFTER, "EVENTS_REFUSED");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[0].from").value(day(3).toString()))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[0].to").value(day(3).toString()));
    }

    /** Two losses that touch are one gap, also when the first span has both. A log that is still off has no end yet. */
    @Test
    void aGapWithinTheFirstSpanAndOneThatIsStillOpenCount() throws Exception {
        source("acme-db", "acme", "mysql", BEFORE, null);
        span("acme-db", "acme", 1, day(3), day(5), day(9), "EVENTS_REFUSED");
        span("acme-db", "acme", 2, day(9), day(9), "RECORDING_OFF");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.gapCount").value(2))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[*].from").value(equalTo(List.of(day(3).toString(), day(9).toString()))))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[*].to").value(equalTo(List.of(day(5).toString(), day(9).toString()))));
    }

    /** A source that no longer runs still has to answer for the period it broke in. */
    @Test
    void aGapCountsWhenItsSourceWasNotActiveInThePeriod() throws Exception {
        covered("acme");
        source("acme-late", "acme", "mysql", day(33), null);
        span("acme-late", "acme", 1, day(33), day(34), "FIRST_ENROLLMENT");
        span("acme-late", "acme", 2, day(30), day(34), AFTER, "EVENTS_REFUSED");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.sources[0].sourceId").value("acme-late"));
    }

    /** Years of spans around the period change nothing in it, unless a later one says that it lost something from then. */
    @Test
    void onlyTheSpansThatTouchThePeriodCount() throws Exception {
        source("acme-db", "acme", "mysql", BEFORE, null);
        for (int i = 1; i <= 5; i++) {
            span("acme-db", "acme", i, day(-10 + i), day(-10 + i).plusSeconds(60), i == 1 ? "FIRST_ENROLLMENT" : "RECORDING_OFF");
        }
        span("acme-db", "acme", 6, day(4), day(34), "LOG_REPLACED"); // the gap before it began long before the period
        for (int i = 7; i <= 12; i++) {
            span("acme-db", "acme", i, day(28 + i), day(28 + i).plusSeconds(60), "RECORDING_OFF");
        }
        summary("acme").andExpect(jsonPath("$.coverage.sources[0].gapCount").value(1))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[0].from").value(day(-5).plusSeconds(60).toString()))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[0].to").value(day(4).toString()))
                .andExpect(jsonPath("$.coverage.sources[0].coveredFrom").value(day(4).toString()))
                .andExpect(jsonPath("$.coverage.sources[0].coveredThrough").value(TO.toString()));

        span("acme-db", "acme", 13, day(20), day(50), day(51), "EVENTS_REFUSED");
        span("acme-db", "acme", 14, day(-3), day(51), day(52), "TIMES_UNCERTAIN");
        span("acme-db", "acme", 15, day(45), day(52), day(53), "EVENTS_REFUSED");
        summary("acme").andExpect(jsonPath("$.coverage.sources[0].gapCount").value(3))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[*].from").value(equalTo(
                        List.of(day(-5).plusSeconds(60).toString(), day(20).toString(), day(-3).toString()))))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[*].to").value(equalTo(
                        List.of(day(4).toString(), day(50).toString(), day(51).toString()))));
    }

    /** What ends before the period or starts after it is no part of it, however many spans there are. */
    @Test
    void aPeriodBetweenAllSpansHasNothingButItsGap() throws Exception {
        source("acme-db", "acme", "mysql", BEFORE, null);
        span("acme-db", "acme", 1, BEFORE, day(-5), "FIRST_ENROLLMENT");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.gapCount").value(0));
        span("acme-db", "acme", 2, day(40), day(41), "CHECKPOINT_LOST");
        span("acme-db", "acme", 3, day(42), day(43), "CHECKPOINT_LOST");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.gapCount").value(1))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[0].from").value(day(-5).toString()))
                .andExpect(jsonPath("$.coverage.sources[0].gaps[0].to").value(day(40).toString()))
                .andExpect(jsonPath("$.coverage.sources[0].coveredFrom").isEmpty());
    }

    /** None of these is known to have lost anything, and none can prove that it did not. */
    @ParameterizedTest
    @ValueSource(strings = {"api", "never started", "enrolled later", "retired"})
    void whatCannotBeProvenIsUnverified(String situation) throws Exception {
        covered("acme"); // one good source does not vouch for another
        Instant proven = switch (situation) {
            case "api" -> {
                source("acme-x", "acme", "api", BEFORE, null);
                yield null;
            }
            case "never started" -> {
                source("acme-x", "acme", "mysql", BEFORE, null);
                yield null;
            }
            case "enrolled later" -> {
                source("acme-x", "acme", "mysql", day(5), null);
                span("acme-x", "acme", 1, day(5), AFTER, "FIRST_ENROLLMENT");
                yield null;
            }
            default -> {
                source("acme-x", "acme", "mysql", BEFORE, day(8));
                span("acme-x", "acme", 1, BEFORE, day(7), "FIRST_ENROLLMENT");
                yield day(7);
            }
        };

        summary("acme").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(proven == null ? null : proven.toString()))
                .andExpect(jsonPath("$.coverage.sources[0].sourceId").value("acme-x"))
                .andExpect(jsonPath("$.coverage.sources[0].status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.sources[1].status").value("COMPLETE"));
    }

    /** Intake takes events that are older than their source's enrollment, and nothing says that these are all of them. */
    @ParameterizedTest
    @ValueSource(strings = {"api", "mysql"})
    void aSourceThatDeliveredIntoAPeriodBeforeItsEnrollmentAnswersForIt(String kind) throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
        }
        source("acme-x", "acme", kind, day(33), null);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.sourceCount").value(1));
        jdbc.update("UPDATE ingestion_sources SET earliest_event_at = ?::timestamptz WHERE source_id = 'acme-x'", TO.toString());
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"));

        jdbc.update("UPDATE ingestion_sources SET earliest_event_at = ?::timestamptz WHERE source_id = 'acme-x'", day(20).toString());
        summary("acme").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty())
                .andExpect(jsonPath("$.coverage.sources[0].sourceId").value("acme-x"))
                .andExpect(jsonPath("$.coverage.sources[0].status").value("UNVERIFIED"));
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("COMPLETE"));
    }

    /** Its first delivery was forgotten with the database, and a replay does not pass intake again. */
    @Test
    void afterARestoreASourceAlsoAnswersForWhatIsReplayedLater() throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
            source(customer + "-x", customer, "api", day(33), null);
        }
        setAside("enrichment", 1, "acme", "e-old", day(20), day(34));
        setAside("enrichment", 2, "acme", "e-foreign", day(20), day(34));
        jdbc.update("UPDATE set_aside_events SET source_id = CASE event_id WHEN 'e-old' THEN 'acme-x' ELSE 'other-co-x' END");
        jdbc.execute("SELECT refresh_earliest_events()");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.sourceCount").value(2));

        event("e-old", "acme", day(20));
        event("e-foreign", "acme", day(20));
        summary("acme").andExpect(jsonPath("$.coverage.setAside").value(0))
                .andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.sources[0].sourceId").value("acme-x"));
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.sourceCount").value(1));
    }

    /** A late event can wait for a stopped worker and belong to a period that looked complete long ago. */
    @Test
    void anAcceptedEventThatIsNotStoredHoldsItsOwnCustomersPeriodBack() throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
        }
        accepted("acme", "{1}", BEFORE, FROM.minusMillis(1), false);
        accepted("acme", "{2}", TO, AFTER, false);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.pendingCount").value(0));

        accepted("acme", "{3,4,5}", day(20), day(22), false);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.pendingCount").value(3))
                .andExpect(jsonPath("$.coverage.lostCount").value(0))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(day(20).toString()));
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.pendingCount").value(0))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(TO.toString()));

        accepted("acme", "{0}", BEFORE, day(1), false); // nobody can tell which part of it is in the period
        summary("acme").andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty());

        insert("processing_progress", "topic", "audit-events", "topic_id", "a".repeat(22), "partition", 0, "next_offset", 6);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED")) // the log may not be the one that was stored
                .andExpect(jsonPath("$.coverage.pendingCount").value(4));

        jdbc.update("UPDATE processing_progress SET verified_at = clock_timestamp()");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.pendingCount").value(0));
    }

    @Test
    void anAcceptedEventThatWasLostLeavesOnlyItsOwnCustomersPeriodIncomplete() throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
        }
        accepted("acme", "{1,2}", day(20), day(22), true);
        accepted("acme", "{3}", day(18), day(18), false);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.pendingCount").value(1))
                .andExpect(jsonPath("$.coverage.lostCount").value(2))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(day(18).toString()));
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.lostCount").value(0));
    }

    private void conflict(String customer, String event, String digest, String key, Instant at, Instant recorded) {
        insert("event_conflicts", "customer_id", customer, "event_id", event, "evidence_key", "customer_id=" + customer + "/" + key,
                "evidence_sha256", digest.repeat(64), "occurred_at", at, "recorded_at", recorded);
    }

    @Test
    void anotherVersionOfAnEventIsNotInTheReportAndTheReportSaysSo() throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
        }
        event("e-1", "acme", day(15));
        conflict("acme", "e-1", "a", "1", FROM.minusMillis(1), AFTER);
        conflict("acme", "e-1", "a", "2", TO, AFTER);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.conflictCount").value(0));

        conflict("acme", "e-1", "b", "3", day(16), AFTER);
        conflict("acme", "e-1", "b", "4", day(16), AFTER); // the same version, delivered twice
        conflict("acme", "e-1", "c", "5", day(17), AFTER);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.conflictCount").value(2))
                .andExpect(jsonPath("$.coverage.conflictsUndated").value(0))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(day(16).toString()));
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.conflictCount").value(0));
    }

    /** Older versions did not write down when it happened. It cannot be long after it was recorded. */
    @Test
    void anotherVersionWithoutATimeLeavesEveryEarlierPeriodUnverified() throws Exception {
        covered("acme");
        conflict("acme", "e-1", "a", "1", null, FROM.minusSeconds(301));
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"));
        conflict("acme", "e-1", "a", "2", null, FROM.minusSeconds(300));
        summary("acme").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.conflictCount").value(0))
                .andExpect(jsonPath("$.coverage.conflictsUndated").value(1))
                .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty());
    }

    /** The period that nobody chose ends now, and collection is always a little behind. */
    @Test
    void aPeriodThatEndsNowSaysHowFarItIsConfirmed() throws Exception {
        Instant recent = Instant.now().minusSeconds(30).truncatedTo(ChronoUnit.MILLIS);
        source("acme-db", "acme", "mysql", BEFORE, null);
        span("acme-db", "acme", 1, BEFORE, recent, "FIRST_ENROLLMENT");
        mockMvc.perform(as("acme", get("/api/v1/reports/soc2/summary"))).andExpect(status().isOk())
                .andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(recent.toString()));
    }

    @Test
    void whatTheDeploymentLostAffectsEveryEarlierPeriod() throws Exception {
        covered("acme");
        insert("processing_interruptions", "to_at", FROM.minusSeconds(1), "reason", "RECORDS_EXPIRED");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.interruptionCount").value(0));

        insert("processing_interruptions", "to_at", FROM, "reason", "RECORDS_EXPIRED");
        insert("processing_interruptions", "to_at", AFTER, "reason", "TOPIC_REPLACED");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty())
                .andExpect(jsonPath("$.coverage.interruptionCount").value(2))
                .andExpect(jsonPath("$.coverage.interruptions[0].to").value(AFTER.toString()))
                .andExpect(jsonPath("$.coverage.interruptions[*].reason").value(equalTo(List.of("TOPIC_REPLACED", "RECORDS_EXPIRED"))));
    }

    /** Each customer hears of its own losses. That somebody else had one is not theirs to know. */
    @Test
    void anotherCustomersExpiredRecordsChangeNothingInAReport() throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
            event("e-1", customer, day(15), "controls", "SOC2:CC6.1");
        }
        source("other-co-api", "other-co", "api", BEFORE, null);
        List<String> before = everyFormat("acme");
        String topic = "b".repeat(22);
        jdbc.queryForObject("SELECT record_processing_progress('audit-events', ?, 0, 1, NULL, NULL)", Long.class, topic);
        jdbc.query("""
                SELECT record_accepted_batch(sha256(convert_to(token, 'UTF8')), 'audit-events', ?, 0, '{1}', ?::timestamptz, ?::timestamptz)
                FROM issue_ingestion_credential('other-co-api')""", row -> { }, topic, day(20).toString(), day(20).toString());
        jdbc.queryForObject("SELECT record_expired_records('audit-events', ?, 0, 2, now())", Long.class, topic);

        summary("other-co").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.lostCount").value(1));
        assertThat(everyFormat("acme")).isEqualTo(before);
    }

    /** Accepted between a backup and the loss of the database, and damaged since. */
    @Test
    void aDamagedRecordThatARestoredLedgerHasForgottenConcernsEverybodyAndNamesNobody() throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
            summary(customer).andExpect(jsonPath("$.coverage.status").value("COMPLETE"));
        }
        setAsideDamaged(7);

        for (String customer : List.of("acme", "other-co")) {
            summary(customer).andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                    .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty())
                    .andExpect(jsonPath("$.coverage.interruptions[*].reason").value(equalTo(List.of("OWNER_UNKNOWN"))))
                    .andExpect(jsonPath("$.coverage.setAside").value(0))
                    .andExpect(jsonPath("$.coverage.setAsideUndated").value(0))
                    .andExpect(jsonPath("$.coverage.pendingCount").value(0))
                    .andExpect(jsonPath("$.coverage.lostCount").value(0));
            for (String format : List.of("text", "csv")) {
                assertThat(download(customer, format).andReturn().getResponse().getContentAsString())
                        .contains("INCOMPLETE", "a record could not be read, and nobody can tell whose it was");
            }
        }
    }

    /** The backup has the receipt and the position, but not the entry that intake wrote a moment later. The record is not read again. */
    @Test
    void aReceiptWhoseEntryTheBackupMissedConcernsEverybodyAfterTheRestore() throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
        }
        String topic = "b".repeat(22);
        insert("ledger_starts", "topic", "audit-events", "topic_id", topic, "partition", 0, "ledgered_from", 0L);
        setAsideDamaged(7);
        jdbc.queryForObject("SELECT record_processing_progress('audit-events', ?, 0, 8, NULL, NULL)", Long.class, topic);
        jdbc.queryForObject("SELECT confirm_processing(now())", Object.class);
        for (String customer : List.of("acme", "other-co")) {
            summary(customer).andExpect(jsonPath("$.coverage.status").value("COMPLETE"));
        }

        jdbc.execute("SELECT forget_ledger()");

        for (String customer : List.of("acme", "other-co")) {
            summary(customer).andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                    .andExpect(jsonPath("$.coverage.interruptions[*].reason").value(equalTo(List.of("OWNER_UNKNOWN"))))
                    .andExpect(jsonPath("$.coverage.setAside").value(0))
                    .andExpect(jsonPath("$.coverage.setAsideUndated").value(0));
        }
    }

    /** As enrichment does it. */
    private void setAsideDamaged(long offset) {
        jdbc.update("""
                INSERT INTO set_aside_events (consumer, topic, topic_id, partition, record_offset, customer_id, source_id, occurred_at, broker_at)
                SELECT 'enrichment', 'audit-events', repeat('b', 22), 0, ?, o.*, ?::timestamptz
                FROM owner_of_damaged('audit-events', repeat('b', 22), 0, ?, ?::timestamptz) o""",
                offset, day(20).toString(), offset, day(20).toString());
    }

    private List<String> everyFormat(String customer) throws Exception {
        List<String> all = new ArrayList<>();
        all.add(summary(customer).andReturn().getResponse().getContentAsString());
        for (String format : List.of("text", "csv")) {
            all.add(download(customer, format).andReturn().getResponse().getContentAsString());
        }
        return all;
    }

    @Test
    void aPeriodThatReachesPastRetentionSaysSo() throws Exception {
        covered("acme");
        insert("retention_horizon", "purged_before", FROM);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.expiredBefore").isEmpty());
        jdbc.update("UPDATE retention_horizon SET purged_before = purged_before + interval '4 days'");
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.expiredBefore").value(day(4).toString()))
                .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty());
    }

    private void setAside(String consumer, int offset, String customer, String event, Instant at, Instant broker) {
        insert("set_aside_events", "consumer", consumer, "topic", "audit-events", "topic_id", "a".repeat(22),
                "partition", 0, "record_offset", offset,
                "customer_id", customer, "event_id", event, "occurred_at", at, "broker_at", broker);
    }

    @Test
    void aRecordThatWasSetAsideCountsUntilItsEventIsStored() throws Exception {
        for (String customer : List.of("acme", "other-co")) {
            covered(customer);
        }
        setAside("enrichment", 1, "acme", "e-1", day(9), day(9));
        setAside("enrichment", 2, "acme", "e-1", day(9), day(9)); // sent twice
        setAside("enrichment", 3, "acme", null, null, day(6)); // nothing readable but whose it is
        setAside("enrichment", 4, "acme", "e-later", TO, day(3));
        setAside("enrichment", 5, "acme", "e-stored", day(2), day(2));
        setAside("alerting", 5, "acme", "e-retired", null, day(2));
        event("e-stored", "acme", day(2));
        jdbc.update("INSERT INTO retired_events (customer_id, event_id) VALUES ('acme', 'e-retired')");
        event("e-1", "other-co", day(9)); // the same ID is another customer's event

        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.setAside").value(2))
                .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty());
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.setAside").value(0));

        jdbc.update("DELETE FROM set_aside_events WHERE event_id IS NULL");
        summary("acme").andExpect(jsonPath("$.coverage.setAside").value(1))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(day(9).toString()));
        event("e-1", "acme", day(9)); // replayed
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.setAside").value(0));
    }

    /** The event is stored. Only its rules were not checked. */
    @Test
    void whatAlertingSetAsideIsMissingFromNoReport() throws Exception {
        covered("acme");
        setAside("alerting", 1, "acme", null, null, day(6));
        setAside("alerting", 2, "acme", null, null, AFTER);
        setAside("alerting", 3, "acme", "e-unknown", day(7), day(7));
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"))
                .andExpect(jsonPath("$.coverage.setAside").value(0))
                .andExpect(jsonPath("$.coverage.setAsideUndated").value(0));
    }

    /** The first version of an event wins, so the one that was set aside is in no report. */
    @Test
    void anotherEventWithTheSameIdDoesNotResolveTheOneThatWasSetAside() throws Exception {
        covered("acme");
        covered("other-co");
        setAside("enrichment", 1, "acme", "e-1", day(9), day(9));
        setAside("enrichment", 2, "acme", "e-1", day(12), day(12)); // two submissions under one ID
        event("e-1", "acme", day(-5));
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.setAside").value(2))
                .andExpect(jsonPath("$.coverage.confirmedThrough").value(day(9).toString()));
        summary("other-co").andExpect(jsonPath("$.coverage.status").value("COMPLETE"));

        jdbc.update("DELETE FROM set_aside_events WHERE record_offset = 2");
        jdbc.update("DELETE FROM audit_events");
        jdbc.update("INSERT INTO retired_events (customer_id, event_id) VALUES ('acme', 'e-1')");
        insert("retention_horizon", "purged_before", FROM);
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.setAside").value(1));
        // only an event from before the horizon can have been retired
        jdbc.update("UPDATE retention_horizon SET purged_before = ?::timestamptz", day(10).toString());
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.setAside").value(0))
                .andExpect(jsonPath("$.coverage.expiredBefore").value(day(10).toString()));
    }

    /** A replay can lose the ID to another version. One ID and one time do not make it the same event. */
    @Test
    void onlyTheSameContentResolvesARecordThatWasSetAside() throws Exception {
        String mine = "a".repeat(64);
        String another = "b".repeat(64);
        covered("acme");
        setAside("enrichment", 1, "acme", "e-1", day(9), day(9));
        setAside("enrichment", 2, "acme", "e-1", day(10), day(10)); // sent twice, and dated by its arrival
        jdbc.update("UPDATE set_aside_events SET source_sha256 = ?", mine);
        event("e-1", "acme", day(9), "source_sha256", another);
        event("e-1", "other-co", day(9), "source_sha256", mine);
        setAsideAndConflicts(1, 0);

        setAside("enrichment", 3, "acme", "e-1", day(9), day(9));
        setAsideAndConflicts(1, 0); // an older receipt says nothing about its content
        jdbc.update("UPDATE set_aside_events SET source_sha256 = ? WHERE record_offset = 3", "c".repeat(64));
        setAsideAndConflicts(2, 0);
        jdbc.update("DELETE FROM set_aside_events WHERE record_offset = 3");

        conflict("acme", "e-1", "d", "1", day(9), AFTER);
        setAsideAndConflicts(1, 1); // of a third version
        jdbc.update("UPDATE event_conflicts SET source_sha256 = ?", mine);
        setAsideAndConflicts(0, 1);
        jdbc.update("DELETE FROM event_conflicts");

        jdbc.update("DELETE FROM audit_events WHERE customer_id = 'acme'");
        event("e-1", "acme", day(11), "source_sha256", mine);
        setAsideAndConflicts(0, 0);

        jdbc.update("DELETE FROM audit_events WHERE customer_id = 'acme'");
        insert("retention_horizon", "purged_before", FROM);
        jdbc.update("INSERT INTO retired_events (customer_id, event_id, source_sha256) VALUES ('acme', 'e-1', ?)", mine);
        setAsideAndConflicts(0, 0);
        jdbc.update("UPDATE retention_horizon SET purged_before = ?::timestamptz", day(20).toString());
        jdbc.update("UPDATE retired_events SET source_sha256 = ?", another);
        setAsideAndConflicts(1, 0);
        jdbc.update("UPDATE retired_events SET source_sha256 = NULL");
        setAsideAndConflicts(0, 0);
    }

    private void setAsideAndConflicts(int setAside, int conflicts) throws Exception {
        summary("acme").andExpect(jsonPath("$.coverage.setAside").value(setAside))
                .andExpect(jsonPath("$.coverage.conflictCount").value(conflicts));
    }

    /** How far the deployment is moves with everybody's traffic. */
    @Test
    void aReportDoesNotSayHowFarTheDeploymentIs() throws Exception {
        covered("acme");
        insert("processing_confirmed", "through", AFTER);
        summary("acme").andExpect(jsonPath("$.coverage.processedThrough").doesNotExist());
        assertThat(download("acme", "text").andReturn().getResponse().getContentAsString()).doesNotContain("processed through");
    }

    /** A late delivery carries events of any age. */
    @Test
    void aRecordWithoutATimeThatArrivedLaterLeavesThePeriodUnverified() throws Exception {
        covered("acme");
        setAside("enrichment", 1, "acme", "e-old", null, day(-2));
        summary("acme").andExpect(jsonPath("$.coverage.status").value("COMPLETE"));
        setAside("enrichment", 2, "acme", "e-late", null, day(35));
        summary("acme").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.setAside").value(0))
                .andExpect(jsonPath("$.coverage.setAsideUndated").value(1))
                .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty());
    }

    /** Intake accepts a time up to five minutes ahead, so a record can arrive before the period it belongs to. */
    @Test
    void aRecordWithoutATimeThatArrivedJustBeforeThePeriodLeavesItUnverified() throws Exception {
        covered("acme");
        setAside("enrichment", 1, "acme", "e-ahead", null, FROM.minusSeconds(120));
        summary("acme").andExpect(jsonPath("$.coverage.status").value("UNVERIFIED"))
                .andExpect(jsonPath("$.coverage.setAside").value(0))
                .andExpect(jsonPath("$.coverage.setAsideUndated").value(1))
                .andExpect(jsonPath("$.coverage.confirmedThrough").isEmpty());
    }

    /** A cut list says how much it leaves out, and what it leaves out still decides the status. */
    @Test
    void longListsAreCutButNeverForgotten() throws Exception {
        for (int i = 10; i < 70; i++) {
            source("db-" + i, "acme", "mysql", BEFORE, null);
            span("db-" + i, "acme", 1, BEFORE, i < 69 ? AFTER : day(1), "FIRST_ENROLLMENT");
        }
        for (int i = 2; i < 27; i++) {
            span("db-69", "acme", i, day(1).plusSeconds(i), day(1).plusSeconds(i), "LEDGER_BEHIND");
        }
        for (int i = 0; i < 25; i++) {
            insert("processing_interruptions", "to_at", AFTER.plusSeconds(i), "reason", "RECORDS_EXPIRED");
        }
        summary("acme").andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"))
                .andExpect(jsonPath("$.coverage.gapCount").value(25))
                .andExpect(jsonPath("$.coverage.sourceCount").value(60))
                .andExpect(jsonPath("$.coverage.sources.length()").value(50))
                .andExpect(jsonPath("$.coverage.sources[0].sourceId").value("db-69"))
                .andExpect(jsonPath("$.coverage.sources[0].gapCount").value(25))
                .andExpect(jsonPath("$.coverage.sources[0].gaps.length()").value(20))
                .andExpect(jsonPath("$.coverage.interruptionCount").value(25))
                .andExpect(jsonPath("$.coverage.interruptions.length()").value(20));
    }

    private ResultActions download(String customer, String format) throws Exception {
        return mockMvc.perform(as(customer, "analyst", get("/api/v1/reports/soc2")).param("format", format)
                .param("from", FROM.toString()).param("to", TO.toString()));
    }

    @Test
    void theTextReportStatesItsCoverageBeforeTheLinesAndAgainAtTheEnd() throws Exception {
        source("acme-api", "acme", "api", BEFORE, null);
        source("acme-db", "acme", "mysql", BEFORE, null);
        span("acme-db", "acme", 1, BEFORE, day(10), "FIRST_ENROLLMENT");
        span("acme-db", "acme", 2, day(12), day(14), "CHECKPOINT_LOST");
        span("acme-db", "acme", 3, day(16), AFTER, "RECORDING_OFF");
        for (int i = 4; i < 25; i++) {
            span("acme-db", "acme", i, day(20), AFTER, AFTER, "LEDGER_BEHIND");
        }
        setAside("enrichment", 1, "acme", "e-lost", day(9), day(9));
        insert("processing_interruptions", "to_at", AFTER, "reason", "RECORDS_EXPIRED");
        insert("retention_horizon", "purged_before", day(1));
        accepted("acme", "{2,3}", day(20), day(21), false);
        accepted("acme", "{4}", day(20), day(21), true);
        conflict("acme", "e-1", "a", "1", day(15), AFTER);
        conflict("acme", "e-0", "a", "2", null, AFTER);
        event("e-1", "acme", day(15), "controls", "SOC2:CC6.1");

        String report = download("acme", "text").andExpect(status().isOk())
                .andExpect(header().string("Content-Disposition", containsString("\"soc2-acme-2026-08-01.txt\"")))
                .andReturn().getResponse().getContentAsString();
        assertThat(report).contains("""

                Coverage: INCOMPLETE
                For a reason listed below, activity may be missing from this period or be listed in another one.
                Confirmed through: no part of this period
                Accepted events not stored yet: up to 2
                Accepted events lost before they were stored: up to 1
                Set aside and not stored: 1
                Left out because another event has the same ID: 1
                Left out for the same reason at an unknown time, possibly in this period: 1
                Past retention: evidence from before 2026-08-02T00:00:00Z may have been removed
                Any time up to 2026-09-10T00:00:00Z: accepted records expired before they were stored

                Source acme-db (mysql): INCOMPLETE, covered from 2026-08-01T00:00:00Z through 2026-09-01T00:00:00Z
                  Gap 2026-08-11T00:00:00Z - 2026-08-13T00:00:00Z: the collector lost its place
                  Gap 2026-08-15T00:00:00Z - 2026-08-17T00:00:00Z: the database restarted, or its log was off or could not be checked
                  Gap 2026-08-21T00:00:00Z - 2026-09-10T00:00:00Z: the collector's confirmation is missing here, for example after a backup was restored
                """)
                .contains("\n  3 more gaps are not listed\nSource acme-api (api): UNVERIFIED, no part of this period is proven\n")
                .endsWith("\nCoverage: INCOMPLETE\nEND OF REPORT, 1 events\n");
        assertThat(report.indexOf("Coverage: INCOMPLETE")).isLessThan(report.indexOf(" | e-1 | "));
    }

    private static final String CSV_HEADER = "record,occurred_at,event_id,type,action,user_id,resource,ip_address,risk,anomalous,"
            + "controls,evidence_key,evidence_sha256,source_id,coverage_status,confirmed_through,gap_count,gaps,set_aside,"
            + "set_aside_undated,pending,lost,conflicts,conflicts_undated,expired_before,interruptions";

    private List<String> csv(String customer, String fileName) throws Exception {
        return download(customer, "csv").andExpect(status().isOk())
                .andExpect(header().string("Content-Disposition", containsString("\"" + fileName + "\"")))
                .andReturn().getResponse().getContentAsString().lines().toList();
    }

    /** A spreadsheet of nothing looks the same whether nothing happened or nothing was collected. */
    @Test
    void theCsvStatesItsCoverageInItsFirstLineInEveryEventAndInItsName() throws Exception {
        covered("acme");
        event("e-1", "acme", day(15), "controls", "SOC2:CC6.1");
        assertThat(csv("acme", "soc2-acme-2026-08-01.csv")).containsExactly(CSV_HEADER,
                "coverage,,,,,,,,,,,,,,COMPLETE,2026-09-01T00:00:00Z,0,,0,0,0,0,0,0,,",
                "event,2026-08-16T00:00:00Z,e-1,AUTH_EVENT,,,,,,false,CC6.1,,,,COMPLETE,,,,,,,,,,,");

        span("acme-db", "acme", 2, AFTER, AFTER, "LEDGER_BEHIND"); // after the period
        source("acme-old", "acme", "mysql", BEFORE, null);
        span("acme-old", "acme", 1, BEFORE, day(10), "FIRST_ENROLLMENT");
        span("acme-old", "acme", 2, day(12), day(14), "CHECKPOINT_LOST");
        span("acme-old", "acme", 3, day(16), AFTER, "EVENTS_REFUSED");
        setAside("enrichment", 1, "acme", "e-lost", day(9), day(9));
        setAside("enrichment", 2, "acme", "e-when", null, AFTER);
        accepted("acme", "{3,4,5}", day(20), day(21), false);
        accepted("acme", "{6,7}", day(20), day(21), true);
        conflict("acme", "e-1", "a", "1", day(15), AFTER);
        conflict("acme", "e-0", "a", "2", null, AFTER);
        insert("retention_horizon", "purged_before", day(1));
        insert("processing_interruptions", "to_at", TO, "reason", "RECORDS_EXPIRED");
        assertThat(csv("acme", "soc2-acme-2026-08-01-incomplete.csv")).containsExactly(CSV_HEADER,
                "coverage,,,,,,,,,,,,,,INCOMPLETE,,2,"
                        + "acme-old from 2026-08-11T00:00:00Z to 2026-08-13T00:00:00Z: the collector lost its place; "
                        + "acme-old from 2026-08-15T00:00:00Z to 2026-08-17T00:00:00Z: events were refused,1,1,3,2,1,1,"
                        + "2026-08-02T00:00:00Z,any time up to 2026-09-01T00:00:00Z: accepted records expired before they were stored",
                "event,2026-08-16T00:00:00Z,e-1,AUTH_EVENT,,,,,,false,CC6.1,,,,INCOMPLETE,,,,,,,,,,,");
    }

    @Test
    void theCsvOfAPeriodWithoutEventsHasItsCoverageLine() throws Exception {
        assertThat(csv("other-co", "soc2-other-co-2026-08-01-unverified.csv")).containsExactly(CSV_HEADER,
                "coverage,,,,,,,,,,,,,,UNVERIFIED,,0,,0,0,0,0,0,0,,");
    }

    /** A spreadsheet cuts a cell after 32,767 characters without a word. */
    @Test
    void aLongListOfGapsStillFitsIntoOneCell() throws Exception {
        for (String source : List.of("a", "b", "c", "d", "e", "f", "g", "h")) {
            String id = source.repeat(64);
            source(id, "acme", "mysql", BEFORE, null);
            for (int i = 1; i < 21; i++) {
                span(id, "acme", i, day(i), day(i), "LEDGER_BEHIND");
            }
        }
        String coverage = csv("acme", "soc2-acme-2026-08-01-incomplete.csv").get(1);
        assertThat(coverage).hasSizeLessThan(32_767).contains(",160,\"aaa", "; and 60 more\",");
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "csv"})
    void aReportWhoseLinesDisagreeWithItsTotalsFails(String format) throws Exception {
        try {
            event("e-1", "acme", day(15), "controls", "SOC2:CC6.1");
            jdbc.update("UPDATE audit_event_counts SET n = n + 1");
            download("acme", format).andExpect(status().isInternalServerError())
                    .andExpect(header().doesNotExist("Content-Disposition"))
                    .andExpect(jsonPath("$.error").value("internal"));

            // long enough that the first lines have left before the last one is counted
            jdbc.update("""
                    INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, resource, controls)
                    SELECT 'e-' || i, 'acme', ?::timestamptz + i * interval '1 second', 'AUTH_EVENT', repeat('x', 500), 'SOC2:CC6.1'
                    FROM generate_series(2, 2000) i""", FROM.toString());
            HttpResponse<InputStream> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(
                            "http://127.0.0.1:" + port + "/api/v1/reports/soc2?format=" + format + "&from=" + FROM + "&to=" + TO))
                    .header("X-Customer-Id", "acme").header("X-Roles", "analyst").build(), HttpResponse.BodyHandlers.ofInputStream());
            assertThat(response.statusCode()).isEqualTo(200);
            ByteArrayOutputStream received = new ByteArrayOutputStream();
            assertThatThrownBy(() -> response.body().transferTo(received)).isInstanceOf(IOException.class);
            assertThat(received.toString(StandardCharsets.UTF_8)).contains("e-2").doesNotContain("END OF REPORT");
        } finally {
            jdbc.update("DELETE FROM audit_events");
            jdbc.update("DELETE FROM audit_event_counts"); // which the events did not take with them
        }
    }

    /** The right number of events does not excuse a wrong number above them. */
    @ParameterizedTest
    @ValueSource(strings = {"text", "csv"})
    @ExtendWith(OutputCaptureExtension.class)
    void aReportWhoseLinesDisagreeWithOneControlFails(String format, CapturedOutput log) throws Exception {
        try {
            // a repeated or malformed reference counts as the counter counts it, and is no disagreement
            event("e-1", "acme", day(15), "controls", "SOC2:CC6.1,SOC2:CC6.1,SOC2:,GDPR:Art-30");
            event("e-2", "acme", day(15), "controls", "SOC2:AC-2"); // from before the catalogue
            download("acme", format).andExpect(status().isOk());

            for (String control : List.of("CC6.1", "CC7.2", "AC-2")) {
                jdbc.update("""
                        INSERT INTO audit_event_counts AS c (customer_id, dimension, bucket, value, n)
                        VALUES ('acme', 'control', ?::timestamptz, ?, 6)
                        ON CONFLICT (customer_id, dimension, bucket, value) DO UPDATE SET n = c.n + 6""",
                        day(15).toString(), "SOC2:" + control);
                download("acme", format).andExpect(status().isInternalServerError())
                        .andExpect(header().doesNotExist("Content-Disposition"))
                        .andExpect(jsonPath("$.error").value("internal"));
                jdbc.update("UPDATE audit_event_counts SET n = n - 6 WHERE dimension = 'control' AND value = ?", "SOC2:" + control);
            }
            download("acme", format).andExpect(status().isOk());
            // the figures belong to the customer, not to the log
            assertThat(log.getOut()).contains("2 events, but the counts say 2; controls that disagree: 1").doesNotContain("CC6.1", "CC7.2", "AC-2");
        } finally {
            jdbc.update("DELETE FROM audit_events");
            jdbc.update("DELETE FROM audit_event_counts");
        }
    }

    private CompletableFuture<HttpResponse<String>> request(String path) {
        return HttpClient.newHttpClient().sendAsync(HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + port + "/api/v1/reports/" + path + "from=" + FROM + "&to=" + TO))
                .header("X-Customer-Id", "acme").header("X-Roles", "analyst").build(), HttpResponse.BodyHandlers.ofString());
    }

    /**
     * An event and a loss are committed while a report waits for its numbers,
     * or for the last of its coverage. All of the report is from before.
     */
    @ParameterizedTest
    @ValueSource(strings = {"audit_event_counts", "set_aside_events", "accepted_batches"})
    void theNumbersTheLinesAndTheCoverageAreFromOneMoment(String table) throws Exception {
        covered("acme");
        event("e-1", "acme", day(15), "controls", "SOC2:CC6.1");
        var waiting = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource())).execute(tx -> {
            jdbc.execute("LOCK TABLE " + table + " IN ACCESS EXCLUSIVE MODE");
            var requests = List.of(request("soc2/summary?"), request("soc2?format=text&"));
            Instant deadline = Instant.now().plusSeconds(8);
            while (jdbc.queryForObject("SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = ?::regclass",
                    Integer.class, table) < requests.size()) {
                assertThat(Instant.now()).as("both reports wait for " + table).isBefore(deadline);
            }
            event("e-2", "acme", day(16), "controls", "SOC2:CC6.1");
            setAside("enrichment", 1, "acme", "e-lost", day(9), day(9));
            accepted("acme", "{2}", day(9), day(9), false);
            return requests;
        });

        assertThat(waiting.get(0).get(20, TimeUnit.SECONDS).body())
                .contains("\"events\":1,", "\"status\":\"COMPLETE\"").doesNotContain("INCOMPLETE");
        assertThat(waiting.get(1).get(20, TimeUnit.SECONDS).body())
                .contains("\nEvents: 1\n", "\nCoverage: COMPLETE\n", " | e-1 | ").doesNotContain("INCOMPLETE", "e-2")
                .endsWith("\nEND OF REPORT, 1 events\n");
        summary("acme").andExpect(jsonPath("$.events").value(2))
                .andExpect(jsonPath("$.coverage.pendingCount").value(1))
                .andExpect(jsonPath("$.coverage.status").value("INCOMPLETE"));
    }

    /** What the text report says for every reason that the database can hold. */
    private Map<String, String> wordings() throws Exception {
        source("acme-db", "acme", "mysql", BEFORE, null);
        span("acme-db", "acme", 1, BEFORE, day(1), "FIRST_ENROLLMENT");
        List<String> codes = new ArrayList<>(jdbc.queryForList("SELECT unnest(gap_reasons())", String.class));
        codes.remove("FIRST_ENROLLMENT"); // which is no gap
        for (int i = 0; i < codes.size(); i++) {
            span("acme-db", "acme", i + 2, day(i + 2), day(i + 2), codes.get(i));
        }
        List<String> interruptions = Pattern.compile("'([A-Z_]+)'").matcher(jdbc.queryForObject("""
                SELECT string_agg(pg_get_constraintdef(oid), '') FROM pg_constraint
                WHERE conrelid = 'processing_interruptions'::regclass AND contype = 'c'""", String.class))
                .results().map(found -> found.group(1)).toList();
        for (int i = 0; i < interruptions.size(); i++) {
            insert("processing_interruptions", "to_at", AFTER.minusSeconds(i), "reason", interruptions.get(i));
        }
        List<String> texts = download("acme", "text").andReturn().getResponse().getContentAsString().lines()
                .filter(line -> line.startsWith("  Gap ") || line.startsWith("Any time up to ")).toList();
        Map<String, String> wordings = new TreeMap<>();
        interruptions.forEach(code -> wordings.put(code, texts.get(wordings.size()).split(": ", 2)[1]));
        codes.forEach(code -> wordings.put(code, texts.get(wordings.size()).split(": ", 2)[1]));
        return wordings;
    }

    @Test
    void everyReasonIsExplainedInWords() throws Exception {
        assertThat(wordings()).containsOnlyKeys("CHECKPOINT_LOST", "EVENTS_REFUSED", "LEDGER_BEHIND", "LOG_REPLACED",
                        "OWNER_UNKNOWN", "RECORDING_OFF", "RECORDS_EXPIRED", "TIMES_UNCERTAIN", "TOPIC_REPLACED")
                .allSatisfy((code, text) -> assertThat(text).doesNotContain(code));
    }

    /** What the downloaded report says below each status. */
    private Map<String, String> meanings() throws Exception {
        Map<String, String> meanings = new TreeMap<>();
        source("acme-db", "acme", "mysql", BEFORE, null);
        explain(meanings);
        span("acme-db", "acme", 1, BEFORE, AFTER, "FIRST_ENROLLMENT");
        explain(meanings);
        insert("processing_interruptions", "to_at", AFTER, "reason", "RECORDS_EXPIRED");
        explain(meanings);
        assertThat(meanings).containsOnlyKeys("COMPLETE", "UNVERIFIED", "INCOMPLETE");
        return meanings;
    }

    private void explain(Map<String, String> meanings) throws Exception {
        List<String> lines = download("acme", "text").andReturn().getResponse().getContentAsString().lines().toList();
        String status = lines.stream().filter(line -> line.startsWith("Coverage: ")).findFirst().orElseThrow();
        meanings.put(status.substring("Coverage: ".length()), lines.get(lines.indexOf(status) + 1));
    }

    /** The console and the drills have the sentences too. A build of the back end alone does not have those files. */
    @ParameterizedTest
    @CsvSource({"frontend/src/pages/ReportCoverage.tsx,const REASONS", "frontend/src/pages/ReportCoverage.tsx,const MEANING",
            "docker/recovery/drill.mjs,const phrases"})
    void everybodyExplainsAReasonInTheSameWords(String file, String list) throws Exception {
        Path path = Path.of("../..", file);
        assumeTrue(Files.exists(path), file + " is not in this checkout");
        String source = Files.readString(path);
        int start = source.indexOf(list);
        Map<String, String> theirs = new TreeMap<>();
        Pattern.compile("([A-Z_]+): ?(?:'([^']*)'|\"([^\"]*)\")").matcher(source.substring(start, source.indexOf("};", start)))
                .results().forEach(found -> theirs.put(found.group(1), plain(found.group(2) == null ? found.group(3) : found.group(2))));
        Map<String, String> ours = list.equals("const MEANING") ? meanings() : wordings();
        ours.replaceAll((code, text) -> plain(text));
        assertThat(theirs).isNotEmpty();
        assertThat(ours).containsAllEntriesOf(theirs);
        if (file.startsWith("frontend/")) {
            assertThat(theirs).containsOnlyKeys(ours.keySet());
        }
    }

    /** A sentence in a table begins with a capital, and a page has the better apostrophe. */
    private static String plain(String text) {
        return text.toLowerCase(Locale.ROOT).replace('’', '\'');
    }
}

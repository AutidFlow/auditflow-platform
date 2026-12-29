package com.auditflow.gateway.data;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** The private ledger of accepted events, through the logins that write, settle and read it. */
class AcceptedEventsTest extends RuntimeLoginTest {

    private static final String DEMO = "helios-payments";
    private static final String TOPIC = "AbCdEfGhIjKlMnOpQrStU1";
    private static final String NEW_TOPIC = "ZbCdEfGhIjKlMnOpQrStU2";
    private static final Instant T = Instant.parse("2026-08-10T00:00:00Z");

    @Autowired
    private TenantJdbc tenant;

    @Test
    void anAcceptedEventIsPendingUntilStorageHasPassedIt() {
        accept(source("first"), TOPIC, "{5,3,4}");
        assertThat(outstanding("first")).as("no progress is offset 0").isEqualTo("3/0 0");
        progress(TOPIC, 4);
        assertThat(outstanding("first")).isEqualTo("2/0 0");
        progress(TOPIC, 6);
        assertThat(outstanding("first")).as("nobody has swept").isEqualTo("0/0 -");
        assertThat(ledger()).hasSize(1);
        assertThat(outstanding("second")).isEqualTo("0/0 -");
        assertThat(sweep()).isOne();
        assertThat(ledger()).isEmpty();
        assertThat(outstanding("first")).isEqualTo("0/0 -");
    }

    @Test
    void aWindowHasTheBatchesThatOverlapIt() {
        accept(login("ingestion"), source("first"), TOPIC, "{1}", T.minusSeconds(60), T.plusSeconds(60));
        assertThat(outstanding("first", T.plusSeconds(60), T.plusSeconds(90))).as("its last event is in the window").isEqualTo("1/0 -60");
        assertThat(outstanding("first", T.plusSeconds(61), T.plusSeconds(90))).isEqualTo("0/0 -");
        assertThat(outstanding("first", T.minusSeconds(90), T.minusSeconds(60))).as("the end is not in it").isEqualTo("0/0 -");
        assertThat(outstanding("first", T.minusSeconds(90), T.minusSeconds(59))).isEqualTo("1/0 -60");
    }

    /** The setting and the caller have to agree, as with every table that a row policy guards. */
    @Test
    void nobodyReadsTheLedgerOfAnotherCustomerThanTheTransactionIsFor() {
        accept(source("second"), TOPIC, "{1}");
        for (String other : new String[]{"second", "", null}) {
            assertState("42501", () -> tenant.read("first", scope -> scope.queryForList(
                    "SELECT * FROM outstanding_events(?, '-infinity', 'infinity')", other)));
        }
    }

    /** One of them is shown to visitors. Its login cannot ask for anybody else. */
    @ParameterizedTest
    @ValueSource(strings = {"guest", "reconciliation"})
    void aSessionReadsItsOwnCustomerAndNothingWithoutOne(String workload) {
        accept(source(DEMO), TOPIC, "{1}");
        accept(source("foreign"), TOPIC, "{2,3}");
        var db = onOneConnection(login(workload));
        String sql = "SELECT pending FROM outstanding_events(current_setting('auditflow.customer_id', true), '-infinity', 'infinity')";

        refused("no customer was ever set", () -> db.queryForList(sql));
        for (int reuse = 0; reuse < 2; reuse++) {
            scoped(db, DEMO, () -> assertThat(db.queryForList(sql, Long.class)).containsExactly(1L));
            refused("the last customer is gone", () -> db.queryForList(sql));
            assertThatThrownBy(() -> scoped(db, DEMO, () -> db.execute("SELECT 1/0"))).hasMessageContaining("division by zero");
            refused("also after an error", () -> db.queryForList(sql));
        }
        if (workload.equals("guest")) {
            refused("whatever it sets", () -> scoped(db, "foreign", () -> db.queryForList(sql)));
        } else {
            scoped(db, "foreign", () -> assertThat(db.queryForList(sql, Long.class)).containsExactly(2L));
        }
        scoped(db, DEMO, () -> assertThat(db.queryForMap("SELECT * FROM outstanding_events(?, '-infinity', 'infinity')", DEMO))
                .as("no position and nobody's name").containsOnlyKeys("pending", "lost", "earliest"));
    }

    @Test
    void theLedgerItselfIsReadByNobody() {
        accept(source("first"), TOPIC, "{1}");
        for (String workload : List.of("gateway", "guest", "ingestion", "enrichment", "alerting", "reconciliation")) {
            var db = login(workload);
            for (String sql : List.of("SELECT id FROM accepted_batches", "SELECT partition FROM ledger_starts",
                    "DELETE FROM ledger_starts", "SELECT lost FROM accepted_batches",
                    "DELETE FROM accepted_batches", "UPDATE accepted_batches SET lost = false",
                    "INSERT INTO accepted_batches (topic) VALUES ('t')",
                    "SELECT accept_replaced_topic('audit-events', '" + NEW_TOPIC + "', now())", "SELECT refresh_earliest_events()",
                    "SELECT accept_lost_log('audit-events', now())", "SELECT lose_accepted('t', 't', 0, 0, 1, now())",
                    "SELECT is_stored(1, now(), 2, now())", "SELECT note_interruption(now(), 'RECORDS_EXPIRED')",
                    "SELECT forget_ledger()", "SELECT give_disputed_record(1, 5)")) {
                denied(db, sql);
            }
            if (!workload.equals("ingestion")) {
                denied(db, "SELECT record_accepted_batch('', 't', 't', 0, '{1}', now(), now())");
            }
            if (!workload.equals("enrichment")) {
                denied(db, "SELECT settle_accepted_batches(1)");
                denied(db, "SELECT * FROM owner_of_damaged('t', 't', 0, 1, now())");
                denied(db, "SELECT record_expired_records('t', 't', 0, 1, now())");
                denied(db, "SELECT record_position_check('t', 't', 0, 1, now(), NULL)");
                denied(db, "SELECT topic_id FROM processing_progress");
            }
            if (List.of("gateway", "ingestion", "enrichment", "alerting").contains(workload)) {
                denied(db, "SELECT * FROM outstanding_events('first', '-infinity', 'infinity')");
            }
        }
        assertState("22023", () -> tenant.read("first", scope -> scope.queryForList("SELECT * FROM outstanding_events('first', NULL, now())")));
        assertThatThrownBy(() -> tenant.read("first", scope -> scope.queryForList("SELECT id FROM accepted_batches")))
                .rootCause().hasMessageContaining("permission denied");
    }

    @Test
    void theCredentialDecidesWhoseEventsTheseAre() {
        byte[] first = source("first");
        accept(first, TOPIC, "{1}");
        assertThat(jdbc.queryForMap("SELECT customer_id, source_id, lost FROM accepted_batches"))
                .containsEntry("customer_id", "first").containsEntry("source_id", "shop-first").containsEntry("lost", false);

        jdbc.update("UPDATE ingestion_credentials SET revoked_at = now()");
        for (byte[] unproven : new byte[][]{first, new byte[32], null}) {
            assertState("42501", () -> accept(unproven, TOPIC, "{2}"));
        }
        assertThat(ledger()).hasSize(1);
    }

    @Test
    void anIncompleteEntryIsRefused() {
        byte[] first = source("first");
        String tooMany = jdbc.queryForObject("SELECT array_agg(i)::text FROM generate_series(1, 501) i", String.class);
        for (String offsets : new String[]{null, "{}", "{NULL}", "{1,NULL}", "{-1}", tooMany}) {
            assertState("22023", () -> accept(first, TOPIC, offsets));
        }
        for (String id : new String[]{null, "", "short", "A".repeat(22)}) {
            assertState("22023", () -> accept(first, id, "{1}"));
        }
        var intake = login("ingestion");
        assertState("22023", () -> accept(intake, first, TOPIC, "{1}", T.plusSeconds(1), T));
        assertState("22023", () -> accept(intake, first, TOPIC, "{1}", null, T));
        assertThat(ledger()).isEmpty();
    }

    /** A broker can lose its log and keep the topic. Then a low position says nothing about storage. */
    @Test
    void aPositionThatWasNotVerifiedSinceProvesNothing() {
        progress(TOPIC, 10);
        accept(source("first"), TOPIC, "{3}");
        assertThat(outstanding("first")).isEqualTo("1/0 0");
        assertThat(sweep()).isZero();

        check(10, "now() - interval '1 hour'", null);
        check(11, "clock_timestamp()", null);
        assertThat(outstanding("first")).as("an old check, and one of a position that is not stored").isEqualTo("1/0 0");
        check(9, "clock_timestamp()", null);
        assertThat(outstanding("first")).as("storage has moved on since").isEqualTo("0/0 -");
        assertThat(sweep()).isOne();

        for (String at : List.of("NULL", "'-infinity'", "now() + interval '1 minute'")) {
            assertState("22023", () -> check(10, at, null));
        }
    }

    @Test
    void aLostLogIsHeldUntilItsOwnerAcceptsTheLoss() {
        byte[] first = source("first");
        accept(source("stored"), TOPIC, "{2}");
        accept(first, TOPIC, "{1,4,6}");
        setAside(TOPIC, 4, "first", null);
        progress(TOPIC, 5);
        accept(source("late"), TOPIC, "{1,3}"); // stored before the loss, and never verified
        aMinutePasses();
        Timestamp lost = jdbc.queryForObject("SELECT clock_timestamp() - interval '1 minute'", Timestamp.class);
        byte[] second = source("second");
        accept(second, TOPIC, "{2,3,4,5}"); // of the new log

        check(4, "clock_timestamp()", 2);
        assertThat(jdbc.queryForList("SELECT broken_at FROM processing_progress WHERE broken_at IS NOT NULL")).as("not of this position").isEmpty();
        check(5, "clock_timestamp()", 2);
        check(5, "clock_timestamp()", 0);
        check(5, "clock_timestamp()", null);
        for (long next : new long[]{0, 9}) {
            assertState("55000", () -> login("enrichment").queryForObject(
                    "SELECT record_processing_progress('audit-events', ?, 0, ?, 1, 5)", Long.class, TOPIC, next));
        }
        assertState("55000", () -> expired(9, "2026-09-01T12:00:00Z"));
        assertThat(sweep()).as("what was verified").isOne();
        assertThat(outstanding("second")).isEqualTo("4/0 0");
        assertThat(outstanding("first")).isEqualTo("1/0 0");

        String accept = "SELECT accept_lost_log('audit-events', ?)";
        assertState("22023", () -> jdbc.queryForObject(accept, Long.class, (Timestamp) null));
        assertState("22023", () -> jdbc.queryForObject(accept, Long.class, Timestamp.from(Instant.now().plusSeconds(60))));
        assertState("22023", () -> jdbc.queryForObject(accept, Long.class, Timestamp.from(Instant.now().minusSeconds(3600))));
        // 3 and 6 by their time, and 1 because the log no longer had it. Nobody read the 1 of either log
        assertThat(jdbc.queryForObject(accept, Long.class, lost)).isEqualTo(3);
        assertThat(jdbc.queryForObject(accept, Long.class, lost)).as("a repetition").isZero();
        assertThat(jdbc.queryForObject("SELECT next_offset FROM processing_progress WHERE leader_epoch IS NULL AND last_timestamp IS NULL",
                Long.class)).isEqualTo(2);
        assertThat(interruptions()).as("everybody it concerns is known").isEmpty();
        assertThat(outstanding("first")).isEqualTo("0/1 0");
        assertThat(outstanding("late")).as("nobody knows that they are stored").isEqualTo("0/2 0");
        assertThat(outstanding("second")).isEqualTo("4/0 0");
        assertThat(outstanding("stored")).isEqualTo("0/0 -");

        assertThat(setAside(TOPIC, 4, "second", null)).as("the new log has a record there too").isOne();
        progress(TOPIC, 6);
        sweep();
        assertThat(outstanding("second")).isEqualTo("0/0 -");
        assertThat(outstanding("late")).isEqualTo("0/2 0");
        assertThat(jdbc.queryForList("SELECT customer_id FROM set_aside_events ORDER BY customer_id", String.class))
                .containsExactly("first", "second");
    }

    /** Kafka had the event before the loss, and intake wrote that down after it. */
    @Test
    void anEntryMadeShortlyAfterTheLossIsOfTheOldLog() {
        accept(source("stored"), TOPIC, "{2}");
        progress(TOPIC, 5);
        aMinutePasses();
        accept(source("first"), TOPIC, "{6}");
        check(5, "clock_timestamp()", 0);
        assertThat(jdbc.queryForObject("SELECT accept_lost_log('audit-events', clock_timestamp() - interval '30 seconds')", Long.class)).isOne();
        progress(TOPIC, 10);
        sweep();
        assertThat(outstanding("first")).as("the new log has passed its position").isEqualTo("0/1 0");
        assertThat(outstanding("stored")).isEqualTo("0/0 -");
    }

    /**
     * The new log begins at 0, below a ledger that was kept before the loss, and all of it is on record.
     *
     * @param later with one more loss, of the first record of the new log
     */
    @ParameterizedTest
    @CsvSource({"3, 5, 0, 0", "9, 5, 1, 2", ", 5, 1, 1"})
    void aLostLogConcernsEverybodyOnlyIfStorageNeverReachedTheLedger(Integer ledger, long stored, int interruptions, int later) {
        byte[] first = source("first");
        if (ledger != null) {
            accept(first, TOPIC, "{" + ledger + "}");
        }
        progress(TOPIC, stored);
        accept(first, TOPIC, "{0}");
        check(stored, "clock_timestamp()", 0);
        jdbc.queryForObject("SELECT accept_lost_log('audit-events', clock_timestamp())", Long.class);
        assertThat(interruptions()).hasSize(interruptions);
        assertThat(expired(1, "2026-09-01T12:00:00Z")).isOne();
        assertThat(interruptions()).hasSize(later);
    }

    /** Else their claims on the old log keep a record of the new one from the customer who sent it. */
    @Test
    void aDisputeEndsWithTheLogThatItWasAbout() {
        for (String claimant : List.of("first", "second")) {
            accept(source(claimant), TOPIC, "{7}");
        }
        setAside(TOPIC, 7, null, null);
        progress(TOPIC, 9);
        sweep();
        assertThat(outstanding("first")).isEqualTo("1/0 0");
        aMinutePasses();
        check(9, "clock_timestamp()", 0);
        long gone = jdbc.queryForObject("SELECT accept_lost_log('audit-events', clock_timestamp() - interval '1 minute')", Long.class);

        accept(source("third"), TOPIC, "{7}");
        setAside(TOPIC, 7, null, null);
        progress(TOPIC, 9);
        assertThat(sweep()).isOne();
        assertThat(jdbc.queryForList("SELECT customer_id FROM set_aside_events ORDER BY log_lost_at", String.class))
                .containsExactly(null, "third");
        assertThat(outstanding("third")).isEqualTo("0/0 -");
        for (String claimant : List.of("first", "second")) {
            assertThat(outstanding(claimant)).as("nobody can decide it any more").isEqualTo("0/1 0");
        }
        assertThat(gone).as("one for each of them, at most").isEqualTo(2);
    }

    /** Nobody looked while the log was lost, grew past storage and expired. Those positions were passed, but by other records. */
    @Test
    void anExpiryTakesWhatWasNeverVerifiedWithIt() {
        accept(source("stored"), TOPIC, "{2}");
        progress(TOPIC, 5);
        accept(source("first"), TOPIC, "{3}");
        assertThat(expired(8, "2026-09-01T12:00:00Z")).isEqualTo(8);
        check(8, "clock_timestamp()", null);
        assertThat(outstanding("first")).isEqualTo("0/1 0");
        assertThat(outstanding("stored")).isEqualTo("0/0 -");
    }

    /** The worker can be faster than the ledger. Then the event is stored before anybody wrote that it was accepted. */
    @Test
    void anEntryWrittenAfterTheWorkerPassedItWaitsForTheNextCheck() {
        progress(TOPIC, 10);
        var intake = onOneConnection(login("ingestion"));
        byte[] first = source("first");
        intake.execute("BEGIN");
        accept(intake, first, TOPIC, "{9}", T, T);
        assertThat(sweep()).as("not committed yet").isZero();
        intake.execute("COMMIT");
        assertThat(outstanding("first")).isEqualTo("1/0 0");
        progress(TOPIC, 10);
        assertThat(outstanding("first")).isEqualTo("0/0 -");
        assertThat(sweep()).isOne();
    }

    @Test
    void aWorkerThatRollsBackLeavesItsEventsPending() {
        accept(source("first"), TOPIC, "{1}");
        var worker = onOneConnection(login("enrichment"));
        worker.execute("BEGIN");
        progress(worker, TOPIC, 2);
        check(worker, 2, "clock_timestamp()", null);
        assertThat(sweep()).isZero();
        assertThat(outstanding("first")).isEqualTo("1/0 0");
        worker.execute("ROLLBACK");
        assertThat(outstanding("first")).isEqualTo("1/0 0");
        assertThat(sweep()).isZero();
        assertThat(ledger()).hasSize(1);
    }

    @Test
    void sweepsAreBoundedAndDoNotWaitForEachOther() {
        byte[] first = source("first");
        for (int offset = 0; offset < 3; offset++) {
            accept(first, TOPIC, "{" + offset + "}");
        }
        progress(TOPIC, 3);
        var other = onOneConnection(login("enrichment"));
        other.execute("BEGIN");
        assertThat(sweep(other, 2)).isEqualTo(2);
        assertThat(sweep(login("enrichment"), 2)).isOne();
        other.execute("ROLLBACK");
        assertThat(ledger()).as("what the first one gave back").hasSize(2);
        assertState("22023", () -> sweep(login("enrichment"), 0));
        assertThat(sweep()).isEqualTo(2);
    }

    /** The receipt came before the ledger entry. That must not leave the period looking whole. */
    @Test
    void aReceiptIsGivenToWhoeverTheEventWasAcceptedFrom() {
        setAside(TOPIC, 7, null, null);
        setAside(TOPIC, 8, "foreign", "proven");
        accept(source("first"), TOPIC, "{6,7}");
        progress(TOPIC, 9);
        assertThat(outstanding("first")).as("missing from storage, and not yet counted as set aside").isEqualTo("1/0 0");
        assertThat(sweep()).isOne();

        assertThat(outstanding("first")).isEqualTo("0/0 -");
        assertThat(jdbc.queryForMap("SELECT customer_id, source_id, occurred_at FROM set_aside_events WHERE record_offset = 7"))
                .containsEntry("customer_id", "first").containsEntry("source_id", "shop-first")
                .containsEntry("occurred_at", null);
        assertThat(jdbc.queryForObject("SELECT customer_id FROM set_aside_events WHERE record_offset = 8", String.class))
                .isEqualTo("foreign");
    }

    private static final String RECEIPT = "SELECT coalesce(customer_id, '-') FROM set_aside_events WHERE record_offset = ?";

    /** At least one of them did not send it, and nobody can tell which. The first to be asked must not win. */
    @ParameterizedTest
    @CsvSource({"first, second, ", "second, first, ", "first, second, first", "second, first, first", "first, second, foreign"})
    void aPositionThatTwoCustomersClaimIsAttributedToNeither(String one, String other, String holder) {
        accept(source(one), TOPIC, "{6,7}");
        accept(source(other), TOPIC, "{7,8}");
        assertThat(ownerOf(TOPIC, 7)).isEqualTo("- - -");
        assertThat(ownerOf(TOPIC, 6)).startsWith(one + " shop-" + one);
        assertThat(interruptions()).as("they are known").isEmpty();

        setAside(TOPIC, 6, null, null);
        setAside(TOPIC, 7, holder, null);
        progress(TOPIC, 9);
        for (int attempt = 0; attempt < 2; attempt++) {
            sweep();
            assertThat(jdbc.queryForObject(RECEIPT, String.class, 7)).as("it keeps what it has").isEqualTo(holder == null ? "-" : holder);
            assertThat(jdbc.queryForObject(RECEIPT, String.class, 6)).isEqualTo(one);
            for (String claimant : List.of(one, other)) {
                assertThat(outstanding(claimant)).as(claimant + " was told that it is accepted")
                        .isEqualTo(claimant.equals(holder) ? "0/0 -" : "1/0 0");
            }
        }
    }

    /** Whoever comes later finds it already given to somebody. */
    @ParameterizedTest
    @CsvSource({"first, second, ", "second, first, ", "first, second, first"})
    void aLaterClaimDoesNotTakeAReceiptFromAnotherCustomer(String one, String other, String holder) {
        setAside(TOPIC, 7, holder, null);
        for (String claimant : List.of(one, other)) {
            accept(source(claimant), TOPIC, "{7}");
            progress(TOPIC, 9);
            sweep();
            assertThat(jdbc.queryForObject(RECEIPT, String.class, 7)).isEqualTo(one);
        }
        assertThat(outstanding(one)).isEqualTo("0/0 -");
        assertThat(outstanding(other)).isEqualTo("1/0 0");
    }

    @Test
    void theWorkerFindsWhoAnUnreadableRecordWasAcceptedFrom() {
        accept(source("first"), TOPIC, "{1,3}");
        accept(login("ingestion"), source("second"), TOPIC, "{2}", T, T);
        assertThat(ownerOf(TOPIC, 3)).isEqualTo("first shop-first -");
        assertThat(ownerOf(TOPIC, 2)).as("the only one of its batch").isEqualTo("second shop-second 2026-08-10");
        assertThat(ownerOf(TOPIC, 4)).as("accepted from nobody").isEqualTo("- - -");
        assertThat(interruptions()).isEmpty();

        setAside(TOPIC, 2, null, null);
        progress(TOPIC, 4);
        sweep();
        assertThat(jdbc.queryForObject("SELECT occurred_at FROM set_aside_events", Timestamp.class).toInstant()).isEqualTo(T);
    }

    @Test
    void aDamagedRecordFromBeforeTheLedgerIsNobodysAndConcernsEverybody() {
        accept(source("first"), TOPIC, "{5}");
        assertThat(ownerOf(TOPIC, 4, "2026-09-01T03:14:15.926Z")).isEqualTo("- - -");
        List<String> told = List.of("OWNER_UNKNOWN 2026-09-02T00:00:00Z");
        assertThat(interruptions()).isEqualTo(told);
        for (String topic : List.of(TOPIC, NEW_TOPIC)) {
            assertThat(ownerOf(topic, 3, "2026-09-01T19:00:00Z")).isEqualTo("- - -");
        }
        assertThat(interruptions()).as("the same day again").isEqualTo(told);

        jdbc.update("DELETE FROM ledger_starts");
        jdbc.update("DELETE FROM processing_interruptions");
        assertThat(ownerOf(TOPIC, 5)).as("a restored ledger still has the entries it has").startsWith("first shop-first");
        assertThat(interruptions()).as("and not what came after them").isEqualTo(told);
        for (String sentAt : new String[]{null, Instant.now().plusSeconds(86_400).toString()}) {
            jdbc.update("DELETE FROM processing_interruptions");
            assertThat(ownerOf(TOPIC, 6, sentAt)).isEqualTo("- - -");
            assertThat(interruptions()).as("sent at " + sentAt).containsExactly("OWNER_UNKNOWN " + jdbc.queryForObject(
                    "SELECT date_trunc('day', now() + interval '5 minutes', 'UTC') + interval '24 hours'", Timestamp.class).toInstant());
        }
    }

    /** Two requests can finish in the other order. That is no restore, so nobody else hears of the damage. */
    @Test
    void anEntryJustBelowTheVeryFirstOneIsStillOfARunningLedger() {
        accept(source("first"), TOPIC, "{100}");
        accept(source("second"), TOPIC, "{97}");
        assertThat(ownerOf(TOPIC, 97, Instant.now().minusSeconds(20).toString())).startsWith("second shop-second");
        assertThat(interruptions()).isEmpty();

        for (Instant sentAt : new Instant[]{null, Instant.now().minusSeconds(70), Instant.now().plusSeconds(70)}) {
            jdbc.update("DELETE FROM processing_interruptions");
            assertThat(ownerOf(TOPIC, 97, sentAt == null ? null : sentAt.toString())).startsWith("second shop-second");
            assertThat(interruptions()).as("not sent when the ledger began: " + sentAt).hasSize(1);
        }
    }

    /** Intake needs seconds for an entry. Whoever had not claimed a record for an hour before the backup did not send it. */
    @Test
    void aRestoredLedgerForgetsItsStartAndDoubtsOnlyRecentReceiptsOfDamagedRecords() {
        accept(source("first"), TOPIC, "{1}");
        setAside(TOPIC, 1, "first", null);
        setAside(TOPIC, 2, null, null);
        setAside(TOPIC, 3, "first", "readable");
        jdbc.update("UPDATE set_aside_events SET broker_at = '2026-09-01T12:00:00Z', recorded_at = now() - interval '62 minutes'");
        jdbc.queryForObject("SELECT confirm_processing(now() - interval '1 minute')", Timestamp.class);
        login("alerting").update("INSERT INTO set_aside_events (consumer, topic, topic_id, partition, record_offset, broker_at)"
                + " VALUES ('alerting', 'audit-events-enriched', ?, 0, 2, now())", TOPIC);
        jdbc.execute("SELECT forget_ledger()");
        assertThat(interruptions()).isEmpty();
        assertThat(jdbc.queryForList("SELECT FROM ledger_starts")).isEmpty();

        String recent = "UPDATE set_aside_events SET recorded_at = now() - interval '59 minutes' WHERE record_offset = ?";
        jdbc.update(recent, 3);
        jdbc.execute("SELECT forget_ledger()");
        assertThat(interruptions()).isEmpty();
        List<String> told = List.of("OWNER_UNKNOWN 2026-09-02T00:00:00Z");
        for (int damaged : List.of(1, 2)) {
            jdbc.update("DELETE FROM processing_interruptions");
            jdbc.update(recent, damaged);
            for (int again = 0; again < 2; again++) {
                jdbc.execute("SELECT forget_ledger()");
                assertThat(interruptions()).isEqualTo(told);
            }
            jdbc.update("UPDATE set_aside_events SET recorded_at = now() - interval '62 minutes' WHERE record_offset = ?", damaged);
        }

        // Nothing was confirmed yet, so the backup can be of any age
        jdbc.update("DELETE FROM processing_interruptions");
        jdbc.update("DELETE FROM processing_confirmed");
        jdbc.update("UPDATE set_aside_events SET recorded_at = now() - interval '9 days'");
        jdbc.execute("SELECT forget_ledger()");
        assertThat(interruptions()).isEqualTo(told);
    }

    /** Enrichment can be faster than the first entry of a partition. Its customer still gets the receipt, and the notice stays. */
    @Test
    void aRecordThatIsReadBeforeTheVeryFirstEntryIsGivenToItsCustomerLater() {
        assertThat(ownerOf(TOPIC, 0)).isEqualTo("- - -");
        setAside(TOPIC, 0, null, null);
        accept(source("first"), TOPIC, "{0}");
        progress(TOPIC, 1);
        assertThat(sweep()).isOne();
        assertThat(jdbc.queryForObject(RECEIPT, String.class, 0)).isEqualTo("first");
        assertThat(interruptions()).hasSize(1);
    }

    /** Its entry is settled by then, so the ledger would call it nobody's. */
    @Test
    void aRecordThatIsReadAgainKeepsItsReceipt() {
        String sentAt = "2026-09-01T12:00:00Z";
        accept(source("first"), TOPIC, "{7}");
        setAside(TOPIC, 7, null, null);
        jdbc.update("UPDATE set_aside_events SET broker_at = ?::timestamptz", sentAt);
        progress(TOPIC, 9);
        assertThat(sweep()).isOne();
        assertThat(ownerOf(TOPIC, 7, sentAt)).startsWith("first shop-first");
        jdbc.update("DELETE FROM ledger_starts");
        assertThat(ownerOf(TOPIC, 7, sentAt)).startsWith("first shop-first");
        assertThat(interruptions()).as("before the ledger too").isEmpty();

        accept(source("second"), TOPIC, "{9}");
        jdbc.update("UPDATE ledger_starts SET ledgered_from = 0, passed = true");
        check(9, "clock_timestamp()", 0);
        jdbc.queryForObject("SELECT accept_lost_log('audit-events', clock_timestamp())", Long.class);
        String receipts = "SELECT customer_id || ' ' || (log_lost_at = 'infinity') FROM set_aside_events";
        assertThat(jdbc.queryForList(receipts, String.class)).containsExactly("first false");
        assertThat(ownerOf(TOPIC, 7, "2026-09-01T12:00:01Z")).as("a record of the new log").isEqualTo("- - -");
        assertThat(ownerOf(TOPIC, 7, null)).as("nothing proves that it is the same one").isEqualTo("- - -");
        assertThat(jdbc.queryForList(receipts, String.class)).containsExactly("first false");
        assertThat(ownerOf(TOPIC, 7, sentAt)).as("one that the broker has kept").startsWith("first shop-first");
        assertThat(jdbc.queryForList(receipts, String.class)).as("no second receipt").containsExactly("first true");
        assertThat(ownerOf(TOPIC, 9)).as("on record as lost").isEqualTo("- - -");
        assertThat(interruptions()).isEmpty();
    }

    @Test
    void expiredRecordsAreLostToWhoeverTheyWereAcceptedFrom() {
        accept(source("first"), TOPIC, "{1,4,6}");
        accept(source("second"), TOPIC, "{5}");
        accept(source("third"), TOPIC, "{7}");
        progress(TOPIC, 2);
        assertThat(expired(6, "2026-09-01T03:14:15.926Z")).isEqualTo(6);
        assertThat(expired(6, "2026-09-05T00:00:00Z")).as("another worker found the same").isEqualTo(6);
        assertThat(expired(3, "2026-09-05T00:00:00Z")).as("the position never goes back").isEqualTo(6);

        assertThat(outstanding("first")).as("offset 1 was stored, 6 can still be read").isEqualTo("1/1 0");
        assertThat(outstanding("second")).isEqualTo("0/1 0");
        assertThat(outstanding("third")).isEqualTo("1/0 0");
        progress(TOPIC, 8);
        assertThat(sweep()).isEqualTo(2);
        assertThat(outstanding("first")).as("a loss stays").isEqualTo("0/1 0");
        assertThat(interruptions()).as("everybody it concerns is known").isEmpty();
    }

    /** What was accepted before the ledger began can be anybody's. So can what a restored one has forgotten. */
    @Test
    void anExpiryConcernsEverybodyOnlyIfItBeginsBeforeTheLedger() {
        byte[] first = source("first");
        accept(first, TOPIC, "{4}");
        accept(first, TOPIC, "{9}");
        accept(first, TOPIC, "{5}");
        accept(first, NEW_TOPIC, "{0}");
        progress(TOPIC, 3);
        assertThat(expired(4, "2026-09-01T12:00:00Z")).isEqualTo(4);
        assertThat(interruptions()).as("offset 3 is on no record").containsExactly("RECORDS_EXPIRED 2026-09-02T00:00:00Z");
        assertThat(expired(8, "2026-09-05T12:00:00Z")).isEqualTo(8);
        assertThat(interruptions()).as("nothing before 4 is missing any more").hasSize(1);
        assertThat(outstanding("first")).isEqualTo("2/2 0");

        jdbc.update("DELETE FROM ledger_starts");
        assertThat(expired(9, "2026-09-08T12:00:00Z")).isEqualTo(9);
        assertThat(interruptions()).as("restored").hasSize(2);
        accept(first, TOPIC, "{12}");
        assertThat(expired(10, "2026-09-09T12:00:00Z")).isEqualTo(10);
        assertThat(interruptions()).as("and it began again later").hasSize(3);
    }

    /** Else one customer's credential takes the notice of a loss away from all the others. */
    @Test
    void aClaimOfAnEarlierPositionDoesNotMakeTheLedgerOlder() {
        accept(source("second"), TOPIC, "{100}");
        accept(source("first"), TOPIC, "{0}");
        assertThat(expired(50, "2026-09-01T12:00:00Z")).isEqualTo(50);
        assertThat(interruptions()).containsExactly("RECORDS_EXPIRED 2026-09-02T00:00:00Z");
    }

    /** Else everybody learns when the oldest event that is left was accepted, and from how many partitions. */
    @Test
    void lossesOnOneDayAreOneCoarseInterruption() {
        for (int partition = 0; partition < 2; partition++) {
            login("enrichment").queryForObject("SELECT record_expired_records('audit-events', ?, ?, 5, ?::timestamptz)",
                    Long.class, TOPIC, partition, partition == 0 ? "2026-09-01T03:14:15.926Z" : "2026-09-01T19:00:00Z");
        }
        for (String workload : List.of("guest", "reconciliation")) {
            var db = login(workload);
            scoped(db, DEMO, () -> assertThat(db.queryForList("SELECT to_at FROM processing_interruptions", Timestamp.class))
                    .extracting(Timestamp::toInstant).containsExactly(Instant.parse("2026-09-02T00:00:00Z")));
        }
        assertThat(expired(9, "2026-09-01T23:57:00Z")).isEqualTo(9);
        assertThat(interruptions()).as("a source clock may run five minutes ahead")
                .containsExactly("RECORDS_EXPIRED 2026-09-02T00:00:00Z", "RECORDS_EXPIRED 2026-09-03T00:00:00Z");
    }

    @Test
    void anImpossibleExpiryRecordsNothing() {
        progress(TOPIC, 2);
        for (String at : new String[]{null, "-infinity", Instant.now().plusSeconds(3600).toString()}) {
            assertState("22023", () -> expired(6, at));
        }
        assertState("22023", () -> login("enrichment").queryForObject(
                "SELECT record_expired_records('audit-events', ?, 0, NULL, now())", Long.class, TOPIC));
        assertState("55000", () -> login("enrichment").queryForObject(
                "SELECT record_expired_records('audit-events', ?, 0, 6, now())", Long.class, NEW_TOPIC));
        assertThat(interruptions()).isEmpty();
        assertThat(jdbc.queryForObject("SELECT next_offset FROM processing_progress", Long.class)).isEqualTo(2);
    }

    @Test
    void aReplacedTopicIsHeldUntilItsOwnerAcceptsTheLoss() {
        accept(source("first"), TOPIC, "{1,4,5}");
        accept(source("stored"), TOPIC, "{2}");
        setAside(TOPIC, 2, null, null);
        progress(TOPIC, 5);
        byte[] second = source("second");
        accept(second, NEW_TOPIC, "{0}");

        assertThat(outstanding("second")).as("position 0 of another topic").isEqualTo("1/0 0");
        assertState("55000", () -> progress(NEW_TOPIC, 1));
        assertState("55000", () -> login("enrichment").queryForObject(
                "SELECT record_processing_progress('audit-events', ?, 1, 1, NULL, NULL)", Long.class, NEW_TOPIC));
        assertThat(jdbc.queryForList("SELECT next_offset FROM processing_progress", Long.class)).containsExactly(5L);

        String accept = "SELECT accept_replaced_topic('audit-events', ?, '2026-09-01T12:00:00Z')";
        assertThat(jdbc.queryForObject(accept, Long.class, NEW_TOPIC)).as("one event").isOne();
        assertThat(outstanding("first")).isEqualTo("0/1 0");
        assertThat(outstanding("stored")).isEqualTo("0/0 -");
        assertThat(jdbc.queryForObject("SELECT customer_id FROM set_aside_events", String.class)).isEqualTo("stored");
        assertThat(interruptions()).as("everybody it concerns is known").isEmpty();
        assertThat(jdbc.queryForObject("SELECT topic_id || next_offset FROM processing_progress", String.class))
                .isEqualTo(NEW_TOPIC + 0);

        assertThat(progress(NEW_TOPIC, 1)).isOne();
        assertThat(outstanding("second")).isEqualTo("0/0 -");
        assertState("55000", () -> progress(TOPIC, 9));

        accept(second, TOPIC, "{8}");
        assertThat(jdbc.queryForObject(accept, Long.class, NEW_TOPIC)).as("intake noticed the new topic a little later").isOne();
        assertThat(outstanding("second")).isEqualTo("0/1 0");
        assertThat(jdbc.queryForObject("SELECT next_offset FROM processing_progress", Long.class))
                .as("repeating it starts nothing again").isOne();
        for (String id : new String[]{null, "short"}) {
            assertState("22023", () -> jdbc.queryForObject(accept, Long.class, id));
        }
    }

    /** Of a partition without a ledger nobody can say what was in it. */
    @ParameterizedTest
    @CsvSource({"5, 5, 0", "6, 5, 1", ", 5, 1", "0, , 0", "1, , 1", ", , 1"})
    void aReplacedTopicConcernsEverybodyOnlyIfTheLedgerDoesNotReachBackToStorage(Integer ledger, Integer stored, int interruptions) {
        byte[] first = source("first");
        if (ledger != null) {
            accept(first, TOPIC, "{" + ledger + "}");
        }
        if (stored != null) {
            progress(TOPIC, stored);
        }
        String accept = "SELECT accept_replaced_topic('audit-events', ?, '2026-09-01T12:00:00Z')";
        jdbc.queryForObject(accept, Long.class, NEW_TOPIC);
        assertThat(interruptions()).hasSize(interruptions);
        if (stored != null) { // or nothing shows that it is a repetition
            accept(first, TOPIC, "{8}");
            jdbc.queryForObject(accept, Long.class, NEW_TOPIC);
            assertThat(interruptions()).as("a repetition only settles").hasSize(interruptions);
        }
    }

    @Test
    void oneUnknownPartitionOfAReplacedTopicIsEnough() {
        accept(source("first"), TOPIC, "{0}");
        progress(TOPIC, 0);
        login("enrichment").queryForObject("SELECT record_processing_progress('audit-events', ?, 1, 0, NULL, NULL)", Long.class, TOPIC);
        jdbc.queryForObject("SELECT accept_replaced_topic('audit-events', ?, now())", Long.class, NEW_TOPIC);
        assertThat(interruptions()).hasSize(1);
    }

    @Test
    void anEntryThatIsBeingWrittenWhileATopicIsReplacedIsLostToo() {
        progress(TOPIC, 0);
        var intake = onOneConnection(login("ingestion"));
        byte[] first = source("first");
        intake.execute("BEGIN");
        accept(intake, first, TOPIC, "{0}", T, T);
        var replaced = CompletableFuture.supplyAsync(() -> jdbc.queryForObject(
                "SELECT accept_replaced_topic('audit-events', ?, now())", Long.class, NEW_TOPIC));
        while (!replaced.isDone() && Boolean.FALSE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)", Boolean.class))) {
            Thread.onSpinWait();
        }
        assertThat(replaced).isNotDone();
        intake.execute("COMMIT");
        assertThat(replaced).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(1L);
        assertThat(outstanding("first")).isEqualTo("0/1 0");
    }

    /** Two topics of one name have the same positions. A receipt of the second is not a repetition. */
    @Test
    void receiptsOfAReplacedTopicDoNotHideThoseOfTheNewOne() {
        assertThat(setAside(TOPIC, 1, "first", "same")).isOne();
        assertThat(setAside(TOPIC, 1, "first", "same")).isZero();
        assertThat(setAside(NEW_TOPIC, 1, "second", "same")).isOne();
    }

    /** A source can deliver what happened before it was enrolled. That period has a source after all. */
    @Test
    void aSourceRemembersItsEarliestEventBeforeEnrollment() {
        byte[] first = source("first");
        String earliest = "SELECT earliest_event_at FROM ingestion_sources";
        Instant later = Instant.now().plusSeconds(60);
        accept(login("ingestion"), first, TOPIC, "{1}", later, later);
        assertThat(jdbc.queryForObject(earliest, Timestamp.class)).as("nothing before enrollment").isNull();
        for (Instant at : List.of(T, T.minusSeconds(60), T.plusSeconds(60))) {
            accept(login("ingestion"), first, TOPIC, "{2}", at, later);
        }
        assertThat(jdbc.queryForObject(earliest, Timestamp.class).toInstant()).isEqualTo(T.minusSeconds(60));
        assertThat(tenant.<Timestamp>read("first", scope -> scope.queryForObject(earliest, Timestamp.class)).toInstant())
                .isEqualTo(T.minusSeconds(60));
        assertThat(tenant.<List<?>>read("second", scope -> scope.queryForList(earliest))).isEmpty();
        for (String sql : List.of("UPDATE ingestion_sources SET earliest_event_at = now()",
                "UPDATE ingestion_sources SET earliest_event_at = NULL",
                "UPDATE ingestion_sources SET earliest_event_at = '2020-01-01', customer_id = 'second'")) {
            assertThatThrownBy(() -> jdbc.update(sql)).hasMessageContaining("Enrollment is immutable");
        }
        jdbc.update("UPDATE ingestion_sources SET retired_at = now()");
    }

    /** A backup does not know it, but the events that were read again do. */
    @Test
    void theOwnerCanWorkOutEarliestEventsFromStorage() {
        source("first");
        source("second");
        event("same", "first", T, "source_id", "shop-first");
        event("same", "second", Instant.now().plusSeconds(60), "source_id", "shop-second");
        event("foreign", "second", T.minusSeconds(60), "source_id", "shop-first");
        for (int attempt = 0; attempt < 2; attempt++) {
            jdbc.execute("SELECT refresh_earliest_events()");
        }
        assertThat(jdbc.queryForList("SELECT source_id FROM ingestion_sources WHERE earliest_event_at = ?::timestamptz",
                String.class, T.toString())).containsExactly("shop-first");
        assertThat(jdbc.queryForList("SELECT source_id FROM ingestion_sources WHERE earliest_event_at IS NULL",
                String.class)).containsExactly("shop-second");
    }

    /**
     * An event that was accepted can also have ended as a conflict or as lost. The periods between it and the enrollment
     * have to say that its source is not proven.
     */
    @ParameterizedTest
    @ValueSource(strings = {"stored", "conflict", "lost"})
    void afterARestoreASourceAnswersFromItsEarliestEventWhateverBecameOfIt(String fate) throws Exception {
        theLedgerIsKept();
        source("first");
        source("foreign");
        reports("COMPLETE", "COMPLETE");
        Instant early = T.minusSeconds(5400);
        switch (fate) {
            case "stored" -> event("early", "first", early, "source_id", "shop-first");
            case "conflict" -> insert("event_conflicts", "customer_id", "first", "event_id", "early", "source_id", "shop-first",
                    "evidence_key", "customer_id=first/x", "evidence_sha256", "a".repeat(64), "occurred_at", early);
            default -> putOnRecordAsLost("shop-first", early);
        }
        jdbc.execute("SELECT refresh_earliest_events()");
        reports("UNVERIFIED", "COMPLETE");
    }

    /**
     * The release before this one keeps no ledger, and going back to it leaves ours as it was. What it accepted can
     * expire before we read it.
     */
    @Test
    void whatAnOlderReleaseAcceptedInBetweenConcernsEverybodyWhenItExpires() throws Exception {
        theLedgerIsKept();
        expired(5, T.toString());
        reports("COMPLETE", "COMPLETE"); // but it had accepted some of these

        // As in RECOVERY.md
        jdbc.execute("SELECT forget_ledger()");
        expired(10, T.toString());
        reports("INCOMPLETE interruption=1", "INCOMPLETE interruption=1");
    }

    /**
     * The worker can read a damaged record before intake has put it on record. Until then nobody was told that it is
     * accepted. From then on its customer hears of it, and nobody else ever does.
     *
     * @param passed whether storage has passed it too before the entry comes
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDamagedRecordIsInNoReportButThatOfItsCustomer(boolean passed) throws Exception {
        byte[] first = theLedgerIsKept();
        setAsideDamaged(5);
        if (passed) {
            progress(TOPIC, 6);
        }
        reports("COMPLETE", "COMPLETE");
        assertThat(interruptions()).isEmpty();

        accept(first, TOPIC, "{5}");
        reports("UNVERIFIED pending=1", "COMPLETE");
        progress(TOPIC, 6);
        reports("UNVERIFIED pending=1", "COMPLETE");
        for (int sweep = 0; sweep < 2; sweep++) {
            sweep();
            reports("INCOMPLETE setAside=1", "COMPLETE");
        }
    }

    /** Intake can stop for longer than anybody expects. An operator has to decide, and until then the report does not forget the event. */
    @Test
    void anEntryLongAfterTheReceiptStaysPending() throws Exception {
        byte[] first = theLedgerIsKept();
        setAsideDamaged(5);
        jdbc.update("UPDATE set_aside_events SET recorded_at = recorded_at - interval '10 minutes'");
        accept(first, TOPIC, "{4,5}");
        progress(TOPIC, 6);
        for (int sweep = 0; sweep < 2; sweep++) {
            sweep();
            reports("UNVERIFIED pending=1", "COMPLETE");
            assertThat(jdbc.queryForObject(RECEIPT, String.class, 5)).isEqualTo("-");
        }
    }

    @Test
    void aDamagedRecordThatTwoCustomersClaimLeavesNeitherReportComplete() throws Exception {
        byte[] first = theLedgerIsKept();
        setAsideDamaged(5);
        accept(first, TOPIC, "{5}");
        accept(covered("third"), TOPIC, "{5}");
        progress(TOPIC, 6);
        for (int sweep = 0; sweep < 2; sweep++) {
            sweep();
            reports("UNVERIFIED pending=1", "COMPLETE");
            assertThat(report("third")).isEqualTo("UNVERIFIED pending=1");
        }
        check(6, "clock_timestamp()", 0);
        jdbc.queryForObject("SELECT accept_lost_log('audit-events', clock_timestamp())", Long.class);
        setAsideDamaged(5);
        reports("INCOMPLETE lost=1", "COMPLETE");
        assertThat(report("third")).isEqualTo("INCOMPLETE lost=1");
    }

    /**
     * The broker lost an accepted record that nobody had read and gave its position to another one, which is stored. One
     * log never gives a position out twice, so two entries for it are proof of a loss.
     */
    @ParameterizedTest
    @ValueSource(strings = {"third", "first"})
    void aStoredRecordThatIsClaimedTwiceLeavesNoReportOnEitherClaimComplete(String other) throws Exception {
        byte[] first = theLedgerIsKept();
        byte[] second = other.equals("first") ? first : covered(other);
        Instant early = T.minusSeconds(5400);
        accept(login("ingestion"), first, TOPIC, "{4,5,6}", early, early);
        accept(second, TOPIC, "{5}");
        event("stored", other, T);
        progress(TOPIC, 7);
        for (int sweep = 0; sweep < 3; sweep++) {
            assertThat(report("first", early)).as("after sweep " + sweep).isEqualTo("UNVERIFIED pending=1");
            assertThat(report(other)).isEqualTo("UNVERIFIED pending=1");
            assertThat(report("foreign")).isEqualTo("COMPLETE");
            sweep();
        }
        assertThat(jdbc.queryForList("SELECT offsets::text FROM accepted_batches WHERE disputed", String.class))
                .as("the other events of the batch are stored").containsExactly("{5}", "{5}");

        // As in the runbook. The record that is there is proven to be the one that was accepted later
        long there = jdbc.queryForObject("SELECT max(id) FROM accepted_batches", Long.class);
        assertThat(jdbc.queryForObject("SELECT give_disputed_record(?, 5)", Long.class, there)).as("nobody else had it").isNull();
        for (int sweep = 0; sweep < 2; sweep++) {
            assertThat(report("first", early)).isEqualTo("INCOMPLETE lost=1");
            assertThat(report(other)).isEqualTo("COMPLETE");
            sweep();
        }
        assertState("22023", () -> jdbc.queryForObject("SELECT give_disputed_record(?, 5)", Long.class, there));
    }

    /** The receipt would get the time of only one of the two events, and the period of the other one read complete. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aDamagedRecordThatOneCustomerClaimsTwiceIsPendingInBothPeriods(boolean readFirst) throws Exception {
        byte[] first = theLedgerIsKept();
        Instant early = T.minusSeconds(5400);
        if (readFirst) {
            setAsideDamaged(5);
        }
        accept(login("ingestion"), first, TOPIC, "{5}", early, early);
        accept(login("ingestion"), first, TOPIC, "{5}", T, T);
        setAsideDamaged(5);
        progress(TOPIC, 6);
        for (int sweep = 0; sweep < 2; sweep++) {
            sweep();
            assertThat(report("first", early)).isEqualTo("UNVERIFIED pending=1");
            reports("UNVERIFIED pending=1", "COMPLETE");
        }
        assertThat(jdbc.queryForObject("SELECT give_disputed_record(max(id), 5) FROM accepted_batches", Long.class)).isNull();
        for (int sweep = 0; sweep < 2; sweep++) {
            assertThat(report("first", early)).isEqualTo("INCOMPLETE lost=1");
            reports("INCOMPLETE setAside=1", "COMPLETE");
            sweep();
        }
    }

    /** The receipt is of the first event. It must not stand for the second one, however the sweeps fall. */
    @ParameterizedTest
    @CsvSource({"500, {5}", "1, {5}", "500, '{5,9}'"})
    void aReceiptDoesNotCoverALaterEventOfTheSameSource(int atOnce, String later) throws Exception {
        byte[] first = theLedgerIsKept();
        Instant early = T.minusSeconds(5400);
        accept(login("ingestion"), first, TOPIC, "{5}", early, early);
        setAsideDamaged(5);
        jdbc.update("UPDATE accepted_batches SET accepted_at = accepted_at - interval '2 minutes'");
        jdbc.update("UPDATE set_aside_events SET recorded_at = recorded_at - interval '2 minutes'");
        accept(login("ingestion"), first, TOPIC, later, T, T);
        progress(TOPIC, 7);
        for (int sweep = 0; sweep < 4; sweep++) {
            sweep(login("enrichment"), atOnce);
            if (sweep == 1) {
                progress(TOPIC, 10);
            }
            assertThat(report("first")).as("after sweep " + sweep).startsWith("UNVERIFIED pending=");
        }
        reports("UNVERIFIED pending=1", "COMPLETE");
        assertThat(report("first", early)).isEqualTo("INCOMPLETE setAside=1");
    }

    /** Storage has not passed the whole batch of the other claim, so no sweep has looked at it yet. */
    @ParameterizedTest
    @CsvSource({"third, false", "first, false", "first, true"})
    void aDecisionAlsoSettlesAClaimWhoseBatchIsNotStoredYet(String other, boolean damaged) throws Exception {
        byte[] first = theLedgerIsKept();
        byte[] second = other.equals("first") ? first : covered(other);
        Instant early = T.minusSeconds(5400);
        accept(login("ingestion"), first, TOPIC, "{5}", early, early);
        accept(second, TOPIC, "{5,9}");
        if (damaged) {
            setAsideDamaged(5);
        }
        progress(TOPIC, 7);
        sweep();
        assertThat(give("first", 5)).as("nobody else had it").isNull();
        assertThat(report(other)).isEqualTo("INCOMPLETE pending=1 lost=1");
        progress(TOPIC, 10);
        for (int sweep = 0; sweep < 2; sweep++) {
            sweep();
            assertThat(report(other)).isEqualTo("INCOMPLETE lost=1");
            assertThat(report("first", early)).isEqualTo(damaged ? "INCOMPLETE setAside=1" : "COMPLETE");
        }
    }

    /** The records are gone, but storage can have either of the two events. No sweep came in between. */
    @ParameterizedTest
    @CsvSource({"third, {5}, 10", "first, {5}, 10", "third, '{5,8}', 8"})
    void anExpiryDoesNotDecideWhichOfTwoClaimsIsStored(String other, String claimed, int firstLeft) throws Exception {
        byte[] first = theLedgerIsKept();
        byte[] second = other.equals("first") ? first : covered(other);
        Instant early = T.minusSeconds(5400);
        accept(login("ingestion"), first, TOPIC, claimed, early, early);
        progress(TOPIC, 7);
        accept(second, TOPIC, "{5}");
        expired(firstLeft, "2026-09-01T12:00:00Z");
        progress(TOPIC, 12);
        for (int sweep = 0; sweep < 2; sweep++) {
            sweep();
            assertThat(report("first", early)).isEqualTo("UNVERIFIED pending=1");
            assertThat(report(other)).isEqualTo("UNVERIFIED pending=1");
        }
        give("first", 5, early);
        assertThat(report("first", early)).isEqualTo("COMPLETE");
        assertThat(report(other)).isEqualTo("INCOMPLETE lost=1");
    }

    /** Nobody can decide it any more, because the old topic is gone. */
    @ParameterizedTest
    @CsvSource({"{5}, 1", "'{5,9}', 2"})
    void aReplacedTopicEndsItsDisputes(String claimed, int lost) {
        accept(source("first"), TOPIC, claimed);
        accept(source("second"), TOPIC, claimed);
        progress(TOPIC, 7);
        sweep();
        assertThat(jdbc.queryForObject("SELECT accept_replaced_topic('audit-events', ?, now())", Long.class, NEW_TOPIC))
                .as("at most").isEqualTo(2L * lost);
        for (String customer : List.of("first", "second")) {
            assertThat(outstanding(customer)).isEqualTo("0/" + lost + " 0");
        }
    }

    /** The record proves its customer, but neither its event ID nor its source is valid. */
    @ParameterizedTest
    @CsvSource({"first, 0/0 -, 0/1 0", "second, 0/1 0, 0/0 -"})
    void aReceiptWithoutASourceCanBeGivenToo(String owner, String first, String second) {
        accept(source("first"), TOPIC, "{5}");
        accept(source("second"), TOPIC, "{5}");
        setAside(TOPIC, 5, "first", null);
        progress(TOPIC, 6);
        sweep();
        assertThat(give(owner, 5)).as("its claim was still there").isNull();
        assertThat(jdbc.queryForObject(RECEIPT, String.class, 5)).isEqualTo(owner);
        assertThat(outstanding("first")).isEqualTo(first);
        assertThat(outstanding("second")).isEqualTo(second);
    }

    @Test
    void theHolderOfAReceiptWithoutASourceIsNotForgotten() {
        accept(source("second"), TOPIC, "{5}");
        source("first");
        setAside(TOPIC, 5, "first", null);
        progress(TOPIC, 6);
        sweep();
        assertThat(give("second", 5)).isNotNull();
        assertThat(outstanding("first")).startsWith("0/1 ");
        assertThat(outstanding("second")).isEqualTo("0/0 -");
    }

    /** The backup has only the first claim. As in RECOVERY.md, the open dispute was saved, and comes back as lost. */
    @Test
    void anOpenDisputeIsNotForgottenByARestore() throws Exception {
        byte[] first = theLedgerIsKept();
        accept(first, TOPIC, "{5}");
        String backup = copy("COPY accepted_batches (" + NOTED + ") TO STDOUT CSV", null);
        accept(covered("third"), TOPIC, "{5}");
        progress(TOPIC, 6);
        sweep();
        String saved = copy("COPY (SELECT " + NOTED + " FROM accepted_batches WHERE lost OR disputed) TO STDOUT CSV", null);

        jdbc.update("DELETE FROM accepted_batches");
        copy("COPY accepted_batches (" + NOTED + ") FROM STDIN CSV", backup);
        jdbc.execute("SELECT forget_ledger()");
        assertThat(sweep()).as("nothing contradicts it").isOne();
        reports("COMPLETE", "COMPLETE");
        readBack(saved);
        reports("INCOMPLETE lost=1", "COMPLETE");
        assertThat(report("third")).isEqualTo("INCOMPLETE lost=1");
    }

    /**
     * 80,000 events that nobody has read yet, beside many old losses and with statistics from before the backlog.
     * Each of these took minutes, or grew with the square of the backlog.
     */
    @ParameterizedTest
    @ValueSource(strings = {"accept_replaced_topic('audit-events', '" + NEW_TOPIC + "', now())",
                            "record_expired_records('audit-events', '" + TOPIC + "', 0, 99999999, now())",
                            "count(*) FROM settle_accepted_batches(500)",
                            "count(*) FROM outstanding_events('first', '-infinity', 'infinity')"})
    void aLargeBacklogIsLookedThroughInSeconds(String work) {
        boolean stored = work.startsWith("count");
        progress(TOPIC, 0);
        String entries = """
                INSERT INTO accepted_batches (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at, lost)
                SELECT 'audit-events', ?, 0, %s, 'first', 'db-first', now(), now(), now() - interval '1 hour', ? FROM generate_series(0, ?) i""";
        jdbc.execute("ALTER TABLE accepted_batches SET (autovacuum_enabled = false)");
        try {
            jdbc.update(entries.formatted("ARRAY[i::bigint]"), TOPIC, true, 29_999);
            jdbc.execute("ANALYZE accepted_batches");
            jdbc.update(entries.formatted("ARRAY(SELECT i / 4 * 2000 + i % 4 + 4 * k FROM generate_series(0, 499) k)"),
                    TOPIC, false, stored ? 2999 : 159);
            jdbc.update("UPDATE processing_progress SET verified_at = now(), next_offset = ?", stored ? 99_999_999 : 0);
            if (work.contains("outstanding_events")) {
                tenant.read("first", (JdbcOperations scope) -> {
                    scope.execute("SET LOCAL statement_timeout = '8s'");
                    return scope.queryForList("SELECT " + work);
                });
            } else {
                jdbc.execute((ConnectionCallback<Void>) connection -> {
                    try (var statement = connection.createStatement()) {
                        statement.execute("SET statement_timeout = '8s'");
                        statement.execute("SELECT " + work);
                        statement.execute("RESET statement_timeout");
                    }
                    return null;
                });
            }
        } finally {
            jdbc.execute("ALTER TABLE accepted_batches RESET (autovacuum_enabled)");
        }
    }

    /** Enrichment can write the receipt just before intake writes the entry. */
    @Test
    void theHolderOfAnEarlyReceiptWithoutASourceLosesNothingByGettingIt() {
        byte[] first = source("first");
        setAside(TOPIC, 5, "first", null);
        accept(first, TOPIC, "{5}");
        accept(source("second"), TOPIC, "{5}");
        progress(TOPIC, 6);
        sweep();
        assertThat(give("first", 5)).isNull();
        assertThat(outstanding("first", Instant.EPOCH, T.plusSeconds(3600))).isEqualTo("0/0 -");
        assertThat(outstanding("second")).isEqualTo("0/1 0");
    }

    /** Requests of many customers are on their way at once, so their positions alternate. */
    @Test
    void entriesThatOnlyOverlapAreNotDisputed() {
        byte[] first = source("first");
        accept(first, TOPIC, "{4,6,9}");
        accept(source("second"), TOPIC, "{5,7,8}");
        accept(first, NEW_TOPIC, "{4,5}");
        progress(TOPIC, 10);
        assertThat(outstanding("first")).isEqualTo("2/0 0");
        assertThat(outstanding("second")).isEqualTo("0/0 -");
        assertThat(sweep()).isEqualTo(2);
    }

    /** What was accepted after the last check of a log that is known to be lost can be of the new log. */
    @Test
    void anEntryOfTheNewLogDoesNotDisputeWhatIsStoredFromTheOldOne() {
        byte[] first = source("first");
        accept(first, TOPIC, "{5}");
        progress(TOPIC, 6);
        accept(source("second"), TOPIC, "{5}");
        check(6, "clock_timestamp()", 3);
        assertThat(outstanding("first")).isEqualTo("0/0 -");
        assertThat(sweep()).isOne();
        assertThat(outstanding("second")).isEqualTo("1/0 0");
    }

    /** One claim got the receipt and was settled before the backup. The other one came later, and a restore forgets the dispute. */
    @Test
    void aDisputeThatIsNewerThanTheBackupConcernsEverybodyAfterTheRestore() throws Exception {
        byte[] first = theLedgerIsKept();
        byte[] third = covered("third");
        accept(third, TOPIC, "{5}");
        setAsideDamaged(5);
        progress(TOPIC, 6);
        assertThat(sweep()).isOne();
        jdbc.queryForObject("SELECT confirm_processing(clock_timestamp())", Timestamp.class);
        reports("COMPLETE", "COMPLETE");
        accept(first, TOPIC, "{5}");
        sweep();
        reports("UNVERIFIED pending=1", "COMPLETE");
        // The backup is from before that entry
        jdbc.update("DELETE FROM accepted_batches WHERE customer_id = 'first'");

        jdbc.execute("SELECT forget_ledger()");
        reports("INCOMPLETE interruption=1", "INCOMPLETE interruption=1");
        assertThat(report("third")).isEqualTo("INCOMPLETE setAside=1 interruption=1");
    }

    /**
     * The backup has some of the claims on a record that nobody had read yet. The first customer's came after it.
     * The ledger can have begun again before the record is read.
     */
    @ParameterizedTest
    @CsvSource({"1, false", "1, true", "2, false", "2, true"})
    void aClaimOnAnUnreadRecordThatTheRestoreForgotConcernsEverybody(int known, boolean begunAgain) throws Exception {
        byte[] first = theLedgerIsKept();
        byte[] third = covered("third");
        accept(third, TOPIC, "{5}");
        if (known == 2) {
            accept(covered("fourth"), TOPIC, "{5}");
        }
        accept(first, TOPIC, "{5}");
        jdbc.queryForObject("SELECT confirm_processing(clock_timestamp())", Timestamp.class);
        reports("UNVERIFIED pending=1", "COMPLETE");
        // The backup is from before that entry
        jdbc.update("DELETE FROM accepted_batches WHERE customer_id = 'first'");

        jdbc.execute("SELECT forget_ledger()");
        if (begunAgain) {
            accept(third, TOPIC, "{9}");
        }
        setAsideDamaged(5);
        progress(TOPIC, 10);
        sweep();
        reports("INCOMPLETE interruption=1", "INCOMPLETE interruption=1");
        assertThat(report("third")).isEqualTo(known == 1 ? "INCOMPLETE setAside=1 interruption=1" : "INCOMPLETE pending=1 interruption=1");
    }

    /** Under a worker that went on, the last confirmation says nothing about when the claim got lost. */
    @Test
    void aDisputeThatAFailoverForgotConcernsEverybodyHoweverLateTheOwnerIs() throws Exception {
        theLedgerIsKept();
        accept(covered("third"), TOPIC, "{5}");
        setAsideDamaged(5);
        progress(TOPIC, 6);
        assertThat(sweep()).isOne();
        jdbc.update("UPDATE set_aside_events SET recorded_at = now() - interval '2 hours'");
        jdbc.queryForObject("SELECT confirm_processing(clock_timestamp())", Timestamp.class);
        jdbc.execute("SELECT forget_ledger()");
        reports("COMPLETE", "COMPLETE"); // but the first customer had claimed that record too

        // As in PUBLICATION.md
        jdbc.execute("SELECT note_interruption(clock_timestamp() - interval '2 hours', 'OWNER_UNKNOWN')");
        reports("INCOMPLETE interruption=1", "INCOMPLETE interruption=1");
    }

    /**
     * The broker lost a record that nobody had read and gave its position to
     * another customer's. Both claims are honest, and the dispute is the only sign.
     */
    @Test
    void aClaimWhoseEventIsGoneIsKeptAsLost() throws Exception {
        accept(theLedgerIsKept(), TOPIC, "{5}");
        accept(covered("third"), TOPIC, "{5}");
        setAsideDamaged(5);
        progress(TOPIC, 6);
        sweep();
        reports("UNVERIFIED pending=1", "COMPLETE");

        // As in the runbook. The record that is there is proven to be the third customer's
        assertThat(give("third", 5)).as("nobody had it").isNull();
        for (int sweep = 0; sweep < 2; sweep++) {
            reports("INCOMPLETE lost=1", "COMPLETE");
            assertThat(report("third")).isEqualTo("INCOMPLETE setAside=1");
            sweep();
        }

        // Nothing else tells its customer. So the row must never be deleted
        jdbc.update("DELETE FROM accepted_batches WHERE customer_id = 'first'");
        reports("COMPLETE", "COMPLETE");
    }

    /**
     * The receipt can stand for the event of the customer that has it. When the record is given to another one, that
     * event is lost, and its time stays where it was.
     *
     * @param settled whether the claim that got the receipt is settled, so that nothing but the receipt knows of it
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aRecordIsGivenToItsOwnerWithoutForgettingTheEventOfWhoeverHadIt(boolean settled) throws Exception {
        byte[] first = theLedgerIsKept();
        Instant early = T.minusSeconds(5400);
        accept(login("ingestion"), covered("third"), TOPIC, "{5}", early, early);
        setAsideDamaged(5);
        progress(TOPIC, 6);
        if (settled) {
            assertThat(sweep()).isOne();
        }
        accept(login("ingestion"), first, TOPIC, "{5}", T, T);
        progress(TOPIC, 6);
        sweep();
        reports("UNVERIFIED pending=1", "COMPLETE");

        Long lost = give("first", 5);
        if (settled) {
            assertThat(jdbc.queryForObject("SELECT customer_id FROM accepted_batches WHERE id = ? AND lost", String.class, lost)).isEqualTo("third");
        } else {
            assertThat(lost).as("its own claim was still there, and is on record as lost now").isNull();
        }
        for (int sweep = 0; sweep < 2; sweep++) {
            reports("INCOMPLETE setAside=1", "COMPLETE");
            assertThat(report("first", early)).as("the time of the other customer's event").isEqualTo("COMPLETE");
            assertThat(report("third", early)).isEqualTo("INCOMPLETE lost=1");
            assertThat(report("third")).isEqualTo("COMPLETE");
            sweep();
        }
    }

    @Test
    void anEventWithoutATimeThatLosesItsReceiptIsInEveryPeriod() throws Exception {
        byte[] first = theLedgerIsKept();
        accept(covered("third"), TOPIC, "{5}");
        setAsideDamaged(5);
        progress(TOPIC, 6);
        assertThat(sweep()).isOne();
        accept(first, TOPIC, "{5,6}");
        setAsideDamaged(6);
        accept(source("second"), TOPIC, "{6}");
        progress(TOPIC, 7);
        sweep();

        give("first", 5);
        assertThat(report("third")).isEqualTo("INCOMPLETE lost=1");
        assertThat(report("third", T.minusSeconds(5400))).isEqualTo("INCOMPLETE lost=1");
        assertThat(jdbc.queryForObject("SELECT offsets::text FROM accepted_batches WHERE id = ?", String.class, disputed("first")))
                .as("the other position is not decided").isEqualTo("{6}");
        reports("INCOMPLETE setAside=2", "COMPLETE");
        assertState("22023", () -> give("first", 5));
        assertState("22023", () -> jdbc.queryForObject("SELECT give_disputed_record(?, NULL)", Long.class, disputed("first")));
        assertState("22023", () -> jdbc.queryForObject("SELECT give_disputed_record(-1, 6)", Long.class));
    }

    /** A later claim of the same source on that position is about another event, so it says nothing about the first one. */
    @Test
    void anotherClaimOfTheSameSourceDoesNotHideTheEventThatLosesItsReceipt() throws Exception {
        byte[] first = theLedgerIsKept();
        byte[] third = covered("third");
        Instant early = T.minusSeconds(5400);
        accept(login("ingestion"), third, TOPIC, "{5}", early, early.plusSeconds(10));
        setAsideDamaged(5);
        progress(TOPIC, 6);
        assertThat(sweep()).isOne();
        accept(third, TOPIC, "{5}");
        accept(first, TOPIC, "{5}");
        progress(TOPIC, 6);
        sweep();

        assertThat(give("first", 5)).isNotNull();
        assertThat(report("third", early)).isEqualTo("INCOMPLETE lost=1");
        assertThat(report("third")).isEqualTo("INCOMPLETE lost=2");
        reports("INCOMPLETE setAside=1", "COMPLETE");
    }

    /** By the time that a dispute shows such a loss, the ledger has settled the other events that are gone. */
    @Test
    void anAcceptedEventThatIsFoundMissingLaterIsPutOnRecordAgain() throws Exception {
        accept(theLedgerIsKept(), TOPIC, "{5}");
        progress(TOPIC, 6);
        assertThat(sweep()).isOne();
        assertThat(jdbc.update("UPDATE accepted_batches SET lost = true WHERE customer_id = 'first'")).as("nothing is left to mark").isZero();
        reports("COMPLETE", "COMPLETE");

        putOnRecordAsLost("db-first");
        for (int sweep = 0; sweep < 2; sweep++) {
            reports("INCOMPLETE lost=1", "COMPLETE");
            sweep();
        }
    }

    /** The backup knows nothing of it. As in RECOVERY.md */
    @Test
    void aLossThatWasPutOnRecordAfterTheBackupIsPutOnRecordAgainAfterTheRestore() throws Exception {
        theLedgerIsKept();
        putOnRecordAsLost("db-first");
        reports("INCOMPLETE lost=1", "COMPLETE");
        String lost = copy("COPY (SELECT " + NOTED + " FROM accepted_batches WHERE lost OR disputed) TO STDOUT CSV", null);

        jdbc.update("DELETE FROM accepted_batches");
        jdbc.execute("SELECT forget_ledger()");
        reports("COMPLETE", "COMPLETE");

        for (int time = 0; time < 2; time++) {
            readBack(lost);
            reports("INCOMPLETE lost=1", "COMPLETE");
        }
    }

    @Test
    void anInterruptionThatWasNotedAfterTheBackupIsNotedAgainAfterTheRestore() throws Exception {
        theLedgerIsKept();
        jdbc.execute("SELECT note_interruption('" + T + "', 'RECORDS_EXPIRED')");
        String before = report("first");
        assertThat(before).endsWith("interruption=1").doesNotStartWith("COMPLETE");
        String interruptions = copy("COPY (TABLE processing_interruptions) TO STDOUT CSV", null);

        jdbc.update("DELETE FROM processing_interruptions");
        reports("COMPLETE", "COMPLETE");

        jdbc.execute("CREATE TABLE noted AS TABLE processing_interruptions WITH NO DATA");
        copy("COPY noted FROM STDIN CSV", interruptions);
        jdbc.update("INSERT INTO processing_interruptions TABLE noted ON CONFLICT DO NOTHING");
        jdbc.execute("DROP TABLE noted");
        reports(before, before);
    }

    /**
     * The event was stored before the log was cut behind the backup's position, so nothing was lost then and nobody noted
     * anything. The restored worker finds its last record where it was, and the new log passes the position of the event.
     */
    @Test
    void aLostLogThatIsNotFoundAgainAfterTheRestoreConcernsEverybody() throws Exception {
        accept(theLedgerIsKept(), TOPIC, "{5}");
        jdbc.execute("CREATE TABLE backup_batches AS SELECT " + NOTED + " FROM accepted_batches");
        jdbc.execute("CREATE TABLE backup_progress AS TABLE processing_progress");
        progress(TOPIC, 10);
        assertThat(sweep()).isOne();
        check(10, "clock_timestamp()", 3);
        assertThat(jdbc.queryForObject("SELECT accept_lost_log('audit-events', clock_timestamp())", Long.class)).isZero();
        assertThat(interruptions()).isEmpty();
        reports("COMPLETE", "COMPLETE");

        jdbc.update("DELETE FROM accepted_batches");
        jdbc.update("DELETE FROM processing_progress");
        jdbc.update("INSERT INTO accepted_batches (" + NOTED + ") TABLE backup_batches");
        jdbc.update("INSERT INTO processing_progress TABLE backup_progress");
        jdbc.execute("DROP TABLE backup_batches, backup_progress");
        jdbc.execute("SELECT forget_ledger()");
        reports("UNVERIFIED pending=1", "COMPLETE");
        progress(TOPIC, 12);
        assertThat(sweep()).isOne();
        reports("COMPLETE", "COMPLETE"); // but nobody has the event

        // As in RECOVERY.md
        jdbc.execute("SELECT note_interruption(clock_timestamp(), 'RECORDS_EXPIRED')");
        reports("INCOMPLETE interruption=1", "INCOMPLETE interruption=1");
    }

    private static final String NOTED = "topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at";

    private void readBack(String saved) {
        jdbc.execute("CREATE TABLE noted AS SELECT " + NOTED + " FROM accepted_batches WHERE false");
        copy("COPY noted FROM STDIN CSV", saved);
        jdbc.update("INSERT INTO accepted_batches (" + NOTED + ", lost) SELECT n.*, true FROM (TABLE noted EXCEPT SELECT "
                + NOTED + " FROM accepted_batches WHERE lost OR disputed) n");
        jdbc.execute("DROP TABLE noted");
    }

    /** What psql does with a file. */
    private String copy(String sql, String in) {
        return jdbc.execute((ConnectionCallback<String>) connection -> {
            var copies = connection.unwrap(PGConnection.class).getCopyAPI();
            var out = new StringWriter();
            try {
                if (in == null) {
                    copies.copyOut(sql, out);
                } else {
                    copies.copyIn(sql, new StringReader(in));
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return out.toString();
        });
    }

    /** As in PUBLICATION.md */
    private void putOnRecordAsLost(String source) {
        putOnRecordAsLost(source, T);
    }

    private void putOnRecordAsLost(String source, Instant at) {
        assertThat(jdbc.update("""
                INSERT INTO accepted_batches (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, lost)
                SELECT p.topic, p.topic_id, p.partition, '{0}', s.customer_id, s.source_id, ?::timestamptz, ?::timestamptz, true
                  FROM ingestion_sources s, processing_progress p
                 WHERE s.source_id = ? AND p.topic = 'audit-events' AND p.partition = ?""", at.toString(), at.toString(), source, 0)).isOne();
    }

    /** The entries of what was stored are settled, so the ledger no longer says whose the records are that are read again. */
    @Test
    void aDamagedRecordThatIsReadAgainAfterALostLogIsInNoReportButThatOfItsCustomer() throws Exception {
        byte[] first = theLedgerIsKept();
        accept(first, TOPIC, "{5}");
        event("stored", "first", T);
        progress(TOPIC, 6);
        assertThat(sweep()).isOne();
        reports("COMPLETE", "COMPLETE");
        check(6, "clock_timestamp()", 0);
        jdbc.queryForObject("SELECT accept_lost_log('audit-events', clock_timestamp())", Long.class);

        setAsideDamaged(5);
        reports("COMPLETE", "COMPLETE");
        assertThat(jdbc.queryForObject(RECEIPT, String.class, 5)).isEqualTo("-");
        assertThat(interruptions()).isEmpty();
        accept(first, TOPIC, "{5}"); // if it is of the new log after all
        reports("UNVERIFIED pending=1", "COMPLETE");
        progress(TOPIC, 6);
        sweep();
        reports("INCOMPLETE setAside=1", "COMPLETE");

        accept(first, TOPIC, "{7}");
        check(6, "clock_timestamp()", 0);
        jdbc.queryForObject("SELECT accept_lost_log('audit-events', clock_timestamp())", Long.class);
        reports("INCOMPLETE setAside=1 lost=1", "COMPLETE");
        setAsideDamaged(7);
        progress(TOPIC, 8);
        sweep();
        reports("INCOMPLETE setAside=1 lost=1", "COMPLETE");
    }

    /** Two customers with a database that covers the period, and a ledger that begins at 0. */
    private byte[] theLedgerIsKept() {
        byte[] first = covered("first");
        covered("foreign");
        accept(first, TOPIC, "{0}");
        progress(TOPIC, 1);
        assertThat(sweep()).isOne();
        return first;
    }

    private byte[] covered(String customer) {
        String source = "db-" + customer;
        insert("ingestion_sources", "source_id", source, "customer_id", customer, "kind", "mysql", "approval_ref", "A",
                "mysql_instance", UUID.randomUUID(), "dedicated", true, "enrolled_at", T.minusSeconds(7200));
        insert("source_coverage", "customer_id", customer, "source_id", source, "span", 1, "claimed_from", T.minusSeconds(7200),
                "covered_from", T.minusSeconds(7200), "covered_to", T.plusSeconds(7200), "opened_because", "FIRST_ENROLLMENT",
                "confirmed_at", T.plusSeconds(7200));
        return credential(source);
    }

    /** As enrichment does it. */
    private void setAsideDamaged(long offset) {
        login("enrichment").update("""
                INSERT INTO set_aside_events (consumer, topic, topic_id, partition, record_offset, customer_id, source_id, occurred_at, broker_at)
                SELECT 'enrichment', 'audit-events', ?, 0, ?, o.*, ?::timestamptz
                FROM owner_of_damaged('audit-events', ?, 0, ?, ?::timestamptz) o
                ON CONFLICT DO NOTHING""", TOPIC, offset, T.toString(), TOPIC, offset, T.toString());
    }

    private long disputed(String customer) {
        return jdbc.queryForObject("SELECT id FROM accepted_batches WHERE disputed AND customer_id = ?", Long.class, customer);
    }

    /** The owner has proven that the disputed record is this customer's. */
    private Long give(String customer, long offset) {
        return jdbc.queryForObject("SELECT give_disputed_record(?, ?)", Long.class, disputed(customer), offset);
    }

    /** For a customer with several disputed claims: the one of this time. */
    private void give(String customer, long offset, Instant at) {
        jdbc.queryForList("SELECT give_disputed_record(id, ?) FROM accepted_batches WHERE disputed AND customer_id = ? AND earliest = ?::timestamptz",
                offset, customer, at.toString());
    }

    private void reports(String first, String foreign) throws Exception {
        assertThat(report("first")).isEqualTo(first);
        assertThat(report("foreign")).as("somebody else").isEqualTo(foreign);
    }

    /** The status that this customer reads, and every count that is not 0. */
    private String report(String customer) throws Exception {
        return report(customer, T);
    }

    private String report(String customer, Instant around) throws Exception {
        boolean early = around.isBefore(T);
        String summary = mockMvc.perform(as(customer, get("/api/v1/reports/soc2/summary"))
                        .param("from", T.minusSeconds(early ? 7200 : 3600).toString()).param("to", T.plusSeconds(early ? -3600 : 3600).toString()))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        Map<String, Object> coverage = JsonPath.read(summary, "$.coverage");
        var found = new StringBuilder((String) coverage.get("status"));
        for (var count : List.of("setAside", "setAsideUndated", "pendingCount", "lostCount", "interruptionCount")) {
            if ((int) coverage.get(count) > 0) {
                found.append(' ').append(count.replace("Count", "")).append('=').append(coverage.get(count));
            }
        }
        return found.toString();
    }

    private byte[] source(String customer) {
        insert("ingestion_sources", "source_id", "shop-" + customer, "customer_id", customer, "kind", "api", "approval_ref", "A");
        return credential("shop-" + customer);
    }

    private byte[] credential(String source) {
        return jdbc.queryForObject("SELECT sha256(convert_to(token, 'UTF8')) FROM issue_ingestion_credential(?)", byte[].class, source);
    }

    private void accept(byte[] credential, String topicId, String offsets) {
        accept(login("ingestion"), credential, topicId, offsets, T, T.plusSeconds(10));
    }

    private static void accept(JdbcTemplate intake, byte[] credential, String topicId, String offsets, Instant earliest, Instant latest) {
        intake.queryForObject("SELECT record_accepted_batch(?, 'audit-events', ?, 0, ?::bigint[], ?::timestamptz, ?::timestamptz)",
                (row, i) -> true, credential, topicId, offsets, earliest == null ? null : earliest.toString(), latest.toString());
    }

    /** Since everything that is on record so far. */
    private void aMinutePasses() {
        jdbc.update("UPDATE accepted_batches SET accepted_at = accepted_at - interval '1 minute'");
        jdbc.update("UPDATE processing_progress SET verified_at = verified_at - interval '1 minute'");
    }

    /** A worker stores up to there, and then finds the log intact. */
    private long progress(String topicId, long next) {
        var worker = login("enrichment");
        long stored = progress(worker, topicId, next);
        worker.queryForList("SELECT record_position_check('audit-events', ?, 0, ?, clock_timestamp(), NULL)", topicId, stored);
        return stored;
    }

    private static long progress(JdbcTemplate worker, String topicId, long next) {
        return worker.queryForObject("SELECT record_processing_progress('audit-events', ?, 0, ?, 1, 5)", Long.class, topicId, next);
    }

    private void check(long held, String at, Integer breaksAt) {
        check(login("enrichment"), held, at, breaksAt);
    }

    private static void check(JdbcTemplate worker, long held, String at, Integer breaksAt) {
        worker.queryForList("SELECT record_position_check('audit-events', ?, 0, ?, " + at + ", ?)", TOPIC, held, breaksAt);
    }

    private long expired(long firstLeft, String at) {
        return login("enrichment").queryForObject("SELECT record_expired_records('audit-events', ?, 0, ?, ?::timestamptz)",
                Long.class, TOPIC, firstLeft, at);
    }

    private int sweep() {
        return sweep(login("enrichment"), 100);
    }

    private static int sweep(JdbcTemplate worker, int size) {
        return worker.queryForObject("SELECT settled FROM settle_accepted_batches(?)", Integer.class, size);
    }

    private String ownerOf(String topicId, long offset) {
        return ownerOf(topicId, offset, "2026-09-01T12:00:00Z");
    }

    /** Customer, source and day, as the worker finds them for a damaged record. */
    private String ownerOf(String topicId, long offset, String sentAt) {
        return login("enrichment").queryForObject("""
                SELECT concat_ws(' ', coalesce(customer_id, '-'), coalesce(source_id, '-'),
                                 coalesce((occurred_at AT TIME ZONE 'UTC')::date::text, '-'))
                FROM owner_of_damaged('audit-events', ?, 0, ?, ?::timestamptz)""", String.class, topicId, offset, sentAt);
    }

    private int setAside(String topicId, long offset, String customer, String event) {
        return login("enrichment").update("""
                INSERT INTO set_aside_events (consumer, topic, topic_id, partition, record_offset, customer_id, event_id, broker_at)
                VALUES ('enrichment', 'audit-events', ?, 0, ?, ?, ?, now()) ON CONFLICT DO NOTHING""", topicId, offset, customer, event);
    }

    private String outstanding(String customer) {
        return outstanding(customer, T.minusSeconds(3600), T.plusSeconds(3600));
    }

    /** Pending, lost, and the seconds from T to the earliest of them. */
    private String outstanding(String customer, Instant from, Instant to) {
        return tenant.read(customer, (JdbcOperations scope) -> scope.queryForObject("""
                SELECT pending || '/' || lost || ' ' || coalesce(extract(epoch FROM earliest - ?::timestamptz)::int::text, '-')
                FROM outstanding_events(?, ?::timestamptz, ?::timestamptz)""", String.class, T.toString(), customer, from.toString(), to.toString()));
    }

    private List<Long> ledger() {
        return jdbc.queryForList("SELECT id FROM accepted_batches", Long.class);
    }

    private List<String> interruptions() {
        return jdbc.query("SELECT reason, to_at FROM processing_interruptions ORDER BY to_at",
                (row, i) -> row.getString(1) + " " + row.getTimestamp(2).toInstant());
    }

    private static void refused(String why, Runnable read) {
        assertThatThrownBy(read::run).as(why).rootCause().hasMessageContaining("no customer");
    }

    private static void assertState(String state, Runnable call) {
        assertThatThrownBy(call::run).isInstanceOf(DataAccessException.class).rootCause()
                .isInstanceOfSatisfying(SQLException.class, failure -> assertThat(failure.getSQLState()).isEqualTo(state));
    }
}

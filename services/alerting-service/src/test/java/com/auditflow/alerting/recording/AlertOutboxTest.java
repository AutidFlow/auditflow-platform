package com.auditflow.alerting.recording;

import com.auditflow.alerting.matching.Match;
import com.auditflow.alerting.recording.AlertOutbox.Attempt;
import com.auditflow.alerting.testing.TestDatabase;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AlertRule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.auditflow.alerting.testing.TestDatabase.alertsFor;
import static com.auditflow.alerting.testing.TestDatabase.delivery;
import static com.auditflow.alerting.testing.TestDatabase.event;
import static com.auditflow.alerting.testing.TestDatabase.failures;
import static com.auditflow.alerting.testing.TestDatabase.jdbc;
import static com.auditflow.alerting.testing.TestDatabase.rule;
import static com.auditflow.alerting.testing.TestDatabase.save;
import static com.auditflow.alerting.testing.TestDatabase.savedEvent;
import static com.auditflow.alerting.testing.TestDatabase.timePasses;
import static java.time.Duration.ofMillis;
import static java.time.Duration.ofMinutes;
import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers(disabledWithoutDocker = true)
class AlertOutboxTest {

    private final AlertOutbox outbox = outbox(ofMinutes(5));

    private static AlertOutbox outbox(Duration cooldown) {
        return new AlertOutbox(jdbc(), TestDatabase.transactions(), cooldown);
    }

    @BeforeEach
    void emptyDatabase() {
        TestDatabase.empty();
    }

    /** One event trips one rule. */
    private void fires(AlertRule rule, String eventId) {
        outbox.record(List.of(new Match(rule, savedEvent(eventId, rule.getCustomerId()))));
    }

    /** Ends a claim after a quick attempt. No receiver asked us to wait. */
    private static boolean settle(AlertOutbox outbox, Alert alert, List<String> notified, Duration retryIn) {
        String failure = notified.containsAll(alert.owed()) ? null : "HTTP 500";
        return outbox.settle(alert, notified, retryIn, new Attempt(failure, Duration.ZERO, false, false));
    }

    /** Every column of every alert. */
    private static List<String> history() {
        return jdbc().queryForList("SELECT to_jsonb(h)::text FROM alert_history h ORDER BY alert_id", String.class);
    }

    private List<Alert> claim(int max) {
        return outbox.claim(max, max, ofMinutes(1));
    }

    @Test
    void customerOwnershipIsRequiredInMemoryAndAtTheStorageBoundary() {
        AlertRule rule = save(rule("r1", "acme", "slack"));
        assertThatThrownBy(() -> new Match(rule, event("e1", "other").build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> jdbc().update("""
                INSERT INTO alert_history (alert_id, customer_id, event_id, rule_id)
                VALUES ('a1', 'other', 'e1', 'r1')"""))
                .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
        assertThat(alertsFor("e1")).isEmpty();
    }

    @Test
    void aStaleRuleCannotBeLinkedToAnIdReusedByAnotherCustomer() {
        AlertRule stale = save(rule("r1", "acme", "slack").name("Old rule"));
        jdbc().update("DELETE FROM alert_rules");
        save(rule("r1", "other", "email").name("Another customer"));
        fires(stale, "e1");
        assertThat(alertsFor("e1")).singleElement().satisfies(row -> assertThat(row)
                .containsEntry("customer_id", "acme").containsEntry("rule_id", null)
                .containsEntry("rule_name", "Old rule").containsEntry("channels", "slack"));
    }

    @Test
    void anAlertKeepsWhatItsRuleSaidWhenItFired() {
        AlertRule rule = save(rule("r1", "acme", "slack", "email").name("Too many failures"));

        fires(rule, "e1");
        jdbc().update("DELETE FROM alert_rules");

        assertThat(alertsFor("e1")).singleElement().satisfies(alert -> assertThat(alert)
                .containsEntry("customer_id", "acme").containsEntry("rule_id", "r1")
                .containsEntry("rule_name", "Too many failures").containsEntry("channels", "slack,email")
                .containsEntry("delivery", "PENDING").containsEntry("attempts", 0)
                .containsEntry("notified_channels", null));
    }

    @Test
    void onlyCommittedEvidenceCanStartACooldownOrClaimAnAlertId() {
        AlertOutbox sender = new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
        AlertRule rule = save(rule("r1", "acme", "slack"));
        var canonical = savedEvent("same", "acme");
        var changed = new Match(rule, canonical.toBuilder().action("CHANGED").build());
        savedEvent("other-only", "globex");
        sender.record(List.of(changed, new Match(rule, event("other-only", "acme").build())));
        assertThat(jdbc().queryForObject("SELECT count(*) FROM alert_history", Long.class)).isZero();

        Match valid = new Match(rule, canonical);
        sender.record(List.of(changed, valid, valid, changed));
        sender.record(List.of(valid));
        assertThat(alertsFor("same")).singleElement().satisfies(row -> assertThat(row)
                .containsEntry("delivery", "PENDING")
                .containsEntry("evidence_key", "customer_id=acme/same.jsonl")
                .containsEntry("evidence_sha256", EvidenceJson.digest(canonical)));
    }

    @Test
    void senderCanNeitherInventNorChangeTheEvidenceForAReceipt() {
        var sender = TestDatabase.sender();
        var canonical = savedEvent("same", "acme");
        String digest = EvidenceJson.digest(canonical);
        String insert = """
                INSERT INTO alert_history (alert_id, customer_id, event_id, evidence_key, evidence_sha256)
                VALUES ('invalid', 'acme', 'same', ?, ?)
                """;
        assertThatThrownBy(() -> sender.update(insert, null, null)).isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> sender.update(insert, "customer_id=acme/other.jsonl", digest))
                .isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> sender.update(insert, "customer_id=acme/same.jsonl", "a".repeat(64)))
                .isInstanceOf(DataAccessException.class);
        outbox.record(List.of(new Match(save(rule("r1", "acme", "slack")), canonical)));
        for (String column : List.of("evidence_sha256", "evidence_key")) {
            assertThatThrownBy(() -> sender.update("UPDATE alert_history SET " + column + " = NULL"))
                    .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("permission denied");
        }
        assertThat(alertsFor("same")).singleElement().satisfies(row -> assertThat(row)
                .containsEntry("evidence_key", "customer_id=acme/same.jsonl").containsEntry("evidence_sha256", digest));
    }

    @Test
    void aRedeliveredEventIsTheSameAlert() {
        AlertRule rule = save(rule("r1", "acme", "slack"));
        Match match = new Match(rule, savedEvent("e1", "acme"));

        outbox.record(List.of(match, match));
        assertThat(alertsFor("e1")).hasSize(1);
        assertThat(delivery("e1")).isEqualTo("PENDING");

        // sent in the meantime, delivered by Kafka again, by another instance
        settle(outbox, claim(1).get(0), List.of("slack"), null);
        outbox(ofMinutes(5)).record(List.of(match));
        assertThat(alertsFor("e1")).hasSize(1);
        assertThat(delivery("e1")).isEqualTo("SENT");
        assertThat(claim(1)).isEmpty();
    }

    @Test
    void theSameEventIdOfAnotherCustomerIsAnotherAlert() {
        fires(save(rule("r1", "acme", "slack")), "e1");
        fires(save(rule("r2", "globex", "slack")), "e1");

        assertThat(alertsFor("e1")).extracting(alert -> alert.get("alert_id")).doesNotHaveDuplicates().hasSize(2);
    }

    @Test
    void aRuleThatHasJustAlertedIsQuietAndTheOthersAreNot() {
        AlertRule noisy = save(rule("noisy", "acme", "slack"));

        fires(noisy, "e1");
        fires(noisy, "e2");
        fires(save(rule("other", "acme", "slack")), "e3");
        fires(save(rule("globex-rule", "globex", "slack")), "e4");

        assertThat(List.of(delivery("e1"), delivery("e2"), delivery("e3"), delivery("e4")))
                .containsExactly("PENDING", "SUPPRESSED", "PENDING", "PENDING");
    }

    @Test
    void oneBatchOfTheSameRulePagesOnce() {
        AlertRule rule = save(rule("r1", "acme", "slack"));

        outbox.record(IntStream.range(0, 20)
                .mapToObj(i -> new Match(rule, savedEvent("e" + i, "acme"))).toList());

        assertThat(delivery("e0")).isEqualTo("PENDING");
        assertThat(outbox.pending()).isEqualTo(1);
        assertThat(jdbc().queryForObject("SELECT count(*) FROM alert_history WHERE delivery = 'SUPPRESSED'", Long.class))
                .isEqualTo(19);
    }

    @Test
    void theQuietIsCountedFromTheAlertThatStartedItNotFromTheSuppressedOnes() {
        AlertRule rule = save(rule("r1", "acme", "slack"));
        fires(rule, "e1");
        timePasses(ofMinutes(3));
        fires(rule, "e2");
        timePasses(ofMinutes(1));
        fires(rule, "e3");
        timePasses(ofSeconds(61));
        fires(rule, "e4");
        fires(rule, "e5");

        assertThat(List.of(delivery("e2"), delivery("e3"), delivery("e4"), delivery("e5")))
                .containsExactly("SUPPRESSED", "SUPPRESSED", "PENDING", "SUPPRESSED");
    }

    @Test
    void theNextNotificationSaysHowManyWereSuppressedSinceTheLastOne() {
        AlertRule rule = save(rule("r1", "acme", "slack"));
        fires(rule, "e1");
        fires(rule, "e2");
        fires(rule, "e3");
        assertThat(suppressedBefore("e1")).isZero();

        timePasses(ofMinutes(6));
        outbox.record(List.of(new Match(rule, savedEvent("e4", "acme")), new Match(rule, savedEvent("e5", "acme"))));
        assertThat(suppressedBefore("e4")).isEqualTo(2);

        timePasses(ofMinutes(6));
        fires(rule, "e6");
        assertThat(suppressedBefore("e6")).isEqualTo(1);
    }

    @Test
    void whatWasSuppressedBeforeAnAlertThatReachedNobodyStillCounts() {
        AlertRule rule = save(rule("r1", "acme", "slack"));
        fires(rule, "e1");
        fires(rule, "e2");
        fires(rule, "e3");
        assertThat(suppressedBefore("e1")).isZero();

        timePasses(ofMinutes(6));
        fires(rule, "lost");
        fires(rule, "e4");
        settle(outbox, claim(1).get(0), List.of(), null);
        assertThat(delivery("lost")).isEqualTo("FAILED");

        timePasses(ofMinutes(6));
        fires(rule, "e5");
        assertThat(suppressedBefore("e5")).isEqualTo(3);
    }

    /** What the notification about this event, the only one due, says about those there was none about. */
    private long suppressedBefore(String eventId) {
        Alert alert = claim(1).get(0);
        settle(outbox, alert, List.of("slack"), null);
        assertThat(delivery(eventId)).isEqualTo("SENT");
        return alert.suppressed();
    }

    @Test
    void aCoolDownOfZeroKeepsNothingBack() {
        AlertRule rule = save(rule("r1", "acme", "slack"));
        AlertOutbox talkative = outbox(Duration.ZERO);

        talkative.record(List.of(new Match(rule, savedEvent("e1", "acme")), new Match(rule, savedEvent("e2", "acme"))));
        talkative.record(List.of(new Match(rule, savedEvent("e3", "acme"))));

        assertThat(outbox.pending()).isEqualTo(3);
    }

    @Test
    void aRuleDeletedAMomentAgoStillAlertsAndStillCoolsDown() {
        AlertRule deleted = rule("deleted", "acme", "slack").name("Deleted").build();

        fires(deleted, "e1");
        fires(deleted, "e2");
        fires(rule("deleted-too", "acme", "slack").name("Deleted too").build(), "e3");

        assertThat(alertsFor("e1")).singleElement().satisfies(alert -> assertThat(alert)
                .containsEntry("rule_id", "deleted").containsEntry("rule_name", "Deleted").containsEntry("delivery", "PENDING"));
        assertThat(List.of(delivery("e2"), delivery("e3"))).containsExactly("SUPPRESSED", "PENDING");
    }

    @Test
    void deletingARuleDoesNotEndItsQuiet() {
        AlertRule rule = save(rule("r1", "acme", "slack"));
        fires(rule, "e1");
        jdbc().update("DELETE FROM alert_rules");

        fires(rule, "e2");

        assertThat(delivery("e2")).isEqualTo("SUPPRESSED");
    }

    @Test
    void consumersThatMeetWhileAPartitionChangesHandsPageOnce() throws Exception {
        int consumers = 8;
        ExecutorService threads = Executors.newFixedThreadPool(consumers);
        try {
            for (int round = 0; round < 25; round++) {
                AlertRule rule = save(rule("r" + round, "acme", "slack"));
                CountDownLatch go = new CountDownLatch(1);
                List<Future<?>> all = new ArrayList<>();
                for (int i = 0; i < consumers; i++) {
                    String eventId = "e" + round + "-" + i;
                    all.add(threads.submit(() -> {
                        go.await();
                        fires(rule, eventId);
                        return null;
                    }));
                }
                go.countDown();
                for (Future<?> one : all) {
                    one.get();
                }
            }
        } finally {
            threads.shutdownNow();
        }

        assertThat(jdbc().queryForList("""
                SELECT count(*) FILTER (WHERE delivery = 'PENDING') || ' of ' || count(*)
                FROM alert_history GROUP BY rule_id""", String.class)).hasSize(25).containsOnly("1 of 8");
    }

    @Test
    void whoeverWaitsForAlertsIsToldOnceTheyAreCommitted() {
        AtomicInteger seen = new AtomicInteger(-1);
        // the pool gives this another connection, which sees committed rows only
        outbox.whenRecorded(() -> seen.set((int) outbox.pending()));

        outbox.record(List.of());
        assertThat(seen).hasValue(-1);

        fires(save(rule("r1", "acme", "slack")), "e1");
        assertThat(seen).hasValue(1);
    }

    @Test
    void aClaimSaysWhatThereIsToTell() {
        AlertRule rule = save(rule("r1", "acme", "slack", "email").name("Too many failures"));
        fires(rule, "e1");

        assertThat(claim(10)).singleElement().satisfies(alert -> {
            assertThat(alert.customerId()).isEqualTo("acme");
            assertThat(alert.ruleName()).isEqualTo("Too many failures");
            assertThat(alert.owed()).containsExactly("slack", "email");
            assertThat(alert.attempt()).isEqualTo(1);
            assertThat(List.of(alert.eventType(), alert.action(), alert.risk()))
                    .containsExactly("AUTH_EVENT", "LOGIN_FAILURE", "HIGH");
            assertThat(alert.occurredAt()).isEqualTo(Instant.parse("2026-07-01T10:15:30Z"));
        });
    }

    @Test
    void aClaimIsExclusiveUntilItsLeaseEnds() throws Exception {
        fires(save(rule("r1", "acme", "slack")), "e1");

        assertThat(outbox.claim(1, 1, ofMillis(300))).hasSize(1);
        assertThat(claim(1)).isEmpty();

        Thread.sleep(400);
        assertThat(claim(1)).singleElement().extracting(Alert::attempt).isEqualTo(2);
    }

    @Test
    void whoeverLostTheLeaseNoLongerDecides() throws Exception {
        fires(save(rule("r1", "acme", "slack")), "e1");
        Alert slow = outbox.claim(1, 1, ofMillis(1)).get(0);
        Thread.sleep(20);
        Alert current = claim(1).get(0);

        assertThat(settle(outbox, slow, List.of(), null)).isFalse();
        assertThat(delivery("e1")).isEqualTo("PENDING");

        assertThat(settle(outbox, current, List.of("slack"), null)).isTrue();
        assertThat(delivery("e1")).isEqualTo("SENT");
    }

    @Test
    void aBacklogOfOneCustomerDoesNotKeepTheOthersWaiting() {
        for (int i = 0; i < 50; i++) {
            fires(save(rule("acme-" + i, "acme", "slack")), "a" + i);
        }
        fires(save(rule("globex-1", "globex", "slack")), "g1");
        fires(save(rule("initech-1", "initech", "slack")), "i1");

        List<Alert> first = claim(3);
        assertThat(first).extracting(Alert::customerId).containsExactlyInAnyOrder("acme", "globex", "initech");
        assertThat(claim(3)).as("each has an alert on its way").isEmpty();
        first.forEach(alert -> settle(outbox, alert, List.of("slack"), null));
        assertThat(claim(3)).extracting(Alert::customerId).containsExactly("acme");
    }

    @Test
    void withFewerPlacesThanCustomersNobodyIsLastEveryTime() {
        List<String> served = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            fires(save(rule("acme-" + i, "acme", "slack")), "a" + i);
            fires(save(rule("globex-" + i, "globex", "slack")), "g" + i);
        }
        for (int i = 0; i < 40; i++) {
            Alert alert = claim(1).get(0);
            served.add(alert.customerId());
            settle(outbox, alert, List.of("slack"), null);
        }

        // whoever has waited longest is next
        for (int i = 2; i < served.size(); i++) {
            assertThat(served.get(i)).isEqualTo(served.get(i - 2)).isNotEqualTo(served.get(i - 1));
        }
    }

    @Test
    void theTurnOfACustomerHoldsForEveryReplica() {
        AlertOutbox other = new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
        fires(save(rule("r1", "acme", "slack")), "e1");
        fires(save(rule("r2", "acme", "slack")), "e2");

        Alert first = claim(8).get(0);
        assertThat(other.claim(8, 8, ofMinutes(1))).isEmpty();

        outbox.settle(first, List.of(), Duration.ZERO, new Attempt("HTTP 429", ofMinutes(3), false, false));
        assertThat(other.claim(8, 8, ofMinutes(1))).as("the receiver has asked us to wait").isEmpty();
        timePasses(ofMinutes(2));
        assertThat(other.claim(8, 8, ofMinutes(1))).isEmpty();
        timePasses(ofMinutes(1));
        assertThat(other.claim(8, 8, ofMinutes(1))).hasSize(1);
    }

    @Test
    void whoeverLostTheTurnToAnotherAlertMayNotSendBesideIt() {
        fires(save(rule("r1", "acme", "slack")), "e1");
        Alert stale = claim(1).get(0);
        fires(save(rule("r2", "acme", "slack")), "e2");
        jdbc().update("UPDATE alert_turns SET free_at = now()");
        Alert current = claim(1).get(0);
        assertThat(current.alertId()).isNotEqualTo(stale.alertId());

        assertThat(outbox.whileClaimed(stale, () -> "sent")).isEmpty();
        assertThat(settle(outbox, stale, List.of("slack"), null)).isFalse();
        assertThat(outbox.whileClaimed(current, () -> "sent")).contains("sent");
    }

    @Test
    void aPauseOutlivesTheSenderThatWasAskedForIt() {
        fires(save(rule("r1", "acme", "slack")), "e1");
        Alert alert = outbox.claim(1, 1, ofMillis(1)).get(0);
        // and then it is never heard of again
        outbox.whileClaimed(alert, () -> {
            outbox.pause(alert, ofMinutes(3));
            return true;
        });

        timePasses(ofMinutes(2));
        assertThat(claim(1)).isEmpty();
        timePasses(ofMinutes(1));
        assertThat(claim(1)).hasSize(1);
    }

    @Test
    void customersWithASlowReceiverGetTheirShareAndTheOthersTheRest() {
        for (int i = 0; i < 6; i++) {
            for (String customer : List.of("slow-" + i, "quick-" + i)) {
                fires(save(rule(customer + "-1", customer, "slack")), customer + "-1");
                fires(save(rule(customer + "-2", customer, "slack")), customer + "-2");
            }
        }
        claim(12).forEach(alert -> outbox.settle(alert, List.of("slack"), null,
                new Attempt(null, Duration.ZERO, alert.customerId().startsWith("slow"), false)));

        List<Alert> drawn = outbox.claim(5, 2, ofMinutes(1));
        assertThat(drawn).filteredOn(Alert::slow).hasSize(2).allMatch(alert -> alert.customerId().startsWith("slow"));
        assertThat(drawn).filteredOn(alert -> !alert.slow()).hasSize(3).allMatch(alert -> alert.customerId().startsWith("quick"));
        assertThat(outbox.claim(5, 0, ofMinutes(1))).hasSize(3).noneMatch(Alert::slow);
        assertThat(outbox.claim(5, 0, ofMinutes(1))).as("only slow ones are left").isEmpty();
        assertThat(claim(12)).hasSize(4).allMatch(Alert::slow);
    }

    @Test
    void thoseThatHangAndThoseThatAnswerLateTakeTurnsHoweverManyThereAre() {
        List<String> customers = List.of("hanging-1", "hanging-2", "hanging-3", "hanging-4", "late");
        for (String customer : customers) {
            for (int i = 0; i < 4; i++) {
                fires(save(rule(customer + "-" + i, customer, "slack")), customer + "-" + i);
            }
        }
        claim(5).forEach(this::settleSlowly);

        List<String> served = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            Alert alert = claim(1).get(0);
            served.add(alert.customerId());
            settleSlowly(alert);
        }

        // the late one has work all the time, and still each of the others is tried again
        assertThat(served).filteredOn("late"::equals).hasSize(3);
        assertThat(served).filteredOn(customer -> !customer.equals("late")).hasSize(3).doesNotHaveDuplicates();
        for (int i = 1; i < served.size(); i++) {
            assertThat(served.get(i).equals("late")).as("%s", served).isNotEqualTo(served.get(i - 1).equals("late"));
        }
    }

    private void settleSlowly(Alert alert) {
        boolean hanging = alert.customerId().startsWith("hanging");
        outbox.settle(alert, hanging ? List.of() : List.of("slack"), hanging ? ofMinutes(5) : null,
                new Attempt(hanging ? "no answer" : null, Duration.ZERO, true, hanging));
    }

    @Test
    void everyFurtherAttemptHasTheReasonForItOnRecord() {
        fires(save(rule("r1", "acme", "slack", "email")), "e1");
        assertThat(failures("e1")).isEmpty();
        settle(outbox, claim(1).get(0), List.of("slack"), Duration.ZERO);
        assertThat(failures("e1")).containsExactly("HTTP 500");

        claim(1);
        timePasses(ofMinutes(1));
        settle(outbox, claim(1).get(0), List.of("email"), null);

        assertThat(delivery("e1")).isEqualTo("SENT");
        assertThat(alertsFor("e1").get(0)).containsEntry("attempts", 3);
        assertThat(failures("e1")).containsExactly("HTTP 500", "interrupted");
    }

    @Test
    void aPendingRetryCannotLoseItsEarlierSuccessOrItsAttemptNumber() {
        AlertOutbox sender = new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
        fires(save(rule("r1", "acme", "slack", "email")), "partial");
        Alert first = sender.claim(1, 1, ofMinutes(1)).get(0);
        assertThat(settle(sender, first, List.of("slack"), Duration.ZERO)).isTrue();
        var before = history();
        for (String edit : List.of("notified_channels = ''", "notified_channels = 'email'",
                "delivered_at = NULL", "delivered_at = now() + interval '1 hour'", "attempts = 99")) {
            assertThatThrownBy(() -> TestDatabase.sender().update("UPDATE alert_history SET " + edit))
                    .isInstanceOf(DataAccessException.class);
        }
        assertThat(history()).isEqualTo(before);
        Alert retry = sender.claim(1, 1, ofMinutes(1)).get(0);
        assertThat(retry.owed()).containsExactly("email");
        assertThat(settle(sender, retry, List.of("email"), null)).isTrue();
        assertThat(delivery("partial")).isEqualTo("SENT");
    }

    @Test
    void theSenderCanCompleteAClaimButCannotRewriteSettledHistory() {
        AlertOutbox sender = new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
        AlertRule rule = save(rule("r1", "acme", "slack", "email"));
        sender.record(List.of(new Match(rule, savedEvent("sent", "acme")),
                new Match(rule, savedEvent("suppressed", "acme"))));
        Alert first = sender.claim(1, 1, ofMinutes(1)).get(0);
        assertThat(settle(sender, first, List.of("slack"), Duration.ZERO)).isTrue();
        Alert retry = sender.claim(1, 1, ofMinutes(1)).get(0);
        assertThat(retry.owed()).containsExactly("email");
        assertThat(settle(sender, retry, List.of("email"), null)).isTrue();
        for (String id : List.of("partial", "failed")) {
            AlertRule other = save(rule(id, "acme", "slack", "email"));
            sender.record(List.of(new Match(other, savedEvent(id, "acme"))));
            assertThat(settle(sender, sender.claim(1, 1, ofMinutes(1)).get(0),
                    id.equals("partial") ? List.of("email") : List.of(), null)).isTrue();
        }

        jdbc().update("DELETE FROM alert_rules");
        assertThat(jdbc().queryForList("SELECT delivery FROM alert_history ORDER BY delivery", String.class))
                .containsExactly("FAILED", "PARTIAL", "SENT", "SUPPRESSED");
        var before = history();
        assertThat(TestDatabase.sender().update("""
                UPDATE alert_history SET attempts = 0, delivery = 'PENDING', notified_channels = '',
                    delivered_at = NULL, next_attempt_at = now()""")).isZero();
        assertThat(TestDatabase.sender().update("UPDATE alert_history SET notified_channels = NULL")).isZero();
        assertThat(history()).isEqualTo(before);
        assertThat(sender.claim(10, 10, ofMinutes(1))).isEmpty();
    }

    @Test
    void anAlertIsSentWhenEveryChannelHasTakenIt() {
        fires(save(rule("r1", "acme", "slack", "email")), "e1");

        settle(outbox, claim(1).get(0), List.of("slack"), Duration.ZERO);
        assertThat(alertsFor("e1").get(0)).containsEntry("delivery", "PENDING").containsEntry("notified_channels", "slack");

        Alert again = claim(1).get(0);
        assertThat(again.owed()).containsExactly("email");
        settle(outbox, again, List.of("email"), null);

        assertThat(alertsFor("e1").get(0)).containsEntry("delivery", "SENT")
                .containsEntry("notified_channels", "slack,email").containsEntry("next_attempt_at", null)
                .extractingByKey("delivered_at").isNotNull();
        assertThat(outbox.pending()).isZero();
    }

    @Test
    void anAlertThatIsGivenUpOnSaysWhetherAnybodyWasTold() {
        fires(save(rule("r1", "acme", "slack", "email")), "nobody");
        settle(outbox, claim(1).get(0), List.of(), null);
        fires(save(rule("r2", "acme", "slack", "email")), "somebody");
        settle(outbox, claim(1).get(0), List.of("email"), null);

        assertThat(alertsFor("nobody").get(0)).containsEntry("delivery", "FAILED").containsEntry("delivered_at", null);
        assertThat(alertsFor("somebody").get(0)).containsEntry("delivery", "PARTIAL")
                .containsEntry("notified_channels", "email").extractingByKey("delivered_at").isNotNull();
    }

    @Test
    void anAlertToBeTriedAgainIsNotDueBeforeItsTime() {
        fires(save(rule("r1", "acme", "slack")), "e1");
        settle(outbox, claim(1).get(0), List.of(), ofMinutes(2));
        assertThat(claim(1)).isEmpty();
        assertThat(outbox.pending()).isEqualTo(1);

        timePasses(ofMinutes(2));
        assertThat(claim(1)).singleElement().extracting(Alert::attempt).isEqualTo(2);
    }

    @Test
    void theOldestAlertThatWaitsIsNotOneThatIsPlannedForLater() {
        AlertOutbox sender = new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
        assertThat(sender.oldest()).isZero();
        fires(save(rule("r1", "acme", "slack")), "e1");
        timePasses(ofMinutes(10));
        fires(save(rule("r2", "globex", "slack")), "e2");
        timePasses(ofSeconds(40));
        assertThat(sender.oldest()).as("recorded first").isBetween(640.0, 660.0);

        Alert first = claim(1).get(0);
        assertThat(sender.oldest()).as("on its way").isBetween(640.0, 660.0);
        settle(outbox, first, List.of(), ofMinutes(8));
        assertThat(sender.oldest()).as("tried again later").isBetween(40.0, 60.0);

        settle(outbox, claim(1).get(0), List.of("slack"), null);
        assertThat(sender.pending()).isEqualTo(1);
        assertThat(sender.oldest()).as("nothing else waits").isZero();
        timePasses(ofMinutes(8));
        assertThat(sender.oldest()).as("due again").isBetween(1120.0, 1140.0);
    }

    @Test
    void alertsOfAReceiverThatAskedUsToWaitArePlannedForLaterToo() {
        fires(save(rule("r1", "acme", "slack")), "e1");
        fires(save(rule("r2", "acme", "slack")), "e2");
        timePasses(ofSeconds(40));

        Alert alert = claim(1).get(0);
        assertThat(outbox.oldest()).as("behind the one on its way").isBetween(40.0, 60.0);
        outbox.settle(alert, List.of(), ofMinutes(5), new Attempt("HTTP 429", ofMinutes(5), false, false));
        assertThat(outbox.oldest()).isZero();

        timePasses(ofMinutes(5));
        assertThat(outbox.oldest()).isBetween(340.0, 360.0);
    }

    @Test
    void anAlertOfTheVersionBeforeThisOneOwesNobodyAnything() {
        // it notified first and recorded after, without a word on the channels it owed
        jdbc().update("""
                INSERT INTO alert_history (alert_id, event_id, customer_id, notified_channels, delivery)
                VALUES ('old', 'e1', 'acme', 'slack', 'SENT'), ('unknown', 'e2', 'acme', NULL, 'PENDING')""");

        assertThat(claim(1)).isEmpty();
        assertThat(outbox.pending()).isZero();

        assertThat(alertsFor("e1").get(0)).containsEntry("delivery", "SENT").containsEntry("notified_channels", "slack");
    }

    @Test
    void aMessageArrivingAfterRetentionMustMatchTheRetiredLine() {
        AlertOutbox sender = new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
        AlertRule rule = save(rule("r1", "acme", "slack"));
        var canonical = save(event("late", "acme").timestamp(Instant.EPOCH));
        assertThat(jdbc().queryForObject("SELECT purge_expired_events(now() - interval '2 days', 10)", Integer.class))
                .isOne();
        sender.record(List.of(new Match(rule, canonical.toBuilder().action("OTHER").build())));
        assertThat(alertsFor("late")).isEmpty();
        sender.record(List.of(new Match(rule, canonical)));
        assertThat(alertsFor("late")).singleElement().satisfies(row -> assertThat(row)
                .containsEntry("evidence_key", "customer_id=acme/late.jsonl")
                .containsEntry("evidence_sha256", EvidenceJson.digest(canonical)));
        assertThat(sender.claim(1, 1, ofMinutes(1))).singleElement().extracting(Alert::action).isNull();
    }

    @Test
    void aRetryNeverDescribesAReplacementWithTheSameId() {
        var sender = new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
        fires(save(rule("r1", "acme", "slack", "email")), "same");
        Alert first = sender.claim(1, 1, ofMinutes(1)).get(0);
        assertThat(settle(sender, first, List.of("slack"), Duration.ZERO)).isTrue();
        jdbc().update("DELETE FROM audit_events");
        save(event("same", "acme").action("REPLACEMENT"));
        assertThat(sender.claim(1, 1, ofMinutes(1))).singleElement().satisfies(retry -> {
            assertThat(retry.owed()).containsExactly("email");
            assertThat(retry.eventType()).isNull();
            assertThat(retry.action()).isNull();
            assertThat(retry.risk()).isNull();
        });
    }

    @Test
    void anAlertOutlivesItsEvent() {
        fires(save(rule("r1", "acme", "slack")), "purged");
        jdbc().update("DELETE FROM audit_events");

        assertThat(claim(1)).singleElement().satisfies(alert -> {
            assertThat(alert.eventType()).isNull();
            assertThat(alert.occurredAt()).isBetween(Instant.now().minusSeconds(60), Instant.now().plusSeconds(60));
        });
    }
}

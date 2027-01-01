package com.auditflow.alerting.delivery;

import com.auditflow.alerting.matching.Match;
import com.auditflow.alerting.recording.AlertOutbox;
import com.auditflow.alerting.testing.FakeServer;
import com.auditflow.alerting.testing.FakeServer.Answer;
import com.auditflow.alerting.testing.TestDatabase;
import com.auditflow.common.model.AlertRule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.auditflow.alerting.testing.TestDatabase.alertsFor;
import static com.auditflow.alerting.testing.TestDatabase.delivery;
import static com.auditflow.alerting.testing.TestDatabase.jdbc;
import static com.auditflow.alerting.testing.TestDatabase.rule;
import static com.auditflow.alerting.testing.TestDatabase.save;
import static com.auditflow.alerting.testing.TestDatabase.savedEvent;
import static java.time.Duration.ofMillis;
import static java.time.Duration.ofMinutes;
import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The real outbox on the real database, and the real notifiers talking to servers that stand in for Slack and SES. */
@Testcontainers(disabledWithoutDocker = true)
@ExtendWith(OutputCaptureExtension.class)
class AlertDispatcherTest {

    /** Retries follow each other fast: after 8, 25, 74, 223 and 669 ms. */
    private static final DeliverySettings FAST = new DeliverySettings(4, ofSeconds(30), ofMillis(50), 6, ofSeconds(1));

    private static final Pattern ALERT_ID = Pattern.compile("/alerts/([0-9a-f-]{36})");
    private static final URI CONSOLE = URI.create("https://console.example/");

    private final FakeServer slack = new FakeServer();
    private final FakeServer amazon = new FakeServer().answer("/", EmailNotifierTest.ACCEPTED);
    private final AlertOutbox outbox = outbox();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final List<AlertDispatcher> dispatchers = new ArrayList<>();

    @BeforeEach
    void emptyDatabase() {
        TestDatabase.empty();
        TestDatabase.approve("acme", "slack", slack.url("/acme"));
        TestDatabase.approve("globex", "slack", slack.url("/globex"));
    }

    @AfterEach
    void stop() {
        dispatchers.stream().filter(AlertDispatcher::isRunning).forEach(AlertDispatcher::stop);
        slack.close();
        amazon.close();
    }

    private static AlertOutbox outbox() {
        return new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
    }

    /** acme and globex each have a webhook, acme has a mailbox, and nobody else has anything. */
    private Map<String, Notifier> channels() {
        return Map.of(
                "slack", slackNotifier("acme=" + slack.url("/acme") + ",globex=" + slack.url("/globex")),
                "email", EmailNotifierTest.notifier(amazon, "acme=soc@acme.example"));
    }

    private Notifier slackNotifier(String webhooks) {
        StandardEnvironment test = new StandardEnvironment();
        test.setActiveProfiles("test");
        return new NotifierConfig(TestDatabase.sender()).slack(webhooks, test);
    }

    private AlertDispatcher dispatch(AlertOutbox outbox, DeliverySettings settings, boolean logOnly) {
        AlertDispatcher dispatcher = new AlertDispatcher(outbox, channels(), settings, logOnly, CONSOLE, meters);
        dispatchers.add(dispatcher);
        dispatcher.start();
        return dispatcher;
    }

    private AlertDispatcher dispatch() {
        return dispatch(outbox, FAST, false);
    }

    /** An event of this customer trips a rule of its own, which names these channels. */
    private void fires(String eventId, String customerId, String... channels) {
        AlertRule rule = save(rule("rule-" + eventId, customerId, channels));
        outbox.record(List.of(new Match(rule, savedEvent(eventId, customerId))));
    }

    private static void awaitDelivery(String eventId, String delivery) {
        await().atMost(ofSeconds(15)).pollInterval(ofMillis(20)).until(() -> delivery(eventId).equals(delivery));
    }

    private double notifications(String channel, String result) {
        return meters.counter(AlertDispatcher.NOTIFICATIONS, "channel", channel, "result", result).count();
    }

    @Test
    void aNewAlertIsSentAtOnceNotAtTheNextPoll() {
        dispatch(outbox, new DeliverySettings(4, ofMinutes(1), ofMinutes(10), 6, ofMinutes(30)), false);
        await().pollDelay(ofMillis(300)).until(() -> true);

        fires("e1", "acme", "slack", "email");

        await().atMost(ofSeconds(3)).until(() -> delivery("e1").equals("SENT"));
        assertThat(alertsFor("e1").get(0)).containsEntry("notified_channels", "slack,email").containsEntry("attempts", 1)
                .extractingByKey("delivered_at").isNotNull();
        String alertId = (String) alertsFor("e1").get(0).get("alert_id");
        assertThat(slack.bodies("/acme")).singleElement().asString()
                .contains("Name of rule-e1", "HIGH risk", "LOGIN_FAILURE", "<https://console.example/alerts/" + alertId + "|");
        assertThat(amazon.requests()).hasSize(1);
    }

    @Test
    void whatIsSentHasNoPersonalDataInIt() {
        dispatch();
        fires("e1", "acme", "slack", "email");
        awaitDelivery("e1", "SENT");

        List<String> everythingThatLeft = new ArrayList<>(slack.bodies("/acme"));
        everythingThatLeft.addAll(amazon.bodies("/"));
        assertThat(everythingThatLeft).hasSize(2).allSatisfy(body -> assertThat(body)
                .doesNotContain("jane.doe", "203.0.113.7", "customers_table", "iban", "session-1", "Utrecht"));
    }

    @Test
    void whenSlackIsBackTheAlertArrivesOnceAndNobodyElseHadToWait() {
        slack.answer("/acme", Answer.of(503), Answer.of(503), Answer.of(500), Answer.of(200));
        dispatch(outbox, new DeliverySettings(1, ofSeconds(30), ofMillis(50), 6, ofSeconds(30)), false);

        fires("broken", "acme", "slack");
        await().until(() -> !slack.bodies("/acme").isEmpty());
        fires("fine", "globex", "slack");
        awaitDelivery("fine", "SENT");
        assertThat(delivery("broken")).isEqualTo("PENDING");

        awaitDelivery("broken", "SENT");
        assertThat(alertsFor("broken").get(0)).containsEntry("attempts", 4);
        await().during(ofMillis(500)).atMost(ofSeconds(1)).until(() -> slack.bodies("/acme").size() == 4);
        assertThat(slack.bodies("/globex")).hasSize(1);
    }

    @Test
    void anAlertWhoseSenderDiedIsSentWhenTheLeaseEnds() {
        fires("e1", "acme", "slack");
        // another instance took it, and was never heard of again
        assertThat(outbox().claim(1, 1, ofMillis(1500))).hasSize(1);

        dispatch();

        await().during(ofMillis(700)).atMost(ofSeconds(1)).until(() -> slack.requests().isEmpty());
        awaitDelivery("e1", "SENT");
        assertThat(slack.bodies("/acme")).hasSize(1);
        assertThat(alertsFor("e1").get(0)).containsEntry("attempts", 2);
    }

    @Test
    void aBlockedApprovalQueryExhaustsTheRetryBudgetWithoutSending() {
        fires("blocked", "acme", "slack");
        new TransactionTemplate(TestDatabase.transactions()).executeWithoutResult(status -> {
            jdbc().execute("LOCK TABLE alert_destination_approvals IN ACCESS EXCLUSIVE MODE");
            dispatch(outbox, new DeliverySettings(1, ofSeconds(30), ofMillis(50), 2, ofMillis(100)), false);
            awaitDelivery("blocked", "FAILED");
            assertThat(alertsFor("blocked").get(0)).containsEntry("attempts", 2);
            assertThat(slack.requests()).isEmpty();
        });
        fires("restored", "acme", "slack");
        awaitDelivery("restored", "SENT");
        assertThat(slack.requests()).hasSize(1);
    }

    @Test
    void anotherDispatcherCannotRepeatAChannelWhileTheNextOneOutlastsTheLease() {
        DeliverySettings shortLease = new DeliverySettings(1, ofMillis(500), ofMillis(25), 2, ofSeconds(1));
        amazon.answer("/", EmailNotifierTest.ACCEPTED.after(ofSeconds(2)));
        fires("slow", "acme", "slack", "email");
        dispatch(outbox, shortLease, false);
        await().until(() -> !amazon.requests().isEmpty());
        dispatch(outbox(), shortLease, false);

        // The receiver has the second request, but has not answered it.
        assertThat(alertsFor("slow").get(0)).containsEntry("delivery", "PENDING")
                .containsEntry("notified_channels", "slack").extractingByKey("delivered_at").isNotNull();
        awaitDelivery("slow", "SENT");
        assertThat(alertsFor("slow").get(0)).containsEntry("attempts", 1).containsEntry("notified_channels", "slack,email");
        assertThat(slack.requests()).hasSize(1);
        assertThat(amazon.requests()).hasSize(1);
    }

    @Test
    void twoDispatchersOnOneTableNeverSendTheSameAlertTwice() {
        slack.answer("/shared", Answer.of(200).after(ofMillis(5)));
        for (int i = 0; i < 300; i++) {
            AlertRule rule = save(rule("rule-" + i, "customer-" + i % 25, "slack"));
            outbox.record(List.of(new Match(rule, savedEvent("e" + i, rule.getCustomerId()))));
        }
        List<String> webhooks = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            String customer = "customer-" + i;
            TestDatabase.approve(customer, "slack", slack.url("/shared"));
            webhooks.add(customer + "=" + slack.url("/shared"));
        }
        // A machine that stands still for five seconds loses the answer to a
        // request that did arrive. The sender then has to ask again, so what
        // it was told decides how often an alert may be sent.
        Notifier slackItself = slackNotifier(String.join(",", webhooks));
        List<String> told = new CopyOnWriteArrayList<>();
        List<String> unanswered = new CopyOnWriteArrayList<>();
        Map<String, Notifier> channels = Map.of("slack", (customerId, message) -> {
            List<String> result = unanswered;
            try {
                Outcome outcome = slackItself.send(customerId, message);
                if (outcome.result() == Outcome.Result.SENT) {
                    result = told;
                }
                return outcome;
            } finally {
                result.add(alertId(message.link()));
            }
        });
        for (int i = 0; i < 2; i++) {
            AlertDispatcher one = new AlertDispatcher(outbox(), channels, FAST, false, CONSOLE, meters);
            dispatchers.add(one);
            one.start();
        }

        await().atMost(ofSeconds(30)).until(() -> outbox.pending() == 0);

        assertThat(told).hasSize(300).doesNotHaveDuplicates();
        List<String> arrived = slack.bodies("/shared").stream().map(AlertDispatcherTest::alertId).toList();
        assertThat(jdbc().queryForList("SELECT * FROM alert_history")).hasSize(300).allSatisfy(alert -> {
            String alertId = (String) alert.get("alert_id");
            int sends = 1 + Collections.frequency(unanswered, alertId);
            assertThat(alert).containsEntry("delivery", "SENT").containsEntry("attempts", sends);
            assertThat(Collections.frequency(arrived, alertId)).isBetween(1, sends);
        });
    }

    private static String alertId(String body) {
        Matcher matcher = ALERT_ID.matcher(body);
        assertThat(matcher.find()).isTrue();
        return matcher.group(1);
    }

    @Test
    void aCustomerWithABacklogAndASlowSlackDoesNotDelayTheOthers() {
        slack.answer("/acme", Answer.of(200).after(ofMillis(400)));
        for (int i = 0; i < 30; i++) {
            fires("backlog-" + i, "acme", "slack");
        }
        dispatch(outbox, new DeliverySettings(2, ofSeconds(30), ofMillis(50), 6, ofSeconds(1)), false);
        await().until(() -> !slack.bodies("/acme").isEmpty());

        fires("urgent", "globex", "slack");

        await().atMost(ofSeconds(2)).until(() -> delivery("urgent").equals("SENT"));
        assertThat(outbox.pending()).isGreaterThan(20);
    }

    @Test
    void stoppingLetsWhatIsOnItsWayArriveAndLeavesTheRestForLater() {
        slack.answer("/acme", Answer.of(200).after(ofMillis(1000)));
        fires("on-its-way", "acme", "slack");
        fires("next", "acme", "slack");
        AlertDispatcher dispatcher = dispatch();
        await().until(() -> !slack.requests().isEmpty());

        dispatcher.stop();

        assertThat(slack.requests()).hasSize(1);
        assertThat(jdbc().queryForList("SELECT delivery || attempts FROM alert_history ORDER BY 1", String.class))
                .containsExactly("PENDING0", "SENT1");

        // and it can be started again, as a test context is
        slack.answer("/acme", Answer.of(200));
        dispatcher.start();
        await().atMost(ofSeconds(5)).until(() -> outbox.pending() == 0);
    }

    @Test
    void aChannelNobodyConfiguredIsAFailureAndIsReportedOnce(CapturedOutput output) {
        dispatch();
        fires("e1", "globex", "email");
        awaitDelivery("e1", "FAILED");
        fires("e2", "globex", "email", "slack");
        awaitDelivery("e2", "PARTIAL");
        fires("e3", "globex", "pigeon");
        awaitDelivery("e3", "FAILED");

        assertThat(alertsFor("e1").get(0)).containsEntry("attempts", 1).containsEntry("notified_channels", "");
        assertThat(alertsFor("e2").get(0)).containsEntry("attempts", 1).containsEntry("notified_channels", "slack");
        assertThat(output.toString().lines().filter(line -> line.contains("WARN") && line.contains("globex notify email")))
                .hasSize(1);
        assertThat(notifications("email", "failed")).isEqualTo(2);
        // whatever somebody typed into a rule does not become a metric of its own
        assertThat(notifications("unknown", "failed")).isEqualTo(1);
    }

    @Test
    void diagnosticsNeverSendOrClaimDelivery(CapturedOutput output) {
        dispatch(outbox, FAST, true);

        fires("e1", "globex", "email", "slack");

        awaitDelivery("e1", "FAILED");
        assertThat(alertsFor("e1").get(0)).containsEntry("notified_channels", "");
        assertThat(output).doesNotContain("Name of rule-e1");
        assertThat(slack.requests()).isEmpty();
        assertThat(amazon.requests()).isEmpty();
    }

    @Test
    void acceptanceCanPrecedeALostReceiptAndWithdrawalMustStillStopTheRetry() {
        slack.answer("/acme", Answer.of(200));
        fires("lost-receipt", "acme", "slack");
        // Model a database rejection after the local receiver accepted the POST.
        jdbc().execute("""
                ALTER TABLE alert_history ADD CONSTRAINT interrupt_receipt
                CHECK (event_id <> 'lost-receipt' OR coalesce(notified_channels, '') = '') NOT VALID
                """);
        try {
            var first = dispatch();
            await().until(() -> slack.bodies("/acme").size() == 1);
            first.stop();
            assertThat(alertsFor("lost-receipt").get(0)).containsEntry("delivery", "PENDING")
                    .containsEntry("attempts", 1).containsEntry("delivered_at", null);
        } finally {
            jdbc().execute("ALTER TABLE alert_history DROP CONSTRAINT interrupt_receipt");
        }
        jdbc().update("DELETE FROM alert_destination_approvals WHERE customer_id='acme' AND channel='slack'");
        TestDatabase.timePasses(ofMinutes(2));
        dispatch();
        awaitDelivery("lost-receipt", "FAILED");
        assertThat(alertsFor("lost-receipt").get(0)).containsEntry("attempts", 2)
                .containsEntry("notified_channels", "").containsEntry("delivered_at", null);
        assertThat(slack.bodies("/acme")).hasSize(1);
    }

    @Test
    void revokeApprovalBetweenAttemptsAndKeepTheChannelAlreadyDelivered() {
        slack.answer("/acme", Answer.of(503), Answer.of(200));
        fires("restricted", "acme", "email", "slack");
        AlertDispatcher first = dispatch(outbox,
                new DeliverySettings(1, ofSeconds(30), ofMillis(50), 2, ofMinutes(1)), false);
        await().untilAsserted(() -> assertThat(alertsFor("restricted").get(0))
                .containsEntry("notified_channels", "email").containsEntry("delivery", "PENDING"));
        first.stop();
        jdbc().update("DELETE FROM alert_destination_approvals WHERE customer_id = 'acme' AND channel = 'slack'");
        TestDatabase.timePasses(ofMinutes(2));
        dispatch();
        awaitDelivery("restricted", "PARTIAL");
        assertThat(alertsFor("restricted").get(0)).containsEntry("notified_channels", "email")
                .containsEntry("attempts", 2);
        assertThat(slack.bodies("/acme")).hasSize(1);
        assertThat(slack.bodies("/globex")).isEmpty();
        assertThat(amazon.requests()).hasSize(1);
    }

    @Test
    void whoeverRefusedOrWasToldIsNotAskedAgainForTheOthersSake() {
        slack.answer("/acme", Answer.of(403));
        amazon.answer("/", Answer.of(500), Answer.of(500), EmailNotifierTest.ACCEPTED);
        slack.answer("/globex", Answer.of(500), Answer.of(200));
        dispatch();

        fires("refused", "acme", "slack", "email");
        awaitDelivery("refused", "PARTIAL");

        assertThat(slack.bodies("/acme")).hasSize(1);
        assertThat(amazon.requests()).hasSize(3);
        assertThat(alertsFor("refused").get(0)).containsEntry("notified_channels", "email").containsEntry("attempts", 3);
        assertThat(notifications("slack", "failed")).isEqualTo(1);

        slack.answer("/acme", Answer.of(200));
        amazon.answer("/", Answer.of(500), EmailNotifierTest.ACCEPTED);
        fires("told", "acme", "slack", "email");
        awaitDelivery("told", "SENT");
        assertThat(slack.bodies("/acme")).hasSize(2);
        assertThat(alertsFor("told").get(0)).containsEntry("notified_channels", "slack,email").containsEntry("attempts", 2);
    }

    @Test
    void afterTheLastAttemptTheAlertIsGivenUpOn(CapturedOutput output) {
        slack.answer("/acme", Answer.of(500, "see " + slack.url("/acme")));
        dispatch();

        fires("e1", "acme", "slack");

        awaitDelivery("e1", "FAILED");
        assertThat(slack.bodies("/acme")).hasSize(6);
        assertThat(alertsFor("e1").get(0)).containsEntry("attempts", 6).containsEntry("delivered_at", null);
        // tried again is not failed: the alarm is about customers who were not told
        assertThat(notifications("slack", "failed")).isEqualTo(1);
        assertThat(output).contains("gave up on telling slack of customer acme: HTTP 500")
                .doesNotContain(slack.url("/acme"));
    }

    @Test
    void whenSlackAsksUsToWaitAllOfThatCustomersAlertsDo() {
        slack.answer("/acme", Answer.of(429).with("Retry-After", "2"), Answer.of(200));
        fires("e1", "acme", "slack");
        fires("e2", "acme", "slack");
        dispatch();
        await().until(() -> slack.bodies("/acme").size() == 1);

        // globex is not acme
        fires("e3", "globex", "slack");
        awaitDelivery("e3", "SENT");
        await().during(ofMillis(1200)).atMost(ofMillis(1500)).until(() -> slack.bodies("/acme").size() == 1);

        awaitDelivery("e1", "SENT");
        awaitDelivery("e2", "SENT");
        // the one that was not even tried has not used up an attempt
        assertThat(jdbc().queryForList("SELECT attempts FROM alert_history WHERE customer_id = 'acme' ORDER BY 1", Integer.class))
                .containsExactly(1, 2);
    }

    @Test
    void aNotifierWithADefectDoesNotKeepTheOtherChannelFromTelling() {
        Map<String, Notifier> channels = Map.of("slack", channels().get("slack"),
                "email", (customerId, message) -> {
                    throw new IllegalStateException("a defect");
                });
        AlertDispatcher dispatcher = new AlertDispatcher(outbox, channels, FAST, false, CONSOLE, meters);
        dispatchers.add(dispatcher);
        dispatcher.start();

        fires("e1", "acme", "email", "slack");

        awaitDelivery("e1", "PARTIAL");
        assertThat(slack.bodies("/acme")).hasSize(1);
        assertThat(alertsFor("e1").get(0)).containsEntry("attempts", 6);
    }

    @Test
    void theMetersSayWhoWasToldAndHowManyAreWaiting() {
        slack.answer("/acme", Answer.of(500));
        dispatch(outbox, new DeliverySettings(4, ofSeconds(30), ofMillis(50), 6, ofMinutes(30)), false);

        fires("waiting", "acme", "slack");
        fires("told", "globex", "slack");
        awaitDelivery("told", "SENT");

        assertThat(notifications("slack", "sent")).isEqualTo(1);
        assertThat(notifications("slack", "failed")).isZero();
        assertThat(meters.get(AlertDispatcher.PENDING).gauge().value()).isEqualTo(1);
        // its next attempt is planned for later
        await().atMost(ofSeconds(5)).until(() -> meters.get("auditflow.alerting.oldest").gauge().value() == 0);
    }

    @Test
    void aMeterSaysHowLongTheOldestAlertHasWaitedAndNotWhose() {
        // not started, so nobody takes the alert
        new AlertDispatcher(outbox, channels(), FAST, false, CONSOLE, meters);
        fires("waiting", "acme", "slack");
        TestDatabase.timePasses(ofSeconds(40));

        var oldest = meters.get("auditflow.alerting.oldest").gauge();
        assertThat(oldest.value()).isBetween(40.0, 60.0);
        assertThat(oldest.getId().getTags()).isEmpty();
    }

    @Test
    void sixAttemptsFillHalfAnHour() {
        DeliverySettings settings = new DeliverySettings(8, ofMinutes(1), ofSeconds(5), 6, ofMinutes(30));

        List<Duration> waits = List.of(settings.backOff(1), settings.backOff(2), settings.backOff(3), settings.backOff(4),
                settings.backOff(5));

        assertThat(waits.stream().map(Duration::toSeconds)).containsExactly(14L, 44L, 133L, 401L, 1204L);
        assertThat(waits.stream().reduce(Duration::plus).orElseThrow()).isCloseTo(ofMinutes(30), ofMillis(10));
    }
}

package com.auditflow.alerting.delivery;

import com.auditflow.alerting.matching.Match;
import com.auditflow.alerting.recording.Alert;
import com.auditflow.alerting.recording.AlertOutbox;
import com.auditflow.alerting.testing.FakeServer;
import com.auditflow.alerting.testing.FakeServer.Answer;
import com.auditflow.alerting.testing.FakeServer.Request;
import com.auditflow.alerting.testing.TestDatabase;
import com.auditflow.common.model.AlertRule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.StandardEnvironment;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.auditflow.alerting.testing.TestDatabase.alertsFor;
import static com.auditflow.alerting.testing.TestDatabase.delivery;
import static com.auditflow.alerting.testing.TestDatabase.failures;
import static com.auditflow.alerting.testing.TestDatabase.jdbc;
import static com.auditflow.alerting.testing.TestDatabase.rule;
import static com.auditflow.alerting.testing.TestDatabase.save;
import static com.auditflow.alerting.testing.TestDatabase.savedEvent;
import static java.time.Duration.ofMillis;
import static java.time.Duration.ofMinutes;
import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Two replicas that share nothing but the database, and receivers that hang, fail and ask them to wait. */
@Testcontainers(disabledWithoutDocker = true)
class FairDeliveryTest {

    /** What a deployment gets, with half the workers and a retry soon enough to wait for. */
    private static final DeliverySettings SETTINGS = new DeliverySettings(4, ofSeconds(15), ofSeconds(1), 6, ofMinutes(5));
    /** Longer than we wait for an answer. */
    private static final Answer NEVER = Answer.of(200).after(ofSeconds(8));

    private final FakeServer slack = new FakeServer();
    private final Map<String, String> webhooks = new LinkedHashMap<>();
    private final List<AlertDispatcher> replicas = new ArrayList<>();

    @BeforeEach
    void emptyDatabase() {
        TestDatabase.empty();
    }

    @AfterEach
    void stop() {
        // together, because each waits for what it has on its way
        CompletableFuture.allOf(replicas.stream().map(one -> CompletableFuture.runAsync(one::stop))
                .toArray(CompletableFuture[]::new)).join();
        slack.close();
    }

    private void receiver(String customer, Answer... answers) {
        slack.answer("/" + customer, answers);
        webhooks.put(customer, slack.url("/" + customer));
        TestDatabase.approve(customer, "slack", slack.url("/" + customer));
    }

    private void startTwoReplicas() {
        startReplicas(2, SETTINGS);
    }

    private void startReplicas(int count, DeliverySettings settings) {
        StandardEnvironment test = new StandardEnvironment();
        test.setActiveProfiles("test");
        String routes = webhooks.entrySet().stream().map(Object::toString).collect(Collectors.joining(","));
        for (int i = 0; i < count; i++) {
            AlertDispatcher one = new AlertDispatcher(outbox(),
                    Map.of("slack", new NotifierConfig(TestDatabase.sender()).slack(routes, test)),
                    settings, false, URI.create("https://console.example/"), new SimpleMeterRegistry());
            replicas.add(one);
            one.start();
        }
    }

    private static AlertOutbox outbox() {
        return new AlertOutbox(TestDatabase.sender(), TestDatabase.senderTransactions(), ofMinutes(5));
    }

    /** By another replica than the two that send, which therefore find it at their next poll. */
    private static void fires(String eventId, String customerId) {
        AlertRule rule = save(rule("rule-" + eventId, customerId, "slack"));
        outbox().record(List.of(new Match(rule, savedEvent(eventId, customerId))));
    }

    private List<Request> requests(String customer) {
        return slack.requests().stream().filter(request -> request.path().equals("/" + customer)).toList();
    }

    @Test
    void moreHangingReceiversThanWorkersDoNotDelayTheOthers() {
        for (int i = 0; i < 20; i++) {
            receiver("hanging-" + i, NEVER);
            for (int n = 0; n < 5; n++) {
                fires("hanging-" + i + "-" + n, "hanging-" + i);
            }
        }
        IntStream.range(0, 5).forEach(i -> receiver("healthy-" + i, Answer.of(200)));
        startTwoReplicas();
        await().until(() -> slack.requests().size() >= 8);

        for (int n = 0; n < 10; n++) {
            for (int i = 0; i < 5; i++) {
                fires("healthy-" + i + "-" + n, "healthy-" + i);
            }
            await().pollDelay(ofSeconds(1)).until(() -> true);
        }

        await().atMost(ofSeconds(120)).until(() -> jdbc().queryForObject("""
                SELECT count(*) FROM alert_history WHERE customer_id LIKE 'healthy-%' AND delivery = 'SENT'
                """, Integer.class) == 50);
        List<Double> waits = jdbc().queryForList("""
                SELECT extract(epoch FROM delivered_at - triggered_at)::float8 FROM alert_history
                WHERE customer_id LIKE 'healthy-%' ORDER BY 1
                """, Double.class);
        assertThat(waits.get(47)).as("seconds until 95%% had arrived, of %s", waits).isLessThan(30);
        assertThat(jdbc().queryForObject("SELECT count(*) FROM alert_history WHERE delivery = 'PENDING'", Integer.class))
                .as("the others still wait").isGreaterThan(50);
    }

    /** With as many alerts each that none of them runs out of work. */
    private void hanging(int customers) {
        for (int i = 0; i < customers; i++) {
            receiver("hanging-" + i, NEVER);
            for (int n = 0; n < 12; n++) {
                fires("hanging-" + i + "-" + n, "hanging-" + i);
            }
        }
    }

    private static void awaitThatAllHaveHungOnce(int customers) {
        await().atMost(ofSeconds(90)).until(() -> jdbc().queryForObject(
                "SELECT count(DISTINCT customer_id) FROM alert_history WHERE customer_id LIKE 'hanging-%' AND failures IS NOT NULL",
                Integer.class) == customers);
    }

    @Test
    void aSingleWorkerIsNotLeftToTheReceiversThatHang() {
        hanging(1);
        IntStream.range(0, 3).forEach(i -> receiver("healthy-" + i, Answer.of(200)));
        startReplicas(1, new DeliverySettings(1, ofSeconds(15), ofSeconds(1), 6, ofMinutes(5)));
        awaitThatAllHaveHungOnce(1);

        IntStream.range(0, 3).forEach(i -> fires("healthy-" + i, "healthy-" + i));

        // one attempt that hangs, a poll, and room for a slow machine
        await().atMost(ofSeconds(15)).until(() ->
                IntStream.range(0, 3).allMatch(i -> delivery("healthy-" + i).equals("SENT")));
        int before = requests("hanging-0").size();
        await().atMost(ofSeconds(20)).until(() -> requests("hanging-0").size() > before);
    }

    @Test
    void aReceiverThatAnsweredLateOnceDoesNotWaitForAllThatHang() {
        hanging(12);
        receiver("healthy", Answer.of(200).after(ofMillis(1200)), Answer.of(200));
        // Two of the workers are for slow customers. Each round of those that hang takes 30 seconds.
        startReplicas(1, SETTINGS);
        awaitThatAllHaveHungOnce(12);
        fires("late", "healthy");
        await().atMost(ofSeconds(15)).until(() -> delivery("late").equals("SENT"));

        fires("next", "healthy");

        // one attempt that hangs, a poll, and room for a slow machine
        await().atMost(ofSeconds(12)).until(() -> delivery("next").equals("SENT"));
    }

    @Test
    void aCustomerHasOneAlertOnItsWayInAllReplicas() {
        receiver("acme", Answer.of(200).after(ofMillis(100)));
        for (int i = 0; i < 20; i++) {
            fires("e" + i, "acme");
        }
        startTwoReplicas();

        await().atMost(ofSeconds(30)).until(() -> outbox().pending() == 0);

        assertThat(requests("acme")).hasSize(20);
        assertThat(slack.mostAtOnce("/acme")).isOne();
    }

    @Test
    void aRequestToWaitHoldsForAllReplicas() {
        receiver("acme", Answer.of(429).with("Retry-After", "4"), Answer.of(200));
        for (int i = 0; i < 4; i++) {
            fires("e" + i, "acme");
        }
        startTwoReplicas();

        await().atMost(ofSeconds(15)).until(() -> requests("acme").size() >= 4);

        List<Request> requests = requests("acme");
        assertThat(Duration.ofNanos(requests.get(1).at() - requests.get(0).at())).isGreaterThanOrEqualTo(ofSeconds(4));
    }

    @Test
    void anAlertThatGetsNoAnswerHoldsUpTheNextOneForOneAttemptOnly() {
        receiver("acme", NEVER, Answer.of(200));
        fires("first", "acme");
        fires("next", "acme");
        startTwoReplicas();

        // five seconds for the answer, one for the poll of the other replica, and room for a slow machine
        await().atMost(ofSeconds(10)).until(() -> delivery("next").equals("SENT"));

        assertThat(delivery("first")).isEqualTo("PENDING");
        assertThat(failures("first")).containsExactly("slack: HttpTimeoutException");
    }

    @Test
    void aReplicaThatStandsStillInTheMiddleOfAnAttemptLosesTheTurn() {
        receiver("acme", Answer.of(200));
        fires("first", "acme");
        AlertOutbox frozen = outbox();
        Alert claimed = frozen.claim(1, 1, SETTINGS.lease()).get(0);
        CountDownLatch thaw = new CountDownLatch(1);
        CompletableFuture<Boolean> attempt = CompletableFuture.supplyAsync(() -> frozen.whileClaimed(claimed, () -> {
            try {
                return thaw.await(1, TimeUnit.MINUTES);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }).isPresent());
        fires("next", "acme");
        startTwoReplicas();

        // the lease and a poll, and room for a slow machine
        await().atMost(ofSeconds(22)).until(() -> delivery("first").equals("SENT") && delivery("next").equals("SENT"));

        thaw.countDown();
        assertThat(attempt.handle((held, lost) -> lost != null).join()).as("it cannot write down anything now").isTrue();
        assertThat(failures("first")).containsExactly("interrupted");
        assertThat(alertsFor("first").get(0)).containsEntry("attempts", 2);
        assertThat(requests("acme")).hasSize(2);
    }

    @Test
    void whoeverRetriesLooksAtTheApprovalAgainAndUsesNoOtherRoute() {
        receiver("acme", Answer.of(503));
        receiver("globex", Answer.of(200));
        fires("e1", "acme");
        startTwoReplicas();
        await().until(() -> !failures("e1").isEmpty());

        TestDatabase.approve("acme", "slack", slack.url("/globex"));

        await().atMost(ofSeconds(15)).until(() -> delivery("e1").equals("FAILED"));
        assertThat(failures("e1")).startsWith("slack: HTTP 503").hasSize(2);
        assertThat(requests("acme")).hasSize(1);
        assertThat(requests("globex")).isEmpty();
    }

    /** The largest customer raises 20 alerts a second, and 40 in a burst, if none of its rules cools down. */
    @Test
    void aBacklogOfOneCustomerIsSentFasterThanItArises() {
        receiver("acme", Answer.of(200));
        for (int i = 0; i < 400; i++) {
            fires("e" + i, "acme");
        }
        long began = System.nanoTime();
        startTwoReplicas();

        await().atMost(ofSeconds(60)).until(() -> outbox().pending() == 0);

        double rate = 400 / (Duration.ofNanos(System.nanoTime() - began).toMillis() / 1000.0);
        assertThat(requests("acme")).hasSize(400);
        assertThat(rate).as("alerts a second").isGreaterThan(20);
    }
}

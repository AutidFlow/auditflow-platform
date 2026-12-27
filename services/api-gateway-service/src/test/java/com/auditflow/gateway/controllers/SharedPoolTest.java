package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** All customers share one pool of connections, and one of them must not be able to empty it. */
class SharedPoolTest extends DatabaseTest {

    private static final Instant FROM = Instant.parse("2026-08-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-09-01T00:00:00Z");
    private static final String WINDOW = "from=" + FROM + "&to=" + TO;

    /** With room for a busy build machine. Without a connection, a request waits five seconds and fails. */
    private static final Duration ORDINARY = Duration.ofSeconds(3);

    /** Far more than the connections there are, as several browsers can ask. */
    private static final int AT_ONCE = 24;

    private final HttpClient http = HttpClient.newHttpClient();

    /** Deleting this many rows leaves their pages behind, and other tests look at what the planner makes of the size. */
    @AfterEach
    void leaveNoDeadRows() {
        jdbc.execute("TRUNCATE audit_events, audit_event_counts, alert_history");
    }

    @Test
    void oneCustomersSlowSummariesLeaveTheOthersAConnection() throws Exception {
        manySpansAndConflicts("acme");
        assertThat(othersWaitWhileAcmeAsksFor("/api/v1/reports/soc2/summary?" + WINDOW, 200, 429)).isLessThan(ORDINARY);
    }

    /** Without a match these read every event of their period. The statistics do so for the part of a day at either end. */
    @ParameterizedTest
    @ValueSource(strings = {"audit-logs?q=nowhere", "audit-logs?type=DATA_EXPORT", "audit-logs?riskLevel=MEDIUM",
            "audit-logs?riskLevel=CRITICAL", "audit-logs?anomalous=true", "alerts?delivery=FAILED", "stats?"})
    void oneCustomersSlowLookUpsLeaveTheOthersAConnection(String path) throws Exception {
        jdbc.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, risk_level, resource)
                SELECT 'e-' || i, 'acme', ?::timestamptz + i * interval '1 second', 'AUTH_EVENT', 'HIGH', repeat('orders ', 60)
                FROM generate_series(1, 150000) i""", FROM.toString());
        jdbc.update("""
                INSERT INTO alert_history (alert_id, customer_id, event_id, triggered_at, delivery)
                SELECT 'a-' || i, 'acme', 'e-' || i, ?::timestamptz + i * interval '1 second', 'SUPPRESSED'
                FROM generate_series(1, 150000) i""", FROM.toString());
        assertThat(othersWaitWhileAcmeAsksFor("/api/v1/" + path + "&from=" + FROM.plusSeconds(1800) + "&to=" + TO, 200, 429)).isLessThan(ORDINARY);
    }

    /** No limit holds these back, so each of them has to be cheap, also when all their rows share one instant. */
    @ParameterizedTest
    @ValueSource(strings = {"audit-logs?", "audit-logs?userId=user-1", "audit-logs?olderThan=e-75000", "alerts?",
            "alerts?ruleId=rule-1", "alerts?olderThan=a-75000"})
    void oneCustomersPlainListsLeaveTheOthersAConnection(String path) throws Exception {
        insert("alert_rules", "rule_id", "rule-1", "customer_id", "acme", "name", "Any");
        jdbc.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, user_id)
                SELECT 'e-' || i, 'acme', ?::timestamptz, 'AUTH_EVENT', 'user-1' FROM generate_series(1, 150000) i""", FROM.toString());
        jdbc.update("""
                INSERT INTO alert_history (alert_id, customer_id, event_id, rule_id, triggered_at)
                SELECT 'a-' || i, 'acme', 'e-' || i, 'rule-1', ?::timestamptz FROM generate_series(1, 150000) i""", FROM.toString());
        assertThat(othersWaitWhileAcmeAsksFor("/api/v1/" + path + "&" + WINDOW, 200)).isLessThan(ORDINARY);
    }

    /** Alerting holds the rules of a whole batch until its alerts are recorded, and a change waits for that with a connection. */
    @Test
    void oneCustomersRuleChangesLeaveTheOthersAConnection() throws Exception {
        insert("alert_rules", "rule_id", "rule-1", "customer_id", "acme", "name", "Any");
        HttpRequest change = HttpRequest.newBuilder(request("acme", "/api/v1/alert-rules/rule-1"), (name, value) -> true)
                .header("X-Roles", "admin").header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"name\":\"Any\"}")).build();
        var alerting = CompletableFuture.runAsync(() -> jdbc.execute(
                "WITH held AS MATERIALIZED (SELECT FROM alert_rules FOR NO KEY UPDATE) SELECT count(*), pg_sleep(8) FROM held"));
        assertThat(othersWaitWhileAcmeAsksFor(change, 200, 429)).isLessThan(ORDINARY);
        alerting.join();
    }

    private Duration othersWaitWhileAcmeAsksFor(String path, Integer... expected) throws Exception {
        return othersWaitWhileAcmeAsksFor(request("acme", path), expected);
    }

    /**
     * @param expected every status that acme gets
     * @return the longest that one ordinary request of another customer took
     */
    private Duration othersWaitWhileAcmeAsksFor(HttpRequest asked, Integer... expected) throws Exception {
        event("e-1", "other-co", FROM.plusSeconds(60), "controls", "SOC2:CC6.1");
        AtomicBoolean enough = new AtomicBoolean();
        Set<Integer> answers = ConcurrentHashMap.newKeySet();
        List<CompletableFuture<Void>> running = new ArrayList<>();
        for (int i = 0; i < AT_ONCE; i++) {
            running.add(askUntil(enough, answers, asked));
        }
        Duration longest = Duration.ZERO;
        try {
            Thread.sleep(1_000); // all of them are asking by now
            for (int round = 0; round < 10; round++) {
                for (String ordinary : List.of("/api/v1/audit-logs?" + WINDOW, "/api/v1/stats?" + WINDOW,
                        "/api/v1/reports/soc2/summary?" + WINDOW, "/api/v1/audit-logs?q=nothing&" + WINDOW)) {
                    Instant start = Instant.now();
                    HttpResponse<String> answer = http.send(request("other-co", ordinary), HttpResponse.BodyHandlers.ofString());
                    Duration took = Duration.between(start, Instant.now());
                    assertThat(answer.statusCode()).as(ordinary + " after " + took + ": " + answer.body()).isEqualTo(200);
                    longest = took.compareTo(longest) > 0 ? took : longest;
                }
            }
        } finally {
            enough.set(true);
            running.forEach(CompletableFuture::join);
        }
        // It gets its own answers too, and hears when to come back for the rest
        assertThat(answers).containsExactlyInAnyOrder(expected);
        return longest;
    }

    private CompletableFuture<Void> askUntil(AtomicBoolean enough, Set<Integer> answers, HttpRequest request) {
        return http.sendAsync(request, HttpResponse.BodyHandlers.ofString()).thenCompose(answer -> {
            answers.add(answer.statusCode());
            return enough.get() ? CompletableFuture.completedFuture(null) : askUntil(enough, answers, request);
        });
    }

    private HttpRequest request(String customer, String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).header("X-Customer-Id", customer).build();
    }

    private void manySpansAndConflicts(String customer) {
        for (String source : List.of("db-1", "db-2", "db-3")) {
            insert("ingestion_sources", "source_id", source, "customer_id", customer, "kind", "mysql", "approval_ref", "A",
                    "mysql_instance", UUID.randomUUID(), "dedicated", true, "enrolled_at", FROM.minus(Duration.ofDays(900)));
            // one break every six minutes for two years, up to the end of the period
            jdbc.update("""
                    INSERT INTO source_coverage (customer_id, source_id, span, claimed_from, covered_from, covered_to,
                                                 opened_because, confirmed_at)
                    SELECT ?, ?, i, at, at, at + interval '5 minutes', 'EVENTS_REFUSED', at
                    FROM (SELECT i, ?::timestamptz - (175000 - i) * interval '6 minutes' AS at FROM generate_series(1, 175000) i) s""",
                    customer, source, TO.toString());
        }
        jdbc.update("""
                INSERT INTO event_conflicts (customer_id, event_id, evidence_key, evidence_sha256, occurred_at)
                SELECT ?, 'e-1', 'customer_id=' || ? || '/' || i, encode(sha256(i::text::bytea), 'hex'),
                       ?::timestamptz + i * interval '1 second'
                FROM generate_series(1, 300000) i""", customer, customer, FROM.toString());
    }
}

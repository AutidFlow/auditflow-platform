package com.auditflow.alerting.recording;

import com.auditflow.alerting.testing.TestDatabase;
import com.auditflow.common.json.AuditJson;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.auditflow.alerting.testing.TestDatabase.jdbc;
import static com.auditflow.alerting.testing.TestDatabase.rule;
import static com.auditflow.alerting.testing.TestDatabase.save;
import static org.assertj.core.api.Assertions.assertThat;

/** Exercise the same prepared plan for both a sudden burst and a fully analyzed table. */
@Testcontainers(disabledWithoutDocker = true)
class PlanProbeTest {

    private static final int BATCH = 500;
    private static final int RULES = 20;
    private static final String PREFIX = "rule-0-";

    @Test
    void oneNoisyRuleCannotForceAHistoryScanForEveryIncomingAlert() {
        new TransactionTemplate(TestDatabase.transactions()).executeWithoutResult(tx -> {
            tx.setRollbackOnly();
            TestDatabase.empty();
            seedHistory();
            jdbc().execute("SET LOCAL plan_cache_mode = force_generic_plan");
            prepare("record_alerts", AlertOutbox.INSERT,
                    "varchar[], varchar[], varchar[], varchar[], varchar[], varchar[], varchar[], bigint");
            prepare("claim_alerts", AlertOutbox.CLAIM, "boolean, bigint, bigint, bigint, bigint");
            try {
                // EXPLAIN ANALYZE really inserts and claims. Give both plans the same starting point.
                Object emptyBatch = tx.createSavepoint();
                checkBatch("before ANALYZE");
                tx.rollbackToSavepoint(emptyBatch);
                jdbc().execute("ANALYZE alert_history");
                checkBatch("after ANALYZE");
            } finally {
                jdbc().execute("DEALLOCATE record_alerts");
                jdbc().execute("DEALLOCATE claim_alerts");
            }
        });
    }

    /**
     * Statistics from a time when one alert was waiting used to make Postgres search all
     * waiting alerts once for each of them. The backlog then grew because it had grown.
     */
    @Test
    void aBacklogDoesNotMakeAClaimMoreExpensive() {
        new TransactionTemplate(TestDatabase.transactions()).executeWithoutResult(tx -> {
            tx.setRollbackOnly();
            TestDatabase.empty();
            seedHistory();
            wait(1);
            jdbc().execute("ANALYZE alert_history");
            jdbc().execute("ANALYZE alert_turns");
            // The row policies of the service are part of its plans.
            jdbc().execute("SET LOCAL ROLE auditflow_alerting");
            prepare("claim_alerts", AlertOutbox.CLAIM, "boolean, bigint, bigint, bigint, bigint");
            try {
                for (String plans : List.of("force_generic_plan", "force_custom_plan")) {
                    jdbc().execute("SET LOCAL plan_cache_mode = " + plans);
                    long one = alertsReadByAClaim(tx);
                    Object quiet = tx.createSavepoint();
                    jdbc().execute("RESET ROLE");
                    wait(4000);
                    jdbc().execute("SET LOCAL ROLE auditflow_alerting");
                    assertThat(alertsReadByAClaim(tx)).as("alerts read with 4,001 waiting, %s", plans)
                            .isLessThan(one + 10);
                    tx.rollbackToSavepoint(quiet);
                }
            } finally {
                jdbc().execute("DEALLOCATE claim_alerts");
            }
        });
    }

    /** More alerts of one customer that have been due for a while. */
    private static void wait(int alerts) {
        jdbc().update("""
                INSERT INTO alert_history (alert_id, event_id, customer_id, rule_id, rule_name, channels, triggered_at,
                                           delivery, next_attempt_at, evidence_key, evidence_sha256)
                SELECT 'waiting-' || ? || '-' || i, 'event-0', 'customer-0', 'rule-0-1', 'n', 'slack', now(), 'PENDING',
                       now() - interval '1 minute', 'customer_id=customer-0/event-0.jsonl', repeat('a', 64)
                FROM generate_series(1, ?) i
                """, alerts, alerts);
    }

    private static long alertsReadByAClaim(TransactionStatus tx) {
        Object before = tx.createSavepoint();
        JsonNode claim = explain("claim_alerts(false, 4, 8, 60000, 3600000)");
        assertThat(claim.path("Actual Rows").asInt()).isOne();
        tx.rollbackToSavepoint(before);
        return alertsRead(claim);
    }

    private static void seedHistory() {
        jdbc().execute("""
                INSERT INTO audit_events(event_id, customer_id, occurred_at, event_type, evidence_key, evidence_sha256)
                SELECT 'event-' || i, 'customer-0', now(), 'API_CALL', 'customer_id=customer-0/batch.jsonl', repeat('a', 64)
                FROM generate_series(0, 499) i
                """);
        for (int customer = 0; customer < 4; customer++) {
            for (int i = 0; i < RULES; i++) {
                save(rule("rule-" + customer + "-" + i, "customer-" + customer, "slack"));
            }
        }
        // A burst on one rule over five minutes, followed by a return to normal traffic.
        jdbc().execute("""
                INSERT INTO alert_history (alert_id, event_id, customer_id, rule_id, rule_name, channels,
                                           triggered_at, delivery, next_attempt_at, delivered_at)
                SELECT 'storm-' || i, 'event-' || i, 'customer-0', 'rule-0-0', 'n', 'slack',
                       now() - interval '6 minutes' + i * interval '1 millisecond',
                       CASE WHEN i = 0 THEN 'SENT' ELSE 'SUPPRESSED' END,
                       now() - interval '1 minute', CASE WHEN i = 0 THEN now() END
                FROM generate_series(0, 299999) i
                """);
        // Ordinary records for these and other customers, only rule-0-1 still cooling down.
        jdbc().execute("""
                INSERT INTO alert_history (alert_id, event_id, customer_id, rule_id, rule_name, channels,
                                           triggered_at, delivery, delivered_at)
                SELECT 'old-' || i, 'event-' || i, 'customer-' || i % 4, 'rule-' || i % 4 || '-' || (i / 4) % 20,
                       'n', 'slack', now() - CASE WHEN i = 4 THEN interval '1 minute'
                                                 ELSE interval '1 hour' + i * interval '10 seconds' END,
                       'SENT', now()
                FROM generate_series(1, 200000) i
                """);
    }

    private static void checkBatch(String phase) {
        JsonNode insert = explain("record_alerts(" + array(i -> "batch-" + i) + ", "
                + array(i -> "customer-0") + ", " + array(i -> "event-" + i) + ", "
                + array(i -> PREFIX + i % RULES) + ", " + array(i -> "rule") + ", " + array(i -> "slack")
                + ", " + array(i -> "a".repeat(64)) + ", 300000)");
        // Buffer accesses count the work even when every page is cached.
        // This leaves room for index splits without depending on the speed of a CI machine.
        assertThat(blocks(insert)).as("blocks touched by the batch %s", phase).isLessThan(100L * BATCH);
        assertThat(insert.path("Tuples Inserted").asInt()).isEqualTo(BATCH);
        assertThat(jdbc().queryForObject("SELECT count(*) FROM alert_history WHERE delivery = 'PENDING'", Integer.class))
                .isEqualTo(RULES - 1);
        assertThat(jdbc().queryForObject("""
                SELECT count(*) FROM alert_history
                WHERE rule_id = ? AND delivery = 'SUPPRESSED'
                """, Integer.class, PREFIX + 1)).isEqualTo(BATCH / RULES);

        // now() is the transaction start. Make just the noisy rule due.
        assertThat(jdbc().update("""
                UPDATE alert_history SET next_attempt_at = now() - interval '1 second'
                WHERE delivery = 'PENDING' AND rule_id = ?
                """, PREFIX + 0)).isOne();
        JsonNode claim = explain("claim_alerts(false, 4, 8, 60000, 3600000)");
        assertThat(claim.path("Actual Rows").asInt()).isOne();
        assertThat(jdbc().queryForObject("""
                SELECT rule_id FROM alert_history WHERE attempts = 1
                """, String.class)).isEqualTo(PREFIX + 0);
    }

    /** Kept or not. A scan reports the mean of its runs. */
    private static long alertsRead(JsonNode plan) {
        long read = 0;
        if (plan.path("Relation Name").asString("").equals("alert_history") && plan.path("Node Type").asString().endsWith("Scan")) {
            read = plan.path("Actual Loops").asLong() * (plan.path("Actual Rows").asLong()
                    + plan.path("Rows Removed by Filter").asLong(0) + plan.path("Rows Removed by Index Recheck").asLong(0));
        }
        for (JsonNode part : plan.path("Plans")) {
            read += alertsRead(part);
        }
        return read;
    }

    private static long blocks(JsonNode plan) {
        return plan.required("Shared Hit Blocks").asLong() + plan.required("Shared Read Blocks").asLong();
    }

    private static JsonNode explain(String call) {
        String json = jdbc().queryForObject("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) EXECUTE " + call,
                String.class);
        return AuditJson.mapper().readTree(json).get(0).required("Plan");
    }

    /** PREPARE uses numbered parameters instead of JDBC's question marks. */
    private static void prepare(String name, String sql, String types) {
        StringBuilder numbered = new StringBuilder();
        int n = 0;
        for (char c : sql.toCharArray()) {
            if (c == '?') {
                numbered.append('$').append(++n);
            } else {
                numbered.append(c);
            }
        }
        jdbc().execute("PREPARE " + name + "(" + types + ") AS " + numbered);
    }

    /** Only test constants appear in these EXECUTE arguments. */
    private static String array(IntFunction<String> element) {
        return IntStream.range(0, BATCH).mapToObj(element)
                .collect(Collectors.joining(",", "'{", "}'"));
    }
}

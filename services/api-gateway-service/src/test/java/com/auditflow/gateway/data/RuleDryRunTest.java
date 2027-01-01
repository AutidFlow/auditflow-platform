package com.auditflow.gateway.data;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AlertRule;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.rules.InvalidConditionException;
import com.auditflow.common.rules.RuleMatcher;
import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.api.AuditLogRow;
import com.auditflow.gateway.api.RuleCheck.DryRun;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;

class RuleDryRunTest extends DatabaseTest {

    private static final Instant TO = Instant.parse("2026-09-08T00:00:00Z");
    private static final Instant FROM = TO.minus(Duration.ofDays(7));

    @Autowired
    private TenantJdbc tenant;
    @Autowired
    private RuleDryRun dryRun;

    private DryRun run(RuleDryRun with, UnaryOperator<AlertRule.Builder> rule) throws InvalidConditionException {
        return with.run(RuleMatcher.of(rule.apply(AlertRule.builder().ruleId("draft").customerId("acme").name("draft")).build()), FROM, TO);
    }

    private static Instant hoursBefore(long hours) {
        return TO.minus(Duration.ofHours(hours));
    }

    @Test
    void countsWhatWouldHaveFiredAndShowsTheNewest() throws Exception {
        for (int i = 1; i <= 8; i++) {
            event("e-" + i, "acme", hoursBefore(i), "action", "LOGIN_FAILURE", "risk_level", "HIGH");
        }
        event("low", "acme", hoursBefore(1), "action", "LOGIN_FAILURE", "risk_level", "LOW");
        event("no-risk", "acme", hoursBefore(1), "action", "LOGIN_FAILURE");
        event("other-type", "acme", hoursBefore(1), "event_type", "API_CALL", "action", "LOGIN_FAILURE", "risk_level", "HIGH");
        event("other-action", "acme", hoursBefore(1), "action", "LOGIN_SUCCESS", "risk_level", "HIGH");
        event("too-old", "acme", FROM.minusSeconds(1), "action", "LOGIN_FAILURE", "risk_level", "HIGH");
        event("not-theirs", "other-co", hoursBefore(1), "action", "LOGIN_FAILURE", "risk_level", "HIGH");

        DryRun result = run(dryRun, rule -> rule.eventType(EventType.AUTH_EVENT).riskThreshold(RiskLevel.MEDIUM)
                .conditionExpression("action == 'LOGIN_FAILURE'"));

        assertThat(result.matched()).isEqualTo(8);
        assertThat(result.scanned()).as("all of the customer's events in the window").isEqualTo(12);
        assertThat(result.complete()).isTrue();
        assertThat(result.from()).isEqualTo(FROM);
        assertThat(result.sample()).extracting(AuditLogRow::eventId).containsExactly("e-1", "e-2", "e-3", "e-4", "e-5");
    }

    /**
     * A condition may mention any of these. A dry run that did not load one
     * of them would promise silence for a rule that fires all day.
     */
    @Test
    void seesEveryFieldAConditionMayMention() throws Exception {
        event("e-1", "acme", hoursBefore(1), "user_id", "boris", "session_id", "s-9", "resource", "payroll", "action", "SELECT",
                "ip_address", "203.0.113.7", "user_agent", "psql/16", "location", "Lyon", "query", "SELECT * FROM salaries",
                "tags", Map.of("env", "prod"), "risk_level", "HIGH", "anomalous", true, "controls", "SOC2:CC6.1");
        event("e-2", "acme", hoursBefore(2), "user_id", "someone else");

        for (String condition : new String[]{"userId == 'boris'", "sessionId == 's-9'", "resource == 'payroll'", "action == 'SELECT'",
                "ipAddress == '203.0.113.7'", "userAgent == 'psql/16'", "location == 'Lyon'", "query.contains('salaries')",
                "tags['env'] == 'prod'", "riskLevel.name() == 'HIGH'", "anomalous", "eventId == 'e-1'"}) {
            assertThat(run(dryRun, rule -> rule.conditionExpression(condition)).matched()).as(condition).isEqualTo(1);
        }
    }

    @Test
    void generatedAndExplicitTimesHaveTheSameRuleFieldsInPreviewsAndLiveEvents() throws Exception {
        var live = AuditEvent.builder().customerId("acme").eventId("generated")
                .type(EventType.AUTH_EVENT).timestamp(hoursBefore(1)).arrivalTimestamp(true).build();
        var explicit = live.toBuilder().eventId("explicit").arrivalTimestamp(false).build();
        event("generated", "acme", live.getTimestamp());
        event("explicit", "acme", explicit.getTimestamp());
        // The sample short-circuits. Only live and historical data exercise the computed property.
        String hidden = "eventId == 'sample' || #root['arrival' + 'Timestamp']";
        for (String expression : List.of(hidden, "timestamp != null")) {
            var matcher = RuleMatcher.of(AlertRule.builder().ruleId("r").name("r").customerId("acme")
                    .conditionExpression(expression).build());
            var matches = List.of(live, explicit).stream().filter(matcher).map(AuditEvent::getEventId).toList();
            assertThat(matches).hasSize(expression.equals(hidden) ? 0 : 2);
            assertThat(dryRun.run(matcher, FROM, TO).sample()).extracting(AuditLogRow::eventId)
                    .containsExactlyInAnyOrderElementsOf(matches);
        }
    }

    @ParameterizedTest
    @CsvSource({
            "2026-09-01T10:15:30.123456499Z, 2026-09-01T10:15:30.123456Z",
            "2026-09-01T10:15:30.123456500Z, 2026-09-01T10:15:30.123457Z",
            "2026-09-01T10:15:30.123456789Z, 2026-09-01T10:15:30.123457Z",
            "2026-09-01T10:15:30.999999999Z, 2026-09-01T10:15:31Z"
    })
    void liveAndPreviewRulesSeeTheSameRecordedMicrosecond(Instant source, Instant recorded) throws Exception {
        var live = AuditEvent.builder().customerId("acme").eventId("precise")
                .type(EventType.AUTH_EVENT).timestamp(source).build();
        event("precise", "acme", source);
        var matcher = RuleMatcher.of(AlertRule.builder().ruleId("r").name("r").customerId("acme")
                .conditionExpression("timestamp.nano == " + recorded.getNano()
                        + " && timestamp.epochSecond == " + recorded.getEpochSecond()).build());

        assertThat(dryRun.run(matcher, FROM, TO).sample()).extracting(AuditLogRow::occurredAt).containsExactly(recorded);
        assertThat(matcher.test(live)).isTrue();
        assertThat(live.getTimestamp()).isEqualTo(source);
    }

    @Test
    void previewsUseTheRecordedSourceAndLeaveLegacyEventsUnattributed() throws Exception {
        event("shared", "acme", hoursBefore(1), "source_id", "mysql-acme");
        event("shared", "other-co", hoursBefore(1), "source_id", "mysql-other");
        event("legacy", "acme", hoursBefore(2));

        DryRun mysql = run(dryRun, rule -> rule.conditionExpression("sourceId == 'mysql-acme'"));
        assertThat(mysql.sample()).extracting(AuditLogRow::eventId).containsExactly("shared");
        assertThat(run(dryRun, rule -> rule.conditionExpression("sourceId == 'mysql-other'")).matched()).isZero();
        assertThat(run(dryRun, rule -> rule.conditionExpression("sourceId.startsWith('mysql-')")).matched()).isOne();
        assertThat(run(dryRun, rule -> rule.conditionExpression("sourceId == null")).sample())
                .extracting(AuditLogRow::eventId).containsExactly("legacy");
    }

    @Test
    void saysHowFarBackItGotWhenThereIsTooMuchToLookAt() throws Exception {
        for (int i = 1; i <= 10; i++) {
            event("e-" + i, "acme", hoursBefore(i), "anomalous", i % 2 == 0);
        }
        event("quiet-day", "acme", hoursBefore(5), "event_type", "API_CALL");
        RuleDryRun small = new RuleDryRun(tenant, new HeavyWork(1, 1, 3, new SimpleMeterRegistry()), 6);

        DryRun result = run(small, rule -> rule.eventType(EventType.AUTH_EVENT).conditionExpression("anomalous"));

        assertThat(result.complete()).isFalse();
        assertThat(result.from()).isEqualTo(hoursBefore(6));
        assertThat(result.scanned()).as("e-1 to e-6 and the API call").isEqualTo(7);
        assertThat(result.matched()).isEqualTo(3);
        assertThat(run(new RuleDryRun(tenant, new HeavyWork(1, 1, 3, new SimpleMeterRegistry()), 10), rule -> rule.eventType(EventType.AUTH_EVENT)).complete())
                .as("exactly as many as it looks at").isTrue();
    }

    @Test
    void aCapInsideOneTimestampCountsOnlyTheVisitedPrefixInStableOrder() throws Exception {
        for (String id : List.of("b", "e", "a", "c")) event(id, "acme", hoursBefore(1));
        event("d", "acme", hoursBefore(1), "event_type", "API_CALL");
        event("aa", "other-co", hoursBefore(1));
        RuleDryRun small = new RuleDryRun(tenant, new HeavyWork(1, 1, 3, new SimpleMeterRegistry()), 2);
        DryRun all = run(small, rule -> rule);
        assertThat(all.complete()).isFalse();
        assertThat(all.scanned()).isEqualTo(2);
        assertThat(all.matched()).isEqualTo(2);
        assertThat(all.sample()).extracting(AuditLogRow::eventId).containsExactly("e", "d");
        DryRun filtered = run(small, rule -> rule.eventType(EventType.AUTH_EVENT));
        assertThat(filtered.scanned()).as("the skipped API call is inside the scanned prefix").isEqualTo(3);
        assertThat(filtered.sample()).extracting(AuditLogRow::eventId).containsExactly("e", "c");
    }

    /** During a deploy an older gateway may meet an event type that only the newer services know. */
    @Test
    void anEventOfAnUnknownTypeIsPassedOver() throws Exception {
        event("e-1", "acme", hoursBefore(1));
        event("e-new", "acme", hoursBefore(2), "event_type", "TELEPATHY");

        DryRun result = run(dryRun, rule -> rule);
        assertThat(result.matched()).isEqualTo(1);
        assertThat(result.scanned()).isEqualTo(2);
    }
}

package com.auditflow.common.rules;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AlertRule;
import com.auditflow.common.model.AuditEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RuleMatcherTest {

    private static AuditEvent event(EventType type, RiskLevel risk, String action) {
        return AuditEvent.builder().eventId("e").customerId("acme").type(type).riskLevel(risk)
                .action(action).resource("login").timestamp(Instant.EPOCH).build();
    }

    private static AlertRule.Builder rule() {
        return AlertRule.builder().ruleId("r").customerId("acme").name("r").enabled(true);
    }

    @Test
    void everyCriterionMustHold() throws Exception {
        AlertRule rule = rule().eventType(EventType.AUTH_EVENT).riskThreshold(RiskLevel.MEDIUM)
                .conditionExpression("action == 'LOGIN_FAILURE'").build();

        assertThat(RuleMatcher.of(rule).test(event(EventType.AUTH_EVENT, RiskLevel.HIGH, "LOGIN_FAILURE"))).isTrue();
        assertThat(RuleMatcher.of(rule).test(event(EventType.AUTH_EVENT, RiskLevel.MEDIUM, "LOGIN_FAILURE"))).isTrue();
        assertThat(RuleMatcher.of(rule).test(event(EventType.AUTH_EVENT, RiskLevel.LOW, "LOGIN_FAILURE"))).isFalse();
        assertThat(RuleMatcher.of(rule).test(event(EventType.FILE_ACCESS, RiskLevel.HIGH, "LOGIN_FAILURE"))).isFalse();
        assertThat(RuleMatcher.of(rule).test(event(EventType.AUTH_EVENT, RiskLevel.HIGH, "LOGIN_SUCCESS"))).isFalse();
    }

    @Test
    void unsetCriteriaImposeNothing() throws Exception {
        AlertRule rule = rule().build();
        assertThat(RuleMatcher.of(rule).test(event(EventType.DATA_EXPORT, null, null))).isTrue();
    }

    @Test
    void disabledRulesAndOtherCustomersNeverMatch() throws Exception {
        assertThat(RuleMatcher.of(rule().enabled(false).build()).test(event(EventType.AUTH_EVENT, RiskLevel.HIGH, "x")))
                .isFalse();
        assertThat(RuleMatcher.of(rule().customerId("other").build()).test(event(EventType.AUTH_EVENT, RiskLevel.HIGH, "x")))
                .isFalse();
    }

    @Test
    void anEventWithoutARiskLevelIsBelowEveryThreshold() throws Exception {
        assertThat(RuleMatcher.of(rule().riskThreshold(RiskLevel.LOW).build()).test(event(EventType.AUTH_EVENT, null, "x")))
                .isFalse();
    }

    @Test
    void aRuleWhoseConditionCannotRunIsRefusedRatherThanSilentlyNeverFiring() {
        assertThatThrownBy(() -> RuleMatcher.of(rule().conditionExpression("oops((").build()))
                .isInstanceOf(InvalidConditionException.class);
    }
}

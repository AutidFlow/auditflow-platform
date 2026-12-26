package com.auditflow.common.rules;

import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AlertRule;
import com.auditflow.common.model.AuditEvent;

import java.util.function.Predicate;

/**
 * An {@link AlertRule}, ready to run: does this event trip it? Every
 * criterion must hold: the rule is enabled, the event is the same
 * customer's, its type is the rule's (when set), its risk is at or above
 * the threshold (when set), and the {@link Condition} is true.
 *
 * <p>Shared so that alerting-service, which raises the alerts, and the
 * gateway's dry run, which answers "how often would this have fired last
 * week?" before the rule is saved, have one definition of a match.
 */
public final class RuleMatcher implements Predicate<AuditEvent> {

    private final AlertRule rule;
    private final Condition condition;

    private RuleMatcher(AlertRule rule, Condition condition) {
        this.rule = rule;
        this.condition = condition;
    }

    public static RuleMatcher of(AlertRule rule) throws InvalidConditionException {
        return new RuleMatcher(rule, Condition.parse(rule.getConditionExpression()));
    }

    public AlertRule rule() {
        return rule;
    }

    @Override
    public boolean test(AuditEvent event) {
        return rule.isEnabled()
                && rule.getCustomerId().equals(event.getCustomerId())
                && (rule.getEventType() == null || rule.getEventType() == event.getType())
                && (rule.getRiskThreshold() == null || rank(event.getRiskLevel()) >= rank(rule.getRiskThreshold()))
                && condition.test(event);
    }

    private static int rank(RiskLevel riskLevel) {
        return riskLevel == null ? -1 : riskLevel.ordinal();
    }
}

package com.auditflow.alerting.matching;

import com.auditflow.common.model.AlertRule;
import com.auditflow.common.model.AuditEvent;

/** This event tripped this rule. */
public record Match(AlertRule rule, AuditEvent event) {
    public Match {
        if (rule.getCustomerId() == null || !rule.getCustomerId().equals(event.getCustomerId())) {
            throw new IllegalArgumentException("An event and its alert rule must belong to the same customer");
        }
    }
}

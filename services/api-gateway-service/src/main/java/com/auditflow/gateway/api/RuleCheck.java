package com.auditflow.gateway.api;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.rules.Condition;
import jakarta.validation.constraints.Size;

import java.time.Instant;
import java.util.List;

/** The rule editor's two questions: "is this valid?" and "how often would it have fired?". */
public final class RuleCheck {

    private RuleCheck() {
    }

    /** The parts of a rule that decide whether an event matches. */
    public record Draft(EventType eventType, RiskLevel riskThreshold,
                        @Size(max = Condition.MAX_LENGTH) String conditionExpression) {
    }

    /**
     * @param error what is wrong with the condition, or null
     */
    public record Validation(boolean valid, String error) {
    }

    /**
     * @param from     the start of what was looked at: later than asked for when there was
     *                 too much to look at all of it
     * @param complete whether every candidate was evaluated, including all ties at {@code from}
     * @param scanned  the customer's events covered, excluding any unvisited tail at {@code from}
     * @param matched  how many of them the draft would have fired on
     * @param sample   up to five of those, newest first
     */
    public record DryRun(Instant from, Instant to, boolean complete, long scanned, long matched,
                         List<AuditLogRow> sample) {
    }
}

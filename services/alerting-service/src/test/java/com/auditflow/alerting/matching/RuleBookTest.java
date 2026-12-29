package com.auditflow.alerting.matching;

import com.auditflow.alerting.testing.TestDatabase;
import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.rules.AlertRuleRows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;

import static com.auditflow.alerting.testing.TestDatabase.jdbc;
import static com.auditflow.alerting.testing.TestDatabase.rule;
import static com.auditflow.alerting.testing.TestDatabase.save;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers(disabledWithoutDocker = true)
@ExtendWith(OutputCaptureExtension.class)
class RuleBookTest {

    private static final AuditEvent ACME = TestDatabase.event("e1", "acme").build();

    @BeforeEach
    void emptyDatabase() {
        TestDatabase.empty();
    }

    private static List<String> tripped(RuleBook rules, AuditEvent event) {
        return rules.matching(event).stream().map(match -> match.rule().getRuleId()).sorted().toList();
    }

    @Test
    void anEventTripsTheMatchingRulesOfItsOwnCustomerOnly() {
        save(rule("failures", "acme").conditionExpression("action == 'LOGIN_FAILURE'"));
        save(rule("everything", "acme"));
        save(rule("exports", "acme").eventType(EventType.DATA_EXPORT));
        save(rule("disabled", "acme").enabled(false));
        save(rule("somebody-elses", "globex"));

        RuleBook rules = new RuleBook(jdbc());

        assertThat(tripped(rules, ACME)).containsExactly("everything", "failures");
        assertThat(tripped(rules, TestDatabase.event("e2", "globex").build())).containsExactly("somebody-elses");
        assertThat(tripped(rules, TestDatabase.event("e3", "initech").build())).isEmpty();
    }

    @Test
    void aRuleAddedChangedOrRemovedIsLiveAfterTheNextRefresh() {
        save(rule("changed", "acme").conditionExpression("action == 'SOMETHING_ELSE'"));
        save(rule("removed", "acme"));
        RuleBook rules = new RuleBook(jdbc());
        assertThat(tripped(rules, ACME)).containsExactly("removed");

        jdbc().update("UPDATE alert_rules SET condition_expression = NULL WHERE rule_id = 'changed'");
        jdbc().update("DELETE FROM alert_rules WHERE rule_id = 'removed'");
        save(rule("added", "acme"));
        rules.refresh();

        assertThat(tripped(rules, ACME)).containsExactly("added", "changed");
    }

    @Test
    void aConditionThatDoesNotParseCostsOnlyItsOwnRule() {
        jdbc().update("INSERT INTO alert_rules (" + AlertRuleRows.COLUMNS + ") VALUES "
                + "('broken', 'acme', 'n', NULL, NULL, NULL, 'action ==', true, 'slack'), "
                + "('sneaky', 'acme', 'n', NULL, NULL, NULL, 'T(java.lang.Runtime).getRuntime() != null', true, 'slack'), "
                + "('from-the-future', 'acme', 'n', NULL, 'NO_SUCH_TYPE', NULL, NULL, true, 'slack'), "
                + "('fine', 'acme', 'n', NULL, NULL, NULL, 'true', true, 'slack')");

        assertThat(tripped(new RuleBook(jdbc()), ACME)).containsExactly("fine");
    }

    @Test
    void aBrokenRuleIsReportedWhenItAppearsAndNotOnEveryRefresh(CapturedOutput output) {
        save(rule("broken", "acme").conditionExpression("action =="));
        RuleBook rules = new RuleBook(jdbc());
        rules.refresh();
        rules.refresh();
        rules.matching(ACME);
        assertThat(output.toString().split("Alert rule 'broken' of customer acme is skipped", -1)).hasSize(2);

        // broken in another way: that is news
        jdbc().update("UPDATE alert_rules SET condition_expression = 'riskLevel >' WHERE rule_id = 'broken'");
        rules.refresh();
        rules.refresh();
        assertThat(output.toString().split("Alert rule 'broken' of customer acme is skipped", -1)).hasSize(3);
    }

    @Test
    void theServiceDoesNotStartWhenTheFirstLoadFails() {
        whileRulesCannotBeRead(() -> assertThatThrownBy(() -> new RuleBook(jdbc()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("refusing to start with no rules"));
    }

    @Test
    void aLaterLoadThatFailsLeavesTheRulesArmed() {
        save(rule("armed", "acme"));
        RuleBook rules = new RuleBook(jdbc());

        whileRulesCannotBeRead(rules::refresh);

        assertThat(tripped(rules, ACME)).containsExactly("armed");
    }

    private static void whileRulesCannotBeRead(Runnable action) {
        jdbc().execute("ALTER TABLE alert_rules RENAME TO alert_rules_away");
        try {
            action.run();
        } finally {
            jdbc().execute("ALTER TABLE alert_rules_away RENAME TO alert_rules");
        }
    }
}

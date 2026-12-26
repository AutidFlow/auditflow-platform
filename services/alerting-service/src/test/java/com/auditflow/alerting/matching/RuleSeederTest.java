package com.auditflow.alerting.matching;

import com.auditflow.alerting.testing.TestDatabase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.DefaultResourceLoader;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static com.auditflow.alerting.testing.TestDatabase.jdbc;
import static com.auditflow.alerting.testing.TestDatabase.rule;
import static com.auditflow.alerting.testing.TestDatabase.save;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Seeding fills an empty customer, once. It used to upsert on every start,
 * which made the file the source of truth instead of the table: an edit
 * through the API was reverted by the next deploy, and a rule someone
 * disabled came back enabled.
 */
@Testcontainers(disabledWithoutDocker = true)
class RuleSeederTest {

    @TempDir
    private Path files;

    @BeforeEach
    void emptyDatabase() {
        TestDatabase.empty();
    }

    private void seed(String json) throws IOException {
        Path file = Files.writeString(files.resolve("rules.json"), json);
        seedFrom(file.toUri().toString());
    }

    private static void seedFrom(String location) {
        new RuleSeeder(new DefaultResourceLoader(), jdbc(), location).load();
    }

    private static List<String> rules() {
        return jdbc().queryForList("SELECT customer_id || '/' || rule_id FROM alert_rules ORDER BY 1", String.class);
    }

    @Test
    void anEmptyCustomerIsSeededFromTheFile() {
        seedFrom("classpath:test-rules.json");

        assertThat(rules()).containsExactly("other-co/other-rule", "resistance/login-failures", "resistance/pii-view");
        assertThat(jdbc().queryForMap("SELECT * FROM alert_rules WHERE rule_id = 'pii-view'"))
                .containsEntry("name", "PII viewed").containsEntry("event_type", "FILE_ACCESS")
                .containsEntry("risk_threshold", "HIGH").containsEntry("notification_channels", "slack,email")
                .containsEntry("enabled", true);
    }

    @Test
    void aCustomerThatAlreadyHasRulesIsLeftAlone() {
        // the whole point: their edits and their disabled rules survive a deploy
        save(rule("login-failures", "resistance", "email").enabled(false));

        seedFrom("classpath:test-rules.json");

        assertThat(rules()).containsExactly("other-co/other-rule", "resistance/login-failures");
        assertThat(jdbc().queryForObject("SELECT enabled FROM alert_rules WHERE rule_id = 'login-failures'", Boolean.class))
                .isFalse();
    }

    @Test
    void oneUnusableRuleDoesNotStopTheRest() throws IOException {
        seed("""
                [{"ruleId": "nameless", "customerId": "acme"},
                 {"ruleId": "fine", "customerId": "acme", "name": "Fine"}]""");

        assertThat(rules()).containsExactly("acme/fine");
    }

    @Test
    void anIdThatBelongsToAnotherCustomerIsNotTakenOver() throws IOException {
        save(rule("shared-id", "globex"));

        seed("""
                [{"ruleId": "shared-id", "customerId": "acme", "name": "Taken"},
                 {"ruleId": "own-id", "customerId": "acme", "name": "Free"}]""");

        assertThat(rules()).containsExactly("acme/own-id", "globex/shared-id");
    }

    @Test
    void aMissingFileOrNoneAtAllSeedsNothing() {
        seedFrom("classpath:does-not-exist.json");
        seedFrom("");

        assertThat(rules()).isEmpty();
    }

    @Test
    void aFileThatIsNotRulesStopsTheStart() {
        assertThatThrownBy(() -> seed("not json"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("rules.json");
    }
}

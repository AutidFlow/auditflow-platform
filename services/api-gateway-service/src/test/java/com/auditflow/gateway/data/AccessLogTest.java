package com.auditflow.gateway.data;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AlertRule;
import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.controllers.RequestScope;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** What a customer can find out about who looked at their data and who changed their rules. */
class AccessLogTest extends DatabaseTest {

    @BeforeEach
    void anEventToLookAt() {
        event("evt-1", "acme", Instant.parse("2026-09-02T10:00:00Z"));
    }

    private static MockHttpServletRequestBuilder operatorViewing(String customer, String reason, String path) {
        MockHttpServletRequestBuilder request = as("platform", get(path)).header("X-Roles", "operator")
                .header(RequestScope.ACTING_HEADER, customer);
        return reason == null ? request : request.header(RequestScope.REASON_HEADER, reason);
    }

    @Test
    void theCustomerSeesThatAnOperatorLookedAndWhy() throws Exception {
        mockMvc.perform(operatorViewing("acme", "Ticket%204711%3A%20na%C3%AFve%20import", "/api/v1/audit-logs/evt-1"))
                .andExpect(status().isOk());

        mockMvc.perform(as("acme", get("/api/v1/access-log")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].action").value("VIEWED"))
                .andExpect(jsonPath("$[0].target").value("audit-logs/evt-1"))
                .andExpect(jsonPath("$[0].reason").value("Ticket 4711: naïve import"))
                .andExpect(jsonPath("$[0].operator").value(true))
                .andExpect(jsonPath("$[0].actor").value("AuditFlow operator"))
                .andExpect(jsonPath("$[0].times").value(1));
        // which of our people it was is on record, but not theirs to see
        assertThat(jdbc.queryForList("SELECT actor FROM access_log", String.class)).containsExactly("dev");
    }

    @Test
    void lookingAgainWithinTheHourAddsToTheEntry() throws Exception {
        for (int i = 0; i < 3; i++) {
            mockMvc.perform(operatorViewing("acme", "ticket", "/api/v1/alerts")).andExpect(status().isOk());
        }
        mockMvc.perform(operatorViewing("acme", "another ticket", "/api/v1/alerts")).andExpect(status().isOk());

        mockMvc.perform(as("acme", get("/api/v1/access-log")))
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].reason").value("another ticket"))
                .andExpect(jsonPath("$[1].times").value(3));
    }

    @Test
    void withoutAReasonNothingIsShown() throws Exception {
        for (String reason : new String[]{null, "", "%20%0A%20", "x".repeat(201), "%zz"}) {
            mockMvc.perform(operatorViewing("acme", reason, "/api/v1/audit-logs"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.message").value(containsString(RequestScope.REASON_HEADER)));
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM access_log", Integer.class)).isZero();
    }

    /** No record, no data: here the record cannot be written because nothing can. */
    @Test
    void whatCannotBeRecordedIsNotShown() throws Exception {
        jdbc.execute("ALTER TABLE access_log RENAME TO access_log_gone");
        try {
            mockMvc.perform(operatorViewing("acme", "ticket", "/api/v1/audit-logs"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.error").value("authority_unavailable"))
                    .andExpect(content().string(not(containsString("evt-1"))));
        } finally {
            jdbc.execute("ALTER TABLE access_log_gone RENAME TO access_log");
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM access_log", Integer.class)).isZero();
    }

    @Test
    void lookingAtOnesOwnDataIsNotAnEvent() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/audit-logs"))).andExpect(status().isOk());
        mockMvc.perform(operatorViewing("platform", null, "/api/v1/audit-logs")).andExpect(status().isOk());

        assertThat(jdbc.queryForObject("SELECT count(*) FROM access_log", Integer.class)).isZero();
    }

    @Test
    void everyRuleChangeIsThereWithBeforeAndAfter() throws Exception {
        String rule = "{\"name\":\"Failed logins\",\"riskThreshold\":\"%s\",\"enabled\":%s}";
        String location = mockMvc.perform(as("acme", "admin", post("/api/v1/alert-rules"))
                        .contentType(MediaType.APPLICATION_JSON).content(rule.formatted("HIGH", true)))
                .andExpect(status().isCreated()).andReturn().getResponse().getHeader("Location");
        for (int i = 0; i < 2; i++) { // the second time changes nothing
            mockMvc.perform(as("acme", "admin", put(location))
                    .contentType(MediaType.APPLICATION_JSON).content(rule.formatted("HIGH", false))).andExpect(status().isOk());
        }
        mockMvc.perform(as("acme", "admin", delete(location))).andExpect(status().isNoContent());

        mockMvc.perform(as("acme", get("/api/v1/access-log")))
                .andExpect(jsonPath("$.length()").value(3))
                .andExpect(jsonPath("$[0].action").value("RULE_DELETED"))
                .andExpect(jsonPath("$[0].detail.name[0]").value("Failed logins"))
                .andExpect(jsonPath("$[0].detail.name[1]").doesNotExist())
                .andExpect(jsonPath("$[1].action").value("RULE_CHANGED"))
                .andExpect(jsonPath("$[1].target").value("Failed logins"))
                .andExpect(jsonPath("$[1].operator").value(false))
                .andExpect(jsonPath("$[1].detail.length()").value(1))
                .andExpect(jsonPath("$[1].detail.enabled[0]").value(true))
                .andExpect(jsonPath("$[1].detail.enabled[1]").value(false))
                .andExpect(jsonPath("$[2].action").value("RULE_CREATED"));
    }

    @Test
    void aChangeThatCannotBeRecordedDoesNotHappen() throws Exception {
        insert("alert_rules", "rule_id", "r-1", "customer_id", "acme", "name", "Failed logins");
        jdbc.execute("ALTER TABLE access_log RENAME TO access_log_gone");
        try {
            mockMvc.perform(as("acme", "admin", delete("/api/v1/alert-rules/r-1"))).andExpect(status().isInternalServerError());
        } finally {
            jdbc.execute("ALTER TABLE access_log_gone RENAME TO access_log");
        }
        assertThat(jdbc.queryForList("SELECT rule_id FROM alert_rules", String.class)).containsExactly("r-1");
    }

    @Test
    void takingAReportIsRecorded() throws Exception {
        mockMvc.perform(as("acme", "analyst", get("/api/v1/reports/soc2")).param("format", "csv")
                .param("from", "2026-09-01T00:00:00Z").param("to", "2026-10-01T00:00:00Z")).andExpect(status().isOk());

        mockMvc.perform(as("acme", get("/api/v1/access-log")))
                .andExpect(jsonPath("$[0].action").value("REPORT_DOWNLOADED"))
                .andExpect(jsonPath("$[0].target").value("SOC2"))
                .andExpect(jsonPath("$[0].detail.format").value("CSV"))
                .andExpect(jsonPath("$[0].detail.from").value("2026-09-01T00:00:00Z"));
    }

    @Test
    void anotherCustomersLogIsNotTheirs() throws Exception {
        mockMvc.perform(operatorViewing("globex", "ticket", "/api/v1/alerts")).andExpect(status().isOk());

        mockMvc.perform(as("acme", get("/api/v1/access-log")))
                .andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(0));
        mockMvc.perform(get("/api/v1/access-log")).andExpect(status().isBadRequest());
    }

    @Test
    void pagesDoNotLoseEntriesOfTheSameInstant() throws Exception {
        Instant at = Instant.parse("2026-09-02T10:00:00Z");
        for (int i = 0; i < 5; i++) {
            insert("access_log", "entry_id", UUID.randomUUID(), "customer_id", "acme", "at", at, "last_at", at,
                    "actor", "u-1", "actor_name", "ada@acme.example", "operator", false, "action", "RULE_CHANGED", "target", "rule " + i);
        }
        Set<String> seen = new HashSet<>();
        String last = null;
        for (int page = 0; page < 3; page++) {
            MockHttpServletRequestBuilder request = as("acme", get("/api/v1/access-log")).param("limit", "2");
            String body = mockMvc.perform(last == null ? request : request.param("olderThan", last))
                    .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
            for (var entry : AuditJson.mapper().readTree(body)) {
                seen.add(entry.get("target").asString());
                last = entry.get("entryId").asString();
            }
        }
        assertThat(seen).hasSize(5);
        mockMvc.perform(as("acme", get("/api/v1/access-log")).param("olderThan", "not-a-uuid")).andExpect(status().isBadRequest());
    }

    @Test
    void onlyWhatDiffersIsADifference() {
        AlertRule rule = AlertRule.builder().ruleId("r").customerId("acme").name("A").notificationChannels(List.of("slack")).build();
        AlertRule louder = AlertRule.builder().ruleId("r").customerId("acme").name("A")
                .notificationChannels(List.of("slack", "email")).build();

        assertThat(AlertRuleRepository.difference(rule, rule)).isEmpty();
        assertThat(AlertRuleRepository.difference(rule, louder)).containsOnlyKeys("notificationChannels")
                .containsEntry("notificationChannels", List.of(List.of("slack"), List.of("slack", "email")));
        assertThat(AlertRuleRepository.difference(null, rule)).containsOnlyKeys("name", "enabled", "notificationChannels");
    }
}

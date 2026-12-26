package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** The event explorer: from the query string to the rows and back. */
class AuditLogControllerTest extends DatabaseTest {

    private static final Instant AT = Instant.parse("2026-09-02T10:00:00Z");

    @BeforeEach
    void events() {
        event("evt-1", "acme", AT, "user_id", "boris", "session_id", "s-1", "resource", "login", "action", "LOGIN_FAILURE",
                "evidence_key", "customer_id=acme/login.jsonl", "evidence_sha256", "a".repeat(64),
                "risk_level", "MEDIUM", "controls", "SOC2:CC6.1", "ip_address", "203.0.113.7", "tags", Map.of("risk.reason", "failed-login"));
        event("evt-2", "acme", AT.minusSeconds(60), "event_type", "DATA_EXPORT", "user_id", "dana", "resource", "customers_table",
                "action", "EXPORT", "risk_level", "CRITICAL", "anomalous", true);
        event("evt-3", "acme", AT.minusSeconds(120), "user_id", "dana", "resource", "login", "action", "LOGIN_SUCCESS", "risk_level", "LOW");
        event("evt-other", "other-co", AT, "user_id", "dana", "resource", "customers_table", "risk_level", "CRITICAL");
    }

    /** @param params name, value, name, value */
    private ResultActions list(String... params) throws Exception {
        MockHttpServletRequestBuilder request = as("acme", get("/api/v1/audit-logs"));
        for (int i = 0; i < params.length; i += 2) {
            request.param(params[i], params[i + 1]);
        }
        return mockMvc.perform(request);
    }

    private void expect(List<String> eventIds, String... params) throws Exception {
        list(params).andExpect(status().isOk()).andExpect(jsonPath("$[*].eventId").value(equalTo(eventIds)));
    }

    @Test
    void aRowHasWhatAListShows() throws Exception {
        list("limit", "1").andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(content().json("""
                        [{"eventId":"evt-1","userId":"boris","sessionId":"s-1","occurredAt":"2026-09-02T10:00:00Z",
                          "eventType":"AUTH_EVENT","resource":"login","action":"LOGIN_FAILURE","riskLevel":"MEDIUM",
                          "anomalous":false,"controls":"SOC2:CC6.1"}]"""));
    }

    @Test
    void filtersCombineAndDoNotCareAboutCaseOrSpaces() throws Exception {
        expect(List.of("evt-1", "evt-2", "evt-3"), "q", "   ");
        expect(List.of("evt-2"), "type", "data_export", "riskLevel", "critical", "userId", " dana ", "anomalous", "true",
                "q", "  CUSTOMERS ", "from", "2026-09-01T00:00:00Z", "to", "2026-09-03T00:00:00Z");
        expect(List.of("evt-1", "evt-3"), "type", "AUTH_EVENT", "from", "2026-09-01T00:00:00Z");
        expect(List.of(), "userId", "dana", "riskLevel", "HIGH");
    }

    @Test
    void theNextPageStartsAfterTheLastRow() throws Exception {
        expect(List.of("evt-1", "evt-2"), "limit", "2");
        expect(List.of("evt-3"), "limit", "2", "olderThan", "evt-2");
        expect(List.of("evt-3"), "limit", "2", "olderThan", "evt-1", "riskLevel", "LOW");
        expect(List.of(), "olderThan", "evt-other");
    }

    /** A text search cannot use an index, so without a start it reaches back ninety days, not forever. */
    @Test
    void aSearchWithoutAStartReachesBackNinetyDays() throws Exception {
        event("recent", "acme", Instant.now().minus(Duration.ofDays(89)), "resource", "needle");
        event("ancient", "acme", Instant.now().minus(Duration.ofDays(91)), "resource", "needle");

        expect(List.of("recent"), "q", "needle");
        expect(List.of("recent", "ancient"), "q", "needle", "from", "2020-01-01T00:00:00Z");
        expect(List.of("ancient"), "q", "needle", "to", Instant.now().minus(Duration.ofDays(90)).toString());
    }

    @Test
    void whatCannotBeAskedIsA400ThatSaysWhy() throws Exception {
        list("type", "LOGIN").andExpect(status().isBadRequest()).andExpect(jsonPath("$.message").value(containsString("AUTH_EVENT")));
        list("riskLevel", "SEVERE").andExpect(status().isBadRequest()).andExpect(jsonPath("$.message").value(containsString("CRITICAL")));
        list("q", "x".repeat(101)).andExpect(status().isBadRequest());
        list("limit", "0").andExpect(status().isBadRequest());
        list("limit", "1001").andExpect(status().isBadRequest());
        list("from", "yesterday").andExpect(status().isBadRequest()).andExpect(jsonPath("$.message").value(containsString("ISO-8601")));
        list("from", "2026-09-02T00:00:00Z", "to", "2026-09-01T00:00:00Z")
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.message").value("from must be before to"));
    }

    /** Postgres cannot hold a NUL character. That is the caller's mistake, not a failure of ours. */
    @Test
    void aCharacterTheDatabaseRefusesIsA400() throws Exception {
        for (String name : List.of("q", "userId", "olderThan")) {
            list(name, "a\0b").andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").value("bad_request"))
                    .andExpect(jsonPath("$.message").value(not(containsString("UTF8"))));
        }
    }

    @Test
    void oneEventHasItsContextAndTheAlertsItRaised() throws Exception {
        insert("alert_history", "alert_id", "al-1", "customer_id", "acme", "event_id", "evt-1", "triggered_at", AT,
                "evidence_key", "customer_id=acme/login.jsonl", "evidence_sha256", "a".repeat(64),
                "rule_name", "Failed login", "channels", "slack,email", "notified_channels", "slack", "delivery", "PARTIAL");
        insert("alert_history", "alert_id", "al-x", "customer_id", "other-co", "event_id", "evt-1", "triggered_at", AT);

        mockMvc.perform(as("acme", get("/api/v1/audit-logs/evt-1")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.event.action").value("LOGIN_FAILURE"))
                .andExpect(jsonPath("$.context.ipAddress").value("203.0.113.7"))
                .andExpect(jsonPath("$.context.tags['risk.reason']").value("failed-login"))
                .andExpect(jsonPath("$.alerts.length()").value(1))
                .andExpect(jsonPath("$.alerts[0].ruleName").value("Failed login"));
    }

    @Test
    void eventSourceComesFromThisCustomersRecordOrIsNullForLegacyEvidence() throws Exception {
        event("shared", "acme", AT, "source_id", "acme-payroll");
        event("shared", "other-co", AT, "source_id", "other-billing");
        mockMvc.perform(as("acme", get("/api/v1/audit-logs/shared")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.context.sourceId").value("acme-payroll"))
                .andExpect(content().string(not(containsString("other-billing"))));
        mockMvc.perform(as("other-co", get("/api/v1/audit-logs/shared")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.context.sourceId").value("other-billing"));
        mockMvc.perform(as("acme", get("/api/v1/audit-logs/evt-1")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.context.sourceId").value(nullValue()));
    }

    @Test
    void anotherCustomersEventDoesNotExist() throws Exception {
        for (String id : List.of("evt-other", "never-was")) {
            mockMvc.perform(as("acme", get("/api/v1/audit-logs/" + id)))
                    .andExpect(status().isNotFound())
                    .andExpect(content().json("{\"error\":\"not_found\",\"message\":\"no such event\"}"));
        }
        expect(List.of(), "userId", "dana", "resource", "customers_table", "to", "2026-09-02T09:00:00Z");
    }

    @Test
    void noCustomerIs400() throws Exception {
        mockMvc.perform(get("/api/v1/audit-logs")).andExpect(status().isBadRequest());
        mockMvc.perform(get("/api/v1/audit-logs/evt-1")).andExpect(status().isBadRequest());
    }
}

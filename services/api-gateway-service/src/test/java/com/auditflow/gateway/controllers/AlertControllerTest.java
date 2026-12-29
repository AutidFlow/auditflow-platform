package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class AlertControllerTest extends DatabaseTest {

    private static final Instant AT = Instant.parse("2026-09-02T10:00:00Z");
    private static final String KEY = "customer_id=acme/first.jsonl";
    private static final String SHA = "a".repeat(64);

    @BeforeEach
    void alerts() {
        event("evt-9", "acme", AT, "action", "LOGIN_FAILURE", "resource", "login", "risk_level", "MEDIUM",
                "ip_address", "203.0.113.7", "source_id", "acme-auth", "evidence_key", KEY, "evidence_sha256", SHA);
        event("evt-9", "other-co", AT, "source_id", "other-auth",
                "evidence_key", "customer_id=other-co/event.jsonl", "evidence_sha256", "b".repeat(64));
        insert("alert_rules", "rule_id", "r-1", "customer_id", "acme", "name", "Failed login");
        insert("alert_history", "alert_id", "a-1", "customer_id", "acme", "event_id", "evt-9", "triggered_at", AT.plusSeconds(5),
                "rule_id", "r-1", "rule_name", "Failed login", "channels", "slack,email", "notified_channels", "slack",
                "delivery", "PARTIAL", "delivered_at", AT.plusSeconds(6), "evidence_key", KEY, "evidence_sha256", SHA);
        insert("alert_history", "alert_id", "a-2", "customer_id", "acme", "event_id", "purged", "triggered_at", AT.minusSeconds(5),
                "rule_name", "A rule since deleted", "channels", "slack", "notified_channels", "slack", "delivery", "SENT");
        insert("alert_history", "alert_id", "a-other", "customer_id", "other-co", "event_id", "evt-9", "triggered_at", AT);
    }

    @Test
    void unverifiedAndReplacedEvidenceNeverLinksByEventIdAlone() throws Exception {
        insert("alert_history", "alert_id", "legacy", "customer_id", "acme", "event_id", "evt-9",
                "triggered_at", AT, "delivery", "SENT");
        mockMvc.perform(as("acme", get("/api/v1/alerts/legacy")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.alert.evidenceVerified").value(false))
                .andExpect(jsonPath("$.alert.evidenceKey").doesNotExist())
                .andExpect(jsonPath("$.alert.evidenceSha256").doesNotExist())
                .andExpect(jsonPath("$.alert.event").doesNotExist())
                .andExpect(jsonPath("$.context").doesNotExist());
        mockMvc.perform(as("acme", get("/api/v1/audit-logs/evt-9")))
                .andExpect(jsonPath("$.alerts[*].alertId").value(equalTo(List.of("a-1"))));

        for (String key : List.of(KEY, "customer_id=acme/other.jsonl")) {
            jdbc.update("DELETE FROM audit_events WHERE customer_id='acme'");
            event("evt-9", "acme", AT, "source_id", "replacement",
                    "evidence_key", key, "evidence_sha256", key.equals(KEY) ? "c".repeat(64) : SHA);
            mockMvc.perform(as("acme", get("/api/v1/alerts/a-1")))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.alert.evidenceVerified").value(true))
                    .andExpect(jsonPath("$.alert.evidenceKey").value(KEY))
                    .andExpect(jsonPath("$.alert.evidenceSha256").value(SHA))
                    .andExpect(jsonPath("$.alert.event").doesNotExist())
                    .andExpect(jsonPath("$.context").doesNotExist());
            mockMvc.perform(as("acme", get("/api/v1/audit-logs/evt-9")))
                    .andExpect(jsonPath("$.alerts.length()").value(0));
        }
    }

    @Test
    void anAlertComesWithItsRuleItsEventAndItsDelivery() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/alerts")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].alertId").value(equalTo(List.of("a-1", "a-2"))))
                .andExpect(jsonPath("$[0].ruleName").value("Failed login"))
                .andExpect(jsonPath("$[0].event.action").value("LOGIN_FAILURE"))
                .andExpect(jsonPath("$[0].evidenceVerified").value(true))
                .andExpect(jsonPath("$[0].evidenceKey").value(KEY))
                .andExpect(jsonPath("$[0].evidenceSha256").value(SHA))
                .andExpect(jsonPath("$[0].delivery").value("PARTIAL"))
                .andExpect(jsonPath("$[0].deliveredAt").value("2026-09-02T10:00:06Z"))
                .andExpect(jsonPath("$[1].ruleName").value("A rule since deleted"))
                .andExpect(jsonPath("$[1].event").doesNotExist());
    }

    @Test
    void theListCanBeNarrowedAndContinued() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/alerts")).param("delivery", "partial"))
                .andExpect(jsonPath("$[*].alertId").value(equalTo(List.of("a-1"))));
        mockMvc.perform(as("acme", get("/api/v1/alerts")).param("ruleId", "r-1").param("from", "2026-09-02T00:00:00Z"))
                .andExpect(jsonPath("$[*].alertId").value(equalTo(List.of("a-1"))));
        mockMvc.perform(as("acme", get("/api/v1/alerts")).param("to", AT.toString()))
                .andExpect(jsonPath("$[*].alertId").value(equalTo(List.of("a-2"))));
        mockMvc.perform(as("acme", get("/api/v1/alerts")).param("limit", "1").param("olderThan", "a-1"))
                .andExpect(jsonPath("$[*].alertId").value(equalTo(List.of("a-2"))));
    }

    @Test
    void whatCannotBeAskedIsA400() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/alerts")).param("from", AT.toString()).param("to", "2026-09-01T00:00:00Z"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(as("acme", get("/api/v1/alerts")).param("delivery", "LOST"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.message").value(containsString("SUPPRESSED")));
        mockMvc.perform(get("/api/v1/alerts")).andExpect(status().isBadRequest());
    }

    @Test
    void theDetailNamesTheChannelsThatNeverHeard() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/alerts/a-1")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.alert.event.eventId").value("evt-9"))
                .andExpect(jsonPath("$.context.ipAddress").value("203.0.113.7"))
                .andExpect(jsonPath("$.context.sourceId").value("acme-auth"))
                .andExpect(jsonPath("$.context.evidenceKey").value(KEY))
                .andExpect(jsonPath("$.context.evidenceSha256").value(SHA))
                .andExpect(jsonPath("$.configuredChannels").value(equalTo(List.of("slack", "email"))))
                .andExpect(jsonPath("$.notifiedChannels").value(equalTo(List.of("slack"))))
                .andExpect(jsonPath("$.undeliveredChannels").value(equalTo(List.of("email"))));
    }

    @Test
    void theDetailSurvivesAPurgedEventAndIsNobodyElses() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/alerts/a-2")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.alert.eventId").value("purged"))
                .andExpect(jsonPath("$.context").doesNotExist());
        mockMvc.perform(as("acme", get("/api/v1/alerts/a-other"))).andExpect(status().isNotFound());
        mockMvc.perform(as("other-co", get("/api/v1/alerts/a-1"))).andExpect(status().isNotFound());
    }
}

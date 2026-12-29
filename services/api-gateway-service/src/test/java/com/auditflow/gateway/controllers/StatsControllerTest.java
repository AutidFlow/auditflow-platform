package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** The dashboard's request; what the numbers mean is in RepositoriesIntegrationTest and EventCountsTest. */
class StatsControllerTest extends DatabaseTest {

    @Test
    void theDashboardForTheWindowAsked() throws Exception {
        event("e-1", "acme", Instant.parse("2026-09-02T10:00:00Z"), "user_id", "boris", "risk_level", "CRITICAL", "controls", "SOC2:CC6.1");
        event("e-2", "acme", Instant.parse("2026-08-31T10:00:00Z"), "user_id", "boris");
        event("e-other", "other-co", Instant.parse("2026-09-02T10:00:00Z"), "user_id", "x");
        insert("alert_history", "alert_id", "al-1", "customer_id", "acme", "event_id", "e-1",
                "triggered_at", Instant.parse("2026-09-02T10:00:01Z"), "delivery", "FAILED");

        mockMvc.perform(as("acme", get("/api/v1/stats")).param("from", "2026-09-01T00:00:00Z").param("to", "2026-09-03T00:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totals.events").value(1))
                .andExpect(jsonPath("$.totals.critical").value(1))
                .andExpect(jsonPath("$.totals.undelivered").value(1))
                .andExpect(jsonPath("$.previous.events").value(1))
                .andExpect(jsonPath("$.perDay[1].day").value("2026-09-02"))
                .andExpect(jsonPath("$.perDay[1].byRisk.CRITICAL").value(1))
                .andExpect(jsonPath("$.byControl['SOC2:CC6.1']").value(1))
                .andExpect(jsonPath("$.topUsers[0].name").value("boris"))
                .andExpect(jsonPath("$.byHourOfWeek[2][10]").value(1));
    }

    @Test
    void withoutAWindowItIsTheLastSevenDays() throws Exception {
        event("in", "acme", Instant.now().minus(Duration.ofDays(6)));
        event("out", "acme", Instant.now().minus(Duration.ofDays(8)));

        mockMvc.perform(as("acme", get("/api/v1/stats"))).andExpect(status().isOk())
                .andExpect(jsonPath("$.totals.events").value(1)).andExpect(jsonPath("$.previous.events").value(1));
    }

    @Test
    void invertedAndOverlongWindowsAre400() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/stats")).param("from", "2026-09-03T00:00:00Z").param("to", "2026-09-01T00:00:00Z"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("bad_request"));
        mockMvc.perform(as("acme", get("/api/v1/stats")).param("from", "2024-01-01T00:00:00Z").param("to", "2026-09-01T00:00:00Z"))
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.message").value(containsString("366 days")));
        mockMvc.perform(get("/api/v1/stats")).andExpect(status().isBadRequest());
    }
}

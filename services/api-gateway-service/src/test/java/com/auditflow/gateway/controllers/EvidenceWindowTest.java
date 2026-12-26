package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class EvidenceWindowTest extends DatabaseTest {

    @ParameterizedTest
    @ValueSource(ints = {1, 900})
    void theSameStoredMicrosecondCountsInSummariesDownloadsAndPreviews(int nanos) throws Exception {
        Instant midnight = Instant.parse("2026-09-01T00:00:00Z");
        event("outside-before", "acme", midnight.minusNanos(1000), "controls", "SOC2:CC6.1");
        event("outside-duplicate", "acme", midnight.minusNanos(1000), "controls", "SOC2:CC6.1");
        event("inside", "acme", midnight, "controls", "SOC2:CC6.1");
        event("outside-after", "acme", midnight.plusNanos(1000), "controls", "SOC2:CC6.1");
        String from = midnight.minusNanos(999).toString();
        String to = midnight.plusNanos(nanos).toString();
        mockMvc.perform(as("acme", "analyst", get("/api/v1/reports/soc2/summary"))
                        .param("from", from).param("to", to))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events").value(1));
        for (String format : List.of("csv", "text")) {
            String download = mockMvc.perform(as("acme", "analyst", get("/api/v1/reports/soc2"))
                            .param("from", from).param("to", to).param("format", format))
                    .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
            assertThat(download).contains("inside").doesNotContain("outside");
        }
        mockMvc.perform(as("acme", "analyst", post("/api/v1/alert-rules/dry-run"))
                        .param("from", from).param("to", to).contentType("application/json").content("{}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.scanned").value(1))
                .andExpect(jsonPath("$.matched").value(1))
                .andExpect(jsonPath("$.sample[0].eventId").value("inside"));
    }
}

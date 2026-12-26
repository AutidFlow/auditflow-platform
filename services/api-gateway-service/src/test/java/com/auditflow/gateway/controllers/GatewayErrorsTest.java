package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Whatever goes wrong, the answer has the one shape the console reads,
 * {@code {"error", "message", "fields"?}}, and says nothing about our
 * insides. The mapping itself is tested in common-lib.
 */
class GatewayErrorsTest extends DatabaseTest {

    @Test
    void anUnexpectedFailureIsAnOpaque500() throws Exception {
        jdbc.execute("ALTER TABLE alert_rules RENAME TO gone");
        try {
            mockMvc.perform(as("acme", get("/api/v1/alert-rules")))
                    .andExpect(status().isInternalServerError())
                    .andExpect(jsonPath("$.error").value("internal"))
                    .andExpect(jsonPath("$.message").value(not(containsString("alert_rules"))));
        } finally {
            jdbc.execute("ALTER TABLE gone RENAME TO alert_rules");
        }
    }

    @Test
    void unreadableJsonIsTheCallersMistake() throws Exception {
        for (String body : new String[]{"{not json", "{\"name\":\"x\",\"eventType\":\"TELEPATHY\"}", ""}) {
            mockMvc.perform(as("acme", "admin", post("/api/v1/alert-rules")).contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").value("bad_request"))
                    .andExpect(jsonPath("$.message").value(containsString("could not be read")));
        }
    }

    /** What was sent is never repeated in the answer; what exists is listed. */
    @Test
    void whatWasSentIsNotEchoed() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/reports/{framework}/summary", "<img src=x onerror=alert(1)>")))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message").value(containsString("SOC2")))
                .andExpect(content().string(not(containsString("img"))));
        mockMvc.perform(as("acme", get("/api/v1/audit-logs")).param("limit", "<img>"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(containsString("'limit'")))
                .andExpect(content().string(not(containsString("img"))));
    }

    /** Refusals from Spring itself keep their status and get the shape. */
    @Test
    void refusalsFromSpringKeepTheirStatus() throws Exception {
        mockMvc.perform(as("acme", "admin", post("/api/v1/alert-rules")).contentType(MediaType.TEXT_PLAIN).content("name=x"))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.error").value("unsupported_media_type"));
        mockMvc.perform(as("acme", post("/api/v1/reports/soc2")))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(jsonPath("$.error").value("method_not_allowed"));
        mockMvc.perform(as("acme", get("/api/v1/alert-rules")).accept(MediaType.IMAGE_PNG)).andExpect(status().isNotAcceptable());
        mockMvc.perform(as("acme", get("/api/v1/nothing"))).andExpect(status().isNotFound()).andExpect(jsonPath("$.error").value("not_found"));
    }
}

package com.auditflow.gateway.security;

import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.controllers.RequestScope;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Instant;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ActiveProfiles(profiles = "guest", inheritProfiles = false)
class GuestAuthenticationTest extends DatabaseTest {

    @DynamicPropertySource
    static void guestLogin(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.username", () -> "guest_viewer");
    }

    private static final String VIEW = "X-Demo-View";
    private static final String CUSTOMER = "helios-payments";
    private static final String RULES = "/api/v1/alert-rules";
    private static final String DRAFT = "{\"conditionExpression\":\"action == 'LOGIN_FAILURE'\"}";

    @Test
    void healthIsPublicButTheApiRequiresOneExactView() throws Exception {
        mockMvc.perform(get("/actuator/health/readiness")).andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/me")).andExpect(status().isUnauthorized());
        for (var request : List.of(get("/api/v1/audit-logs"),
                get("/api/v1/me").header(VIEW, ""),
                get("/api/v1/me").header(VIEW, "admin"),
                get("/api/v1/me").header(VIEW, "ANALYST"),
                get("/api/v1/me").header(VIEW, " auditor "),
                get("/api/v1/me").header(VIEW, "analyst,auditor"),
                get("/api/v1/me").header(VIEW, "analyst", "auditor"),
                get("/api/v1/me").header(VIEW, "analyst", "analyst"))) {
            mockMvc.perform(as("other-co", "admin,operator", request))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.error").value("unauthenticated"));
        }
    }

    @Test
    void devHeadersCannotChangeTheGuestIdentityOrPermissions() throws Exception {
        mockMvc.perform(as("other-co", "admin,operator", get("/api/v1/me")).header(VIEW, "analyst"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value(CUSTOMER))
                .andExpect(jsonPath("$.roles").value(contains("USER", "ANALYST")))
                .andExpect(jsonPath("$.permissions").value(containsInAnyOrder("PREVIEW_RULES", "EXPORT_REPORTS")));
        mockMvc.perform(as("other-co", "admin,operator", get("/api/v1/me")).header(VIEW, "auditor"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value(CUSTOMER))
                .andExpect(jsonPath("$.roles").value(contains("USER", "AUDITOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())));
    }

    @ParameterizedTest
    @ValueSource(strings = {"analyst", "auditor"})
    void guestsCanOnlyReadTheDemoCustomersEvents(String view) throws Exception {
        Instant at = Instant.now().minusSeconds(60);
        event("demo-login", CUSTOMER, at);
        event("other-login", "other-co", at);

        mockMvc.perform(as("other-co", "admin,operator", get("/api/v1/audit-logs")).header(VIEW, view))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].eventId").value(contains("demo-login")));
        mockMvc.perform(get("/api/v1/audit-logs/other-login").header(VIEW, view)).andExpect(status().isNotFound());
        mockMvc.perform(as(CUSTOMER, "operator", get("/api/v1/operator/customers")).header(VIEW, view))
                .andExpect(status().isForbidden());
        mockMvc.perform(as(CUSTOMER, "operator", get("/api/v1/audit-logs")).header(VIEW, view)
                        .header(RequestScope.ACTING_HEADER, "other-co").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isForbidden());
    }

    @ParameterizedTest
    @ValueSource(strings = {"analyst", "auditor"})
    void guestsCannotManageRules(String view) throws Exception {
        insert("alert_rules", "rule_id", "r-1", "customer_id", CUSTOMER, "name", "Failed login");
        String body = "{\"name\":\"New rule\"}";
        for (var request : List.of(post(RULES).contentType(APPLICATION_JSON).content(body),
                put(RULES + "/r-1").contentType(APPLICATION_JSON).content(body), delete(RULES + "/r-1"))) {
            mockMvc.perform(as(CUSTOMER, "admin,operator", request).header(VIEW, view)).andExpect(status().isForbidden());
        }
        mockMvc.perform(get(RULES).header(VIEW, view)).andExpect(status().isOk())
                .andExpect(jsonPath("$[*].name").value(contains("Failed login")));
    }

    @Test
    void analystsCanPreviewAndExportOnlyTheDemoCustomersEvidence() throws Exception {
        Instant at = Instant.now().minusSeconds(60);
        for (String customer : List.of(CUSTOMER, "other-co")) {
            event(customer + "-login", customer, at, "action", "LOGIN_FAILURE", "controls", "SOC2:CC6.1");
        }
        mockMvc.perform(post(RULES + "/validate").header(VIEW, "analyst").contentType(APPLICATION_JSON).content(DRAFT))
                .andExpect(status().isOk()).andExpect(jsonPath("$.valid").value(true));
        mockMvc.perform(post(RULES + "/dry-run").header(VIEW, "analyst").contentType(APPLICATION_JSON).content(DRAFT))
                .andExpect(status().isOk()).andExpect(jsonPath("$.sample[*].eventId").value(contains(CUSTOMER + "-login")));
        mockMvc.perform(get("/api/v1/reports/soc2").header(VIEW, "analyst"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString(CUSTOMER + "-login")))
                .andExpect(content().string(not(containsString("other-co-login"))));
    }

    @Test
    void auditorsCannotPreviewOrExport() throws Exception {
        for (var request : List.of(post(RULES + "/validate").contentType(APPLICATION_JSON).content(DRAFT),
                post(RULES + "/dry-run").contentType(APPLICATION_JSON).content(DRAFT), get("/api/v1/reports/soc2"))) {
            mockMvc.perform(request.header(VIEW, "auditor")).andExpect(status().isForbidden());
        }
    }
}

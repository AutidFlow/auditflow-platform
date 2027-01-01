package com.auditflow.gateway.security;

import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.controllers.RequestScope;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

import java.net.URI;
import java.time.Instant;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Explicit local fixtures only. */
class AuthDisabledTest extends DatabaseTest {

    @Test
    void requestsWithoutTokensAreAccepted() throws Exception {
        mockMvc.perform(get("/api/v1/audit-logs").header("X-Customer-Id", "dev")).andExpect(status().isOk());
    }

    @Test
    void customerComesFromTheDevHeader() throws Exception {
        insert("customers", "customer_id", "local-dev", "name", "Local Dev Co");
        mockMvc.perform(get("/api/v1/me").header(CurrentCustomer.DEV_HEADER, "local-dev"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value("local-dev"))
                .andExpect(jsonPath("$.customerName").value("Local Dev Co"))
                .andExpect(jsonPath("$.roles").value(contains("USER", "AUDITOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())))
                .andExpect(jsonPath("$.subject").doesNotExist());
    }

    @Test
    void customerRolesAreCaseInsensitiveAndSeparateFromOperatorAccess() throws Exception {
        mockMvc.perform(as("acme", "Admin", get("/api/v1/me")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.roles").value(contains("USER", "ADMIN")))
                .andExpect(jsonPath("$.permissions").value(containsInAnyOrder("PREVIEW_RULES", "EXPORT_REPORTS", "MANAGE_RULES")));
        mockMvc.perform(as("acme", "Admin", get("/api/v1/operator/customers"))).andExpect(status().isForbidden());
        mockMvc.perform(as("acme", " Operator , aNaLYst ", get("/api/v1/me")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.roles").value(contains("USER", "ANALYST", "OPERATOR")))
                .andExpect(jsonPath("$.permissions").value(containsInAnyOrder("PREVIEW_RULES", "EXPORT_REPORTS")));
        for (String roles : List.of("Auditor", "unknown", "customer-admins", "admin,analyst", "auditor,admin")) {
            mockMvc.perform(as("acme", roles, get("/api/v1/me")))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.roles").value(contains("USER", "AUDITOR")))
                    .andExpect(jsonPath("$.permissions").value(equalTo(List.of())));
        }
        mockMvc.perform(as("acme", "admin", get("/api/v1/me")).header(Roles.DEV_ROLES_HEADER, "analyst,operator"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.roles").value(contains("USER", "AUDITOR", "OPERATOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())));
    }

    @Test
    void theDefaultRoleCanReadButCannotPreviewOrExport() throws Exception {
        mockMvc.perform(as("acme", get("/api/v1/reports/soc2/summary"))).andExpect(status().isOk());
        for (var request : List.of(get("/api/v1/reports/soc2"),
                post("/api/v1/alert-rules/dry-run").contentType(MediaType.APPLICATION_JSON).content("{}"),
                post("/api/v1/alert-rules/validate").contentType(MediaType.APPLICATION_JSON).content("{}"),
                post("/api/v1/alert-rules").contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"New\"}"))) {
            mockMvc.perform(as("acme", request))
                    .andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.error").value("forbidden"));
        }
        mockMvc.perform(as("acme", "analyst", delete("/api/v1/alert-rules/absent")))
                .andExpect(status().isForbidden()).andExpect(jsonPath("$.error").value("forbidden"));
    }

    @Test
    void noCustomerHeaderIsA400WithTheSharedErrorShape() throws Exception {
        mockMvc.perform(get("/api/v1/me"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("bad_request"))
                .andExpect(jsonPath("$.message").value(containsString("X-Customer-Id")));
    }

    @Test
    void theDevRolesHeaderGrantsTheOperatorRole() throws Exception {
        mockMvc.perform(get("/api/v1/me").header(CurrentCustomer.DEV_HEADER, "platform")
                        .header(Roles.DEV_ROLES_HEADER, "Operator"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.roles").value(contains("USER", "AUDITOR", "OPERATOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())));
        mockMvc.perform(get("/api/v1/operator/customers").header(CurrentCustomer.DEV_HEADER, "platform")
                        .header(Roles.DEV_ROLES_HEADER, "operator"))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/operator/customers").header(CurrentCustomer.DEV_HEADER, "platform"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("forbidden"));
        mockMvc.perform(get("/api/v1/operator/customers"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error").value("unauthenticated"));
    }

    @Test
    void anOperatorActsAsAnotherCustomerThroughTheActingHeader() throws Exception {
        insert("customers", "customer_id", "acme", "name", "Acme Corp");
        event("evt-1", "acme", Instant.now());
        mockMvc.perform(get("/api/v1/me").header(CurrentCustomer.DEV_HEADER, "platform")
                        .header(Roles.DEV_ROLES_HEADER, "admin,operator")
                        .header(RequestScope.ACTING_HEADER, "acme").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value("platform"))
                .andExpect(jsonPath("$.roles").value(contains("USER", "ADMIN", "OPERATOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())))
                .andExpect(jsonPath("$.actingAs").value("acme"))
                .andExpect(jsonPath("$.actingAsName").value("Acme Corp"));
        // the queries run as the acting customer
        mockMvc.perform(get("/api/v1/audit-logs").header(CurrentCustomer.DEV_HEADER, "platform")
                        .header(Roles.DEV_ROLES_HEADER, "operator")
                        .header(RequestScope.ACTING_HEADER, "acme").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].eventId").value("evt-1"));

        mockMvc.perform(get("/api/v1/audit-logs").header(CurrentCustomer.DEV_HEADER, "other-co")
                        .header(RequestScope.ACTING_HEADER, "acme"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("forbidden"));
    }

    @Test
    void percentEncodedApiPrefixIsStillTheApiInOpenMode() throws Exception {
        URI operator = URI.create("/%61pi/v1/operator/customers");
        mockMvc.perform(get(operator))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.message").value(containsString("X-Customer-Id")));
        mockMvc.perform(get(operator).header(CurrentCustomer.DEV_HEADER, "acme"))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/api").header(CurrentCustomer.DEV_HEADER, "acme"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("not_found"));
        // an encoded prefix is throttled like the plain one: the limiter sets its header
        mockMvc.perform(get(URI.create("/%61pi/v1/me")).header(CurrentCustomer.DEV_HEADER, "acme"))
                .andExpect(status().isOk())
                .andExpect(header().exists("X-RateLimit-Remaining"));
    }

    @Test
    void actingAsIsReadOnlyInOpenModeToo() throws Exception {
        insert("alert_rules", "rule_id", "r-1", "customer_id", "acme", "name", "Failed login");
        mockMvc.perform(delete("/api/v1/alert-rules/r-1").header(CurrentCustomer.DEV_HEADER, "platform")
                        .header(Roles.DEV_ROLES_HEADER, "admin,operator")
                        .header(RequestScope.ACTING_HEADER, "acme").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.message").value(containsString("read-only")));
        mockMvc.perform(as("platform", "admin,operator", get("/api/v1/reports/soc2"))
                        .header(RequestScope.ACTING_HEADER, "acme").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isForbidden()).andExpect(header().doesNotExist("Content-Disposition"));
        mockMvc.perform(get("/api/v1/alert-rules/r-1").header(CurrentCustomer.DEV_HEADER, "acme")).andExpect(status().isOk());
    }

    /** The header ends up in queries, logs and file names, so it has to look like a customer id here too. */
    @Test
    void aCustomerIdThatCannotBeOneIsRefused() throws Exception {
        for (String id : new String[]{"a/b", "x' OR '1'='1", "a".repeat(65)}) {
            mockMvc.perform(get("/api/v1/me").header(CurrentCustomer.DEV_HEADER, id))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").value("bad_request"));
        }
    }

    @Test
    void cspAllowsOnlyOurOriginWhenAuthIsOff() throws Exception {
        mockMvc.perform(get("/index.html"))
                .andExpect(header().string("Content-Security-Policy", containsString("connect-src 'self';")));
    }

    @Test
    void consoleIsServedAndConfigSaysAuthIsOff() throws Exception {
        mockMvc.perform(get("/")).andExpect(status().isOk());
        mockMvc.perform(get("/rules/r-1")).andExpect(status().isOk())
                .andExpect(content().string(containsString("test shell")));
        mockMvc.perform(get("/config.json"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.authEnabled").value(false))
                .andExpect(jsonPath("$.issuerUri").doesNotExist());
        mockMvc.perform(get("/assets/nope.css")).andExpect(status().isNotFound());
        mockMvc.perform(get("/api/v1/nothing").header(CurrentCustomer.DEV_HEADER, "acme"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("not_found"));
        mockMvc.perform(get("/actuator/env")).andExpect(status().isUnauthorized());
        mockMvc.perform(post("/anything-else")).andExpect(status().isUnauthorized());
    }

    @Test
    void healthIsUpInOpenMode() throws Exception {
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
        mockMvc.perform(get("/actuator/health/liveness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }
}

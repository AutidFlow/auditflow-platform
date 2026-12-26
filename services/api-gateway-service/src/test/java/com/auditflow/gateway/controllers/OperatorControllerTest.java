package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.security.Roles;
import org.junit.jupiter.api.Test;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class OperatorControllerTest extends DatabaseTest {

    private static MockHttpServletRequestBuilder operator(String path) {
        return as("platform", get(path)).header(Roles.DEV_ROLES_HEADER, "operator");
    }

    @Test
    void operatorsSeeEveryCustomer() throws Exception {
        insert("customers", "customer_id", "acme", "name", "Acme Corp");
        event("e-1", "acme", Instant.now().minus(Duration.ofDays(2)));
        event("e-2", "acme", Instant.now().minus(Duration.ofDays(3)));
        event("e-3", "unregistered", Instant.now().minus(Duration.ofDays(2)));

        mockMvc.perform(operator("/api/v1/operator/customers"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].customerId").value(equalTo(List.of("acme", "unregistered"))))
                .andExpect(jsonPath("$[0].name").value("Acme Corp"))
                .andExpect(jsonPath("$[0].events7d").value(2))
                .andExpect(jsonPath("$[1].name").doesNotExist());
        mockMvc.perform(operator("/api/v1/operator/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totals.customers").value(2))
                .andExpect(jsonPath("$.totals.events").value(3));
        mockMvc.perform(operator("/api/v1/operator/stats").param("from", "2026-09-01T00:00:00Z").param("to", "2026-09-02T00:00:00Z"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.totals.events").value(0));
    }

    /** The gate travels with the code, not only with the URL it happens to be mounted on. */
    @Test
    void theControllerCarriesItsOwnRoleGate() {
        assertThat(OperatorController.class.getAnnotation(PreAuthorize.class).value()).isEqualTo("hasRole('OPERATOR')");
    }

    @Test
    void aPlainUserIs403AndAnonymousIs401() throws Exception {
        for (String path : List.of("/api/v1/operator/customers", "/api/v1/operator/stats")) {
            mockMvc.perform(as("acme", get(path))).andExpect(status().isForbidden()).andExpect(jsonPath("$.error").value("forbidden"));
            mockMvc.perform(get(path)).andExpect(status().isUnauthorized()).andExpect(jsonPath("$.error").value("unauthenticated"));
        }
    }
}

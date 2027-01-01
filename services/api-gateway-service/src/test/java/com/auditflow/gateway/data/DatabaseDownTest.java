package com.auditflow.gateway.data;

import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.controllers.RequestScope;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.http.MediaType;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Start with a verified login, then revoke only this pool's connectivity. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestPropertySource(properties = {"spring.datasource.username=outage", "spring.datasource.hikari.maximum-pool-size=3",
        "spring.datasource.hikari.minimum-idle=1", "audit.database.heavy-requests=1", "audit.database.look-ups=1",
        "spring.datasource.hikari.connection-timeout=250"})
class DatabaseDownTest extends DatabaseTest {

    @BeforeAll
    void loseDatabase() throws java.sql.SQLException {
        // NOLOGIN only blocks new connections. Fill the only idle slot before revoking
        // access so a connection already authenticating cannot race the eviction.
        assertThat(serviceJdbc.queryForObject("SELECT session_user", String.class)).isEqualTo("outage");
        jdbc.execute("ALTER ROLE outage NOLOGIN");
        serviceJdbc.getDataSource().unwrap(HikariDataSource.class).getHikariPoolMXBean().softEvictConnections();
        assertThatThrownBy(() -> serviceJdbc.queryForObject("SELECT 1", Integer.class))
                .isInstanceOf(CannotGetJdbcConnectionException.class);
    }

    @AfterAll
    void restoreDatabase() {
        jdbc.execute("ALTER ROLE outage LOGIN");
    }

    @Test
    void denialsDoNotDependOnTheDatabase() throws Exception {
        for (var request : new MockHttpServletRequestBuilder[]{
                get("/api/v1/reports/soc2"),
                post("/api/v1/alert-rules/dry-run").contentType(MediaType.APPLICATION_JSON).content("{}"),
                post("/api/v1/alert-rules").header("X-Roles", "analyst").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Failed login\"}"),
                get("/api/v1/reports/soc2").header("X-Roles", "admin,operator")
                        .header(RequestScope.ACTING_HEADER, "globex").header(RequestScope.REASON_HEADER, "ticket")}) {
            mockMvc.perform(request.header("X-Customer-Id", "acme"))
                    .andExpect(status().isForbidden())
                    .andExpect(header().doesNotExist("Content-Disposition"))
                    .andExpect(jsonPath("$.error").value("forbidden"));
        }
    }

    @Test
    void everyRequestSaysSoAndWhenToComeBack() throws Exception {
        for (MockHttpServletRequestBuilder request : new MockHttpServletRequestBuilder[]{
                get("/api/v1/stats"), get("/api/v1/audit-logs"), get("/api/v1/alerts/a-1"), get("/api/v1/access-log"),
                get("/api/v1/reports/soc2").header("X-Roles", "analyst"), get("/api/v1/reports/soc2/summary"),
                post("/api/v1/alert-rules/dry-run").header("X-Roles", "analyst").contentType(MediaType.APPLICATION_JSON).content("{}"),
                get("/api/v1/operator/customers").header("X-Roles", "operator")}) {
            mockMvc.perform(request.header("X-Customer-Id", "acme"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(header().string("Retry-After", "5"))
                    .andExpect(header().doesNotExist("Content-Disposition"))
                    .andExpect(jsonPath("$.error").value("unavailable"))
                    .andExpect(content().string(not(containsString("127.0.0.1"))))
                    .andExpect(content().string(not(containsString("Hikari"))));
        }
    }

    @Test
    void unrecordableSupportRequestsEndTheSession() throws Exception {
        mockMvc.perform(as("acme", "operator", get("/api/v1/audit-logs"))
                        .header(RequestScope.ACTING_HEADER, "globex").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "5"))
                .andExpect(header().doesNotExist("Content-Disposition"))
                .andExpect(jsonPath("$.error").value("authority_unavailable"))
                .andExpect(content().string(not(containsString("Hikari"))));
    }

    /** Being replaced would not bring the database back. */
    @Test
    void theInstanceIsStillAlive() throws Exception {
        mockMvc.perform(get("/actuator/health/liveness")).andExpect(status().isOk());
        mockMvc.perform(get("/alerts")).andExpect(status().isOk());
    }
}

package com.auditflow.gateway.controllers;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.rules.Condition;
import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.data.AlertRuleRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.ResultActions;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class AlertRuleControllerTest extends DatabaseTest {

    private static final String RULES = "/api/v1/alert-rules";

    private static final Map<String, Object> VALID = Map.of("name", " Failed login ", "eventType", "AUTH_EVENT", "riskThreshold", "MEDIUM",
            "conditionExpression", "action == 'LOGIN_FAILURE'", "notificationChannels", List.of("slack", "email", "slack"));

    private ResultActions create(Map<String, ?> rule) throws Exception {
        return mockMvc.perform(as("acme", "admin", post(RULES)).contentType(MediaType.APPLICATION_JSON)
                .content(AuditJson.mapper().writeValueAsString(rule)));
    }

    private void ruleOf(String customer, String id) {
        insert("alert_rules", "rule_id", id, "customer_id", customer, "name", "existing", "notification_channels", "slack");
    }

    @Test
    void aRuleIsStoredForTheCallerUnderAnIdOfOurs() throws Exception {
        String location = create(VALID).andExpect(status().isCreated())
                .andExpect(jsonPath("$.customerId").value("acme"))
                .andReturn().getResponse().getHeader("Location");

        assertThat(location).matches(RULES + "/[0-9a-f-]{36}");
        mockMvc.perform(as("acme", get(location))).andExpect(status().isOk())
                .andExpect(content().json("""
                        {"customerId":"acme","name":"Failed login","eventType":"AUTH_EVENT","riskThreshold":"MEDIUM","enabled":true,
                         "conditionExpression":"action == 'LOGIN_FAILURE'","notificationChannels":["slack","email"]}"""));
    }

    @Test
    void replacingKeepsTheIdAndTheOwner() throws Exception {
        ruleOf("acme", "r1");

        mockMvc.perform(as("acme", "admin", put(RULES + "/r1")).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ruleId\":\"r2\",\"customerId\":\"other-co\",\"name\":\"New name\",\"enabled\":false}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.ruleId").value("r1"));

        mockMvc.perform(as("acme", get(RULES)))
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].ruleId").value("r1"))
                .andExpect(jsonPath("$[0].name").value("New name"))
                .andExpect(jsonPath("$[0].enabled").value(false));
    }

    @Test
    void anotherCustomersRuleDoesNotExist() throws Exception {
        ruleOf("other-co", "r-other");

        for (String id : List.of("r-other", "never-was")) {
            mockMvc.perform(as("acme", get(RULES + "/" + id))).andExpect(status().isNotFound());
            mockMvc.perform(as("acme", "admin", delete(RULES + "/" + id))).andExpect(status().isNotFound());
            mockMvc.perform(as("acme", "admin", put(RULES + "/" + id)).contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"mine\"}"))
                    .andExpect(status().isNotFound())
                    .andExpect(content().json("{\"error\":\"not_found\",\"message\":\"no such rule\"}"));
        }
        mockMvc.perform(as("acme", get(RULES))).andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(0));
        mockMvc.perform(as("other-co", get(RULES + "/r-other"))).andExpect(jsonPath("$.name").value("existing"));
    }

    @Test
    void aDeletedRuleIsGone() throws Exception {
        ruleOf("acme", "r1");
        mockMvc.perform(as("acme", "admin", delete(RULES + "/r1"))).andExpect(status().isNoContent());
        mockMvc.perform(as("acme", get(RULES + "/r1"))).andExpect(status().isNotFound());
        mockMvc.perform(as("acme", "admin", delete(RULES + "/r1"))).andExpect(status().isNotFound());
    }

    /** A rule can have as many alerts as there are events. Deleting it must not touch them, not even wait for the one that is being sent. */
    @Test
    void deletingARuleLeavesItsAlertsAlone() throws Exception {
        ruleOf("acme", "r1");
        insert("alert_history", "alert_id", "a1", "customer_id", "acme", "event_id", "e1", "rule_id", "r1", "rule_name", "existing");
        try (var sender = jdbc.getDataSource().getConnection(); var statement = sender.createStatement()) {
            sender.setAutoCommit(false);
            statement.execute("SELECT FROM alert_history FOR UPDATE");
            mockMvc.perform(as("acme", "admin", delete(RULES + "/r1"))).andExpect(status().isNoContent());
            sender.rollback();
        }
        mockMvc.perform(as("acme", get("/api/v1/alerts"))).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].alertId").value("a1")).andExpect(jsonPath("$[0].ruleId").doesNotExist()).andExpect(jsonPath("$[0].ruleName").value("existing"));
    }

    /** One row nobody can read, from an older version or an edit by hand, must not hide the others. */
    @Test
    void anUnreadableRuleIsSkippedAndCanBeDeleted() throws Exception {
        ruleOf("acme", "r1");
        insert("alert_rules", "rule_id", "r-odd", "customer_id", "acme", "name", "odd", "event_type", "TELEPATHY");

        mockMvc.perform(as("acme", get(RULES))).andExpect(status().isOk()).andExpect(jsonPath("$[*].ruleId").value(equalTo(List.of("r1"))));
        mockMvc.perform(as("acme", "admin", delete(RULES + "/r-odd"))).andExpect(status().isNoContent());
    }

    /** The class that runs a condition is the one that accepts it. */
    @ParameterizedTest
    @ValueSource(strings = {"T(java.lang.Runtime).getRuntime() != null", "resource", "resource.repeat(200000000) != null",
            "resource matches '(a+)+$'", "new java.io.File('/') != null", "action ==", "nosuchfield == 1",
            "arrivalTimestamp", "!#root['arrivalTimestamp']", "anomalous && #this.arrivalTimestamp"})
    void aConditionThatCouldNotRunIsRefused(String condition) throws Exception {
        create(Map.of("name", "x", "conditionExpression", condition)).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").isString()).andExpect(jsonPath("$.fields").doesNotExist());
        mockMvc.perform(as("acme", "admin", post(RULES + "/dry-run")).contentType(MediaType.APPLICATION_JSON)
                .content(AuditJson.mapper().writeValueAsString(Map.of("conditionExpression", condition)))).andExpect(status().isBadRequest());
        // while someone is still typing it is an answer, not an error
        mockMvc.perform(as("acme", "admin", post(RULES + "/validate")).contentType(MediaType.APPLICATION_JSON)
                        .content(AuditJson.mapper().writeValueAsString(Map.of("conditionExpression", condition))))
                .andExpect(status().isOk()).andExpect(jsonPath("$.valid").value(false)).andExpect(jsonPath("$.error").isString());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM alert_rules", Integer.class)).isZero();
    }

    @Test
    void anAcceptableConditionValidates() throws Exception {
        for (String body : List.of("{}", "{\"conditionExpression\":\"anomalous && resource == 'x'\"}",
                "{\"conditionExpression\":\"sourceId.startsWith('mysql-')\"}")) {
            mockMvc.perform(as("acme", "analyst", post(RULES + "/validate")).contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.valid").value(true)).andExpect(jsonPath("$.error").doesNotExist());
        }
        mockMvc.perform(post(RULES + "/validate").contentType(MediaType.APPLICATION_JSON).content("{}")).andExpect(status().isBadRequest());
    }

    @Test
    void whatDoesNotFitIsNamed() throws Exception {
        create(Map.of("name", "  ")).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("validation")).andExpect(jsonPath("$.fields.name").isString());
        // a name becomes the subject of a mail
        create(Map.of("name", "x\r\nBcc: everyone@example.com")).andExpect(jsonPath("$.fields.name").value(containsString("line breaks")));
        create(Map.of("name", "x", "description", "y".repeat(1001))).andExpect(jsonPath("$.fields.description").isString());
        create(Map.of("name", "x", "conditionExpression", "a".repeat(Condition.MAX_LENGTH + 1)))
                .andExpect(jsonPath("$.fields.conditionExpression").isString());
        create(Map.of("name", "x", "notificationChannels", List.of("pager"))).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(containsString("[email, slack]")));
        mockMvc.perform(as("acme", "admin", post(RULES)).contentType(MediaType.APPLICATION_JSON)
                .content("{\"name\":\"x\",\"notificationChannels\":[\"slack\",null]}")).andExpect(status().isBadRequest());
        mockMvc.perform(get(RULES)).andExpect(status().isBadRequest());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM alert_rules", Integer.class)).isZero();
    }

    /** Alerting runs every rule of a customer for every event of theirs, so there is an end to them. */
    @Test
    void thereIsAMostACustomerCanHave() throws Exception {
        jdbc.update("INSERT INTO alert_rules (rule_id, customer_id, name) SELECT 'r-' || i, 'acme', 'rule ' || i FROM generate_series(1, ?) i",
                AlertRuleRepository.MAX_RULES);

        create(VALID).andExpect(status().isConflict()).andExpect(jsonPath("$.error").value("conflict"));
        mockMvc.perform(as("acme", "admin", delete(RULES + "/r-1"))).andExpect(status().isNoContent());
        create(VALID).andExpect(status().isCreated());
    }

    @Test
    void concurrentCreatesCanClaimTheLastSlotOnlyOnce() throws Exception {
        jdbc.update("INSERT INTO alert_rules (rule_id, customer_id, name) SELECT 'r-' || i, 'acme', 'rule ' || i FROM generate_series(1, ?) i",
                AlertRuleRepository.MAX_RULES - 1);
        int count = 6;
        var threads = Executors.newFixedThreadPool(count);
        var start = new CyclicBarrier(count);
        try {
            List<Future<Integer>> attempts = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                attempts.add(threads.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return create(VALID).andReturn().getResponse().getStatus();
                }));
            }
            List<Integer> statuses = new ArrayList<>();
            for (Future<Integer> attempt : attempts) {
                statuses.add(attempt.get(20, TimeUnit.SECONDS));
            }
            assertThat(statuses).containsOnly(201, 409).containsOnlyOnce(201);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM alert_rules", Integer.class)).isEqualTo(AlertRuleRepository.MAX_RULES);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM access_log", Integer.class)).isEqualTo(1);
        } finally {
            threads.shutdownNow();
        }
    }

    @Test
    void aDryRunAnswersForTheWindowAsked() throws Exception {
        Instant from = Instant.parse("2026-09-01T00:00:00Z");
        event("e-1", "acme", from, "action", "LOGIN_FAILURE", "risk_level", "HIGH");
        event("e-2", "acme", from.plusSeconds(1), "action", "LOGIN_SUCCESS", "risk_level", "HIGH");
        event("e-3", "acme", from.minusSeconds(1), "action", "LOGIN_FAILURE", "risk_level", "HIGH");
        event("e-other", "other-co", from, "action", "LOGIN_FAILURE", "risk_level", "HIGH");

        mockMvc.perform(as("acme", "analyst", post(RULES + "/dry-run")).contentType(MediaType.APPLICATION_JSON)
                        .param("from", from.toString()).param("to", "2026-09-08T00:00:00Z")
                        .content("{\"riskThreshold\":\"HIGH\",\"conditionExpression\":\"action == 'LOGIN_FAILURE'\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.scanned").value(2))
                .andExpect(jsonPath("$.matched").value(1))
                .andExpect(jsonPath("$.complete").value(true))
                .andExpect(jsonPath("$.sample[0].eventId").value("e-1"));
        mockMvc.perform(as("acme", "analyst", post(RULES + "/dry-run")).contentType(MediaType.APPLICATION_JSON).content("{}")
                .param("from", "2020-01-01T00:00:00Z")).andExpect(status().isBadRequest());
    }
}

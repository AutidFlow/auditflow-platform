package com.auditflow.gateway.security;

import com.auditflow.gateway.ApiGatewayServiceApplication;
import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.controllers.RequestScope;
import com.nimbusds.jwt.JWTClaimsSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.core.env.Environment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.http.MediaType;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.head;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Enforced mode, end to end through the real filter chain and the real
 * JWKS fetch: only a correctly signed, unexpired Cognito ID token for our
 * app client that names a customer gets through.
 */
@TestPropertySource(properties = "audit.auth.enabled=true")
@ActiveProfiles(profiles = "test", inheritProfiles = false)
class CognitoJwtAuthTest extends DatabaseTest {

    @DynamicPropertySource
    static void cognito(DynamicPropertyRegistry registry) {
        registry.add("audit.auth.issuer-uri", () -> TestJwks.ISSUER);
        registry.add("audit.auth.jwk-set-uri", () -> TestJwks.JWKS_URI);
        registry.add("audit.auth.client-id", () -> TestJwks.CLIENT_ID);
        registry.add("audit.auth.hosted-ui-domain", () -> HOSTED_UI);
    }

    static final String HOSTED_UI = "https://auditflow-test.auth.us-east-1.amazoncognito.com";
    private static final String RULES = "/api/v1/alert-rules";
    private static final String REPORT = "/api/v1/reports/soc2";

    @Autowired
    private Environment environment;

    @BeforeEach
    void auditorAtHome() {
        provision("acme", "AUDITOR", false);
    }

    /** Seed an assignment older than the test session. Changes during the session use the provisioning function. */
    private void provision(String customer, String role, boolean operator) {
        jdbc.update("DELETE FROM identity_grants WHERE subject = 'user-42'");
        jdbc.update("""
                INSERT INTO identity_grants
                    (issuer, subject, revision, customer_id, customer_role, platform_access, enabled, changed_at, activated_at)
                VALUES (?, 'user-42', 1, ?, ?, ?, true, now() - INTERVAL '1 hour', now() - INTERVAL '1 hour')
                """, TestJwks.ISSUER, customer, role, operator);
    }

    private static String bearer(Object groups) {
        return "Bearer " + TestJwks.sign(TestJwks.idTokenClaims("acme").claim("cognito:groups", groups).build());
    }

    @Test
    void validIdTokenIsAcceptedAndScopesTheCustomer() throws Exception {
        String token = TestJwks.sign(TestJwks.idTokenClaims("acme").build());

        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value("acme"))
                .andExpect(jsonPath("$.subject").value("user-42"))
                .andExpect(jsonPath("$.grantVersion").value("1"))
                .andExpect(jsonPath("$.roles").value(contains("USER", "AUDITOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())))
                .andExpect(jsonPath("$.actingAs").doesNotExist());
    }

    @Test
    void everyReplicaRejectsThePreviousSessionOnTheFirstRequestAfterCommit() throws Exception {
        Map<String, Object> properties = Map.of(
                "spring.datasource.url", environment.getRequiredProperty("spring.datasource.url"),
                "spring.datasource.username", environment.getRequiredProperty("spring.datasource.username"),
                "spring.datasource.password", environment.getRequiredProperty("spring.datasource.password"),
                "server.port", 0, "server.address", "127.0.0.1",
                "audit.auth.issuer-uri", TestJwks.ISSUER, "audit.auth.client-id", TestJwks.CLIENT_ID,
                "audit.auth.hosted-ui-domain", HOSTED_UI, "audit.auth.jwk-set-uri", TestJwks.JWKS_URI);
        // No explicit auth flag on the second gateway. Its secure default must work.
        try (var second = new SpringApplicationBuilder(ApiGatewayServiceApplication.class)
                .profiles("test").initializers(ctx -> ctx.getEnvironment().getPropertySources()
                        .addFirst(new MapPropertySource("replica", properties))).run()) {
            int other = second.getEnvironment().getRequiredProperty("local.server.port", Integer.class);
            var client = HttpClient.newHttpClient();
            provision("acme", "ADMIN", false);
            String admin = bearer(List.of("customer-admins"));
            String path = "/api/v1/me";
            verifyBoth(client, other, admin, path, 200, "initial", Instant.now());

            Instant changed = applyGrant(2, "AUDITOR", true);
            verifyBoth(client, other, admin, path, 403, "downgrade", changed);
            Instant downgraded = activateGrant(2);
            // Refresh may yield current groups and revision but still belongs to the original login.
            String refresh = "Bearer " + TestJwks.sign(TestJwks.idTokenClaims("acme")
                    .claim("custom:grant_version", "2").build());
            verifyBoth(client, other, refresh, path, 403, "refresh", downgraded);
            String auditor = freshLogin(2);
            verifyBoth(client, other, auditor, path, 200, "fresh-login", downgraded);
            verifyBoth(client, other, auditor, REPORT, 403, "export", changed);
            applyGrant(2, "AUDITOR", true); // The same snapshot must be idempotent.
            activateGrant(2);
            assertThatThrownBy(() -> applyGrant(2, "ADMIN", true)).isInstanceOf(DataAccessException.class);
            assertThatThrownBy(() -> applyGrant(1, "ADMIN", true)).isInstanceOf(DataAccessException.class);
            verifyBoth(client, other, auditor, path, 200, "replayed-update", changed);

            jdbc.execute("REVOKE EXECUTE ON FUNCTION identity_grant_matches FROM auditflow_gateway");
            try {
                verifyBoth(client, other, auditor, path, 503, "unavailable", Instant.now());
            } finally {
                jdbc.execute("GRANT EXECUTE ON FUNCTION identity_grant_matches TO auditflow_gateway");
            }
            verifyBoth(client, other, auditor, path, 200, "recovered", Instant.now());
            Instant removed = applyGrant(3, null, false);
            verifyBoth(client, other, auditor, path, 403, "removed", removed);
            assertThatThrownBy(() -> activateGrant(3)).isInstanceOf(DataAccessException.class);
            Instant restored = applyGrant(4, "AUDITOR", true);
            verifyBoth(client, other, auditor, path, 403, "restored-old", restored);
            activateGrant(4);
            String restoredLogin = freshLogin(4);
            verifyBoth(client, other, restoredLogin, path, 200, "restored-new", restored);

            // The login belongs to revision 4, even though revision 5 has
            // already been written inside the provisioning transaction.
            var provisioning = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
            long intervening = provisioning.execute(tx -> {
                writeGrant(5, "ADMIN", true);
                jdbc.execute("SELECT pg_sleep(1.1)");
                return jdbc.queryForObject("SELECT floor(extract(epoch FROM clock_timestamp()))::bigint", Long.class);
            });
            Instant elevated = Instant.now();
            verifyBoth(client, other, restoredLogin, path, 403, "elevation", elevated);
            verifyBoth(client, other, adminLogin(intervening), path, 403, "pending", elevated);
            assertThatThrownBy(() -> activateGrant(4)).isInstanceOf(DataAccessException.class);
            Instant activated = activateGrant(5);
            String renewed = adminLogin(intervening);
            System.out.printf("grant decision change=synthetic-issuer afterActivationMs=%d%n",
                    Duration.between(activated, Instant.now()).toMillis());
            verifyBoth(client, other, renewed, path, 403, "renewed", activated);
            verifyBoth(client, other, adminLogin(afterActivation()), path, 200, "new-admin", activated);
        }
    }

    @Test
    void activationRequiresAnIndependentCommitAndCannotBeCalledByTheGateway() {
        var provisioning = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        assertThatThrownBy(() -> provisioning.executeWithoutResult(tx -> {
            writeGrant(2, "ADMIN", true);
            activateGrant(2);
        })).isInstanceOf(DataAccessException.class).hasMessageContaining("Activation requires a committed current grant");
        applyGrant(2, "ADMIN", true);
        assertThatThrownBy(() -> serviceJdbc.execute("SELECT public.activate_identity_grant('issuer', 'user-42', 2)"))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("permission denied");
        activateGrant(2);
    }

    @Test
    void evenACurrentGrantRequiresAWritableAuthority() {
        var transaction = new TransactionTemplate(new DataSourceTransactionManager(serviceJdbc.getDataSource()));
        String sql = "SELECT public.identity_grant_matches(?, 'user-42', '1', 'acme', 'AUDITOR', false, ?)";
        long now = Instant.now().getEpochSecond();
        assertThat(serviceJdbc.queryForObject(sql, Boolean.class, TestJwks.ISSUER, now)).isTrue();
        assertThatThrownBy(() -> transaction.executeWithoutResult(tx -> {
            serviceJdbc.execute("SET TRANSACTION READ ONLY");
            serviceJdbc.queryForObject(sql, Boolean.class, TestJwks.ISSUER, now);
        })).isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("Membership checks require a primary");
        assertThat(serviceJdbc.queryForObject(sql, Boolean.class, TestJwks.ISSUER, now)).isTrue();
    }

    private String adminLogin(long authenticated) {
        return "Bearer " + TestJwks.sign(TestJwks.idTokenClaims("acme")
                .claim("cognito:groups", List.of("customer-admins"))
                .claim("custom:grant_version", "5").claim("auth_time", authenticated).build());
    }

    private Instant applyGrant(long revision, String role, boolean enabled) {
        writeGrant(revision, role, enabled);
        return Instant.now(); // JDBC autocommit has acknowledged the update.
    }

    private void writeGrant(long revision, String role, boolean enabled) {
        jdbc.queryForObject("SELECT public.apply_identity_grant(?, 'user-42', ?, 'acme', ?, false, ?)",
                (rows, index) -> true, TestJwks.ISSUER, revision, role, enabled);
    }

    private Instant activateGrant(long revision) {
        jdbc.queryForObject("SELECT public.activate_identity_grant(?, 'user-42', ?)",
                (rows, index) -> true, TestJwks.ISSUER, revision);
        return Instant.now();
    }

    private long afterActivation() throws InterruptedException {
        // Cognito's authentication time has second granularity. Never allow a login from the change second.
        long next = jdbc.queryForObject("""
                SELECT floor(extract(epoch FROM activated_at))::bigint + 1
                FROM identity_grants WHERE subject = 'user-42'
                """, Long.class);
        Thread.sleep(Math.max(0, next * 1000L - System.currentTimeMillis() + 10));
        return next;
    }

    private String freshLogin(int revision) throws InterruptedException {
        long next = afterActivation();
        return "Bearer " + TestJwks.sign(TestJwks.idTokenClaims("acme")
                .claim("custom:grant_version", String.valueOf(revision))
                .claim("auth_time", next).build());
    }

    private void verifyBoth(HttpClient client, int other, String token, String path, int status,
                            String change, Instant acknowledged) throws Exception {
        int replica = 0;
        for (int target : List.of(port, other)) {
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + target + path))
                    .timeout(Duration.ofSeconds(10)).header("Authorization", token).build();
            var response = client.send(request, HttpResponse.BodyHandlers.ofString());
            Instant decided = Instant.now();
            System.out.printf("grant decision change=%s ack=%d replica=%d result=%d decision=%d elapsedMs=%d%n",
                    change, acknowledged.toEpochMilli(), ++replica, response.statusCode(), decided.toEpochMilli(),
                    Duration.between(acknowledged, decided).toMillis());
            assertThat(response.statusCode()).isEqualTo(status);
            if (status == 200) {
                assertThat(response.body()).contains("user-42", "acme");
                if (change.equals("new-admin")) assertThat(response.body()).contains("MANAGE_RULES");
                if (change.equals("fresh-login")) assertThat(response.body()).doesNotContain("MANAGE_RULES");
            } else {
                assertThat(response.body()).doesNotContain("user-42", "acme", "identity_grants", "identity_grant_matches");
                assertThat(response.headers().firstValue("Content-Disposition")).isEmpty();
            }
        }
    }

    @Test
    void membersOfTheOperatorsGroupGetTheOperatorRole() throws Exception {
        provision("acme", null, true);
        insert("customers", "customer_id", "acme", "name", "Private name");
        String token = TestJwks.sign(TestJwks.idTokenClaims("acme")
                .claim("cognito:groups", List.of("operators")).build());

        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerName").doesNotExist())
                .andExpect(jsonPath("$.roles").value(contains("USER", "OPERATOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())));
        mockMvc.perform(get("/api/v1/operator/customers").header("Authorization", "Bearer " + token))
                .andExpect(status().isOk());
        for (String path : List.of("/api/v1/audit-logs", "/api/v1/alerts", "/api/v1/access-log",
                "/api/v1/stats", RULES, REPORT + "/summary", REPORT)) {
            forbidden(get(path).header("Authorization", "Bearer " + token));
        }
        forbidden(get(RULES).header("Authorization", "Bearer " + token).header(RequestScope.ACTING_HEADER, "acme"));
        mockMvc.perform(get(RULES).header("Authorization", "Bearer " + token)
                        .header(RequestScope.ACTING_HEADER, "another").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isOk());
    }

    @Test
    void failedSupportLoggingWithholdsAllRecordsAndMixedScopesCannotReadTheDirectory() throws Exception {
        provision("platform", null, true);
        String auth = "Bearer " + TestJwks.sign(TestJwks.idTokenClaims("platform")
                .claim("cognito:groups", List.of("operators")).build());
        insert("alert_rules", "rule_id", "r1", "customer_id", "acme", "name", "Protected rule", "enabled", true);
        for (String path : List.of("/api/v1/operator/stats", "/api/v1/operator/customers")) {
            forbidden(get(path).header("Authorization", auth).header(RequestScope.ACTING_HEADER, "acme")
                    .header(RequestScope.REASON_HEADER, "ticket"));
        }
        jdbc.execute("REVOKE EXECUTE ON FUNCTION record_support_view FROM auditflow_gateway");
        try {
            String response = mockMvc.perform(get(RULES).header("Authorization", auth)
                            .header(RequestScope.ACTING_HEADER, "acme").header(RequestScope.REASON_HEADER, "ticket"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.error").value("authority_unavailable"))
                    .andReturn().getResponse().getContentAsString();
            assertThat(response).doesNotContain("Protected rule", "acme", "ticket", "record_support_view");
            assertThat(jdbc.queryForObject("SELECT count(*) FROM access_log", Integer.class)).isZero();
        } finally {
            jdbc.execute("GRANT EXECUTE ON FUNCTION record_support_view TO auditflow_gateway");
        }
        mockMvc.perform(get(RULES).header("Authorization", auth)
                        .header(RequestScope.ACTING_HEADER, "acme").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isOk()).andExpect(jsonPath("$[0].name").value("Protected rule"));
        // The owner uses a separate connection, so a rolled-back receipt cannot pass.
        assertThat(jdbc.queryForObject("""
                SELECT sum(times) FROM access_log WHERE operator AND actor='user-42' AND customer_id='acme'
                AND action='VIEWED' AND reason='ticket' AND target='alert-rules'
                """, Long.class)).isOne();
    }

    @Test
    void signedClaimsMustMatchCurrentAuthorityAndRuntimeCannotRewriteIt() throws Exception {
        for (JWTClaimsSet claims : List.of(
                TestJwks.idTokenClaims("acme").claim("cognito:groups", null).build(),
                TestJwks.idTokenClaims("acme").claim("cognito:groups", List.of("operators")).build(),
                TestJwks.idTokenClaims("acme").claim("cognito:groups", List.of("customer-admins")).build(),
                TestJwks.idTokenClaims("elsewhere").build(),
                TestJwks.idTokenClaims("acme").subject("unknown").build(),
                TestJwks.idTokenClaims("acme").claim("custom:grant_version", "2").build())) {
            forbidden(get("/api/v1/me").header("Authorization", "Bearer " + TestJwks.sign(claims)));
        }
        assertThatThrownBy(() -> serviceJdbc.queryForList("SELECT * FROM identity_grants"))
                .isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> serviceJdbc.execute("UPDATE identity_grants SET platform_access = true"))
                .isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> serviceJdbc.execute("""
                SELECT public.apply_identity_grant('issuer', 'subject', 1, 'acme', 'ADMIN', true, true)
                """)).isInstanceOf(DataAccessException.class);
    }

    @Test
    void onlyExactGroupNamesInAStringListConferPrivileges() throws Exception {
        for (Object groups : List.of(List.of(), List.of("admins", "auditors", "admin", "analyst"),
                List.of("CUSTOMER-ADMINS", "customer-admins ", "Operators"), "operators", "customer-admins",
                List.of("operators", "customer-admins", 3), List.of("customer-admins", "customer-analysts"),
                List.of("customer-auditors", "customer-admins"), List.of("customer-auditors", "customer-auditors"))) {
            String auth = bearer(groups);
            forbidden(get("/api/v1/me").header("Authorization", auth));
            forbidden(get("/api/v1/audit-logs").header("Authorization", auth));
            mockMvc.perform(get("/api/v1/operator/customers").header("Authorization", auth))
                    .andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.error").value("forbidden"));
            mockMvc.perform(get(REPORT).header("Authorization", auth)).andExpect(status().isForbidden());
        }
    }

    @Test
    void conflictingCustomerGroupsDoNotRemoveIndependentOperatorAccess() throws Exception {
        provision("acme", "ANALYST", true);
        String auth = bearer(List.of("customer-analysts", "operators", "customer-auditors"));
        mockMvc.perform(get("/api/v1/me").header("Authorization", auth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.roles").value(contains("USER", "OPERATOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())));
        mockMvc.perform(get("/api/v1/operator/customers").header("Authorization", auth)).andExpect(status().isOk());
        forbidden(get(RULES).header("Authorization", auth));
    }

    @Test
    void anAnalystCanPreviewAndExportOnlyTheirOwnEvents() throws Exception {
        provision("acme", "ANALYST", false);
        String auth = bearer(List.of("unrelated", "customer-analysts"));
        Instant yesterday = Instant.now().minusSeconds(86400);
        event("own-event", "acme", yesterday, "controls", "SOC2:CC6.1");
        event("other-event", "globex", yesterday, "controls", "SOC2:CC6.1");
        mockMvc.perform(get("/api/v1/me").header("Authorization", auth))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.roles").value(contains("USER", "ANALYST")))
                .andExpect(jsonPath("$.permissions").value(containsInAnyOrder("PREVIEW_RULES", "EXPORT_REPORTS")));
        mockMvc.perform(post(RULES + "/validate").header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.valid").value(true));
        mockMvc.perform(post(RULES + "/dry-run").header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.sample[*].eventId").value(contains("own-event")));
        String csv = mockMvc.perform(get(REPORT).header("Authorization", auth).param("format", "csv")
                        .header(CurrentCustomer.DEV_HEADER, "globex").param("customerId", "globex"))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        assertThat(csv).contains("own-event").doesNotContain("other-event");
        assertThat(jdbc.queryForMap("SELECT customer_id, actor, action FROM access_log"))
                .isEqualTo(Map.of("customer_id", "acme", "actor", "user-42", "action", "REPORT_DOWNLOADED"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"customer-analysts", "customer-auditors"})
    void onlyAnAdminCanCreateEditToggleOrDeleteRules(String group) throws Exception {
        if ("customer-analysts".equals(group)) provision("acme", "ANALYST", false);
        String auth = bearer(List.of(group));
        insert("alert_rules", "rule_id", "r-1", "customer_id", "acme", "name", "Existing", "enabled", true);
        mockMvc.perform(get(RULES + "/r-1").header("Authorization", auth))
                .andExpect(status().isOk()).andExpect(jsonPath("$.name").value("Existing"));
        for (var request : ruleChanges()) {
            forbidden(request.header("Authorization", auth));
        }
        assertThat(jdbc.queryForMap("SELECT name, enabled FROM alert_rules")).isEqualTo(Map.of("name", "Existing", "enabled", true));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM access_log", Integer.class)).isZero();
    }

    @Test
    void auditorsCanReadSummariesButCannotPreviewOrDownload() throws Exception {
        String auth = bearer(List.of("customer-auditors"));
        mockMvc.perform(get(REPORT + "/summary").header("Authorization", auth))
                .andExpect(status().isOk()).andExpect(jsonPath("$.framework").value("SOC2"));
        for (var request : previewsAndExports()) {
            forbidden(request.header("Authorization", auth));
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM access_log", Integer.class)).isZero();
    }

    @Test
    void anOperatorsAdminRightsApplyOnlyAtHome() throws Exception {
        provision("acme", "ADMIN", true);
        String auth = bearer(List.of("customer-admins", "operators"));
        insert("alert_rules", "rule_id", "r-1", "customer_id", "globex", "name", "Existing", "enabled", true);
        event("other-event", "globex", Instant.now().minusSeconds(60), "controls", "SOC2:CC6.1");
        mockMvc.perform(get(REPORT + "/summary").header("Authorization", auth)
                        .header(RequestScope.ACTING_HEADER, "globex"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(get(REPORT + "/summary").header("Authorization", auth)
                        .header(RequestScope.ACTING_HEADER, "globex").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.events").value(1));
        for (var requests : List.of(ruleChanges(), previewsAndExports())) {
            for (var request : requests) {
                forbidden(request.header("Authorization", auth)
                        .header(RequestScope.ACTING_HEADER, "globex").header(RequestScope.REASON_HEADER, "ticket"));
            }
        }
        assertThat(jdbc.queryForMap("SELECT customer_id, name, enabled FROM alert_rules"))
                .isEqualTo(Map.of("customer_id", "globex", "name", "Existing", "enabled", true));
        assertThat(jdbc.queryForMap("SELECT customer_id, action, reason, target, times FROM access_log"))
                .isEqualTo(Map.of("customer_id", "globex", "action", "VIEWED", "reason", "ticket", "target", "reports/soc2/summary", "times", 1));

        mockMvc.perform(get("/api/v1/me").header("Authorization", auth))
                .andExpect(jsonPath("$.roles").value(contains("USER", "ADMIN", "OPERATOR")))
                .andExpect(jsonPath("$.permissions").value(containsInAnyOrder("PREVIEW_RULES", "EXPORT_REPORTS", "MANAGE_RULES")));
        mockMvc.perform(post(RULES + "/dry-run").header("Authorization", auth).contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.scanned").value(0));
        mockMvc.perform(get(REPORT).header("Authorization", auth)).andExpect(status().isOk());
        mockMvc.perform(post(RULES).header("Authorization", auth).contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"Home\"}"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.customerId").value("acme"));
    }

    @Test
    void aSignedHomeAdminCanEditDisableEnableAndDeleteWithCommittedHistory() throws Exception {
        provision("acme", "ADMIN", false);
        String auth = bearer(List.of("customer-admins"));
        insert("alert_rules", "rule_id", "foreign", "customer_id", "globex", "name", "Untouched", "enabled", true);
        String location = mockMvc.perform(post(RULES).header("Authorization", auth)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"Original\"}"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.enabled").value(true))
                .andReturn().getResponse().getHeader("Location");
        for (boolean enabled : new boolean[]{true, false, true}) {
            mockMvc.perform(put(location).header("Authorization", auth).contentType(MediaType.APPLICATION_JSON)
                            .content("{\"name\":\"Edited\",\"enabled\":" + enabled + "}"))
                    .andExpect(status().isOk());
            mockMvc.perform(get(location).header("Authorization", auth))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.name").value("Edited"))
                    .andExpect(jsonPath("$.enabled").value(enabled));
        }
        mockMvc.perform(delete(location).header("Authorization", auth)).andExpect(status().isNoContent());
        mockMvc.perform(get(location).header("Authorization", auth)).andExpect(status().isNotFound());
        assertThat(jdbc.queryForMap("SELECT customer_id, name, enabled FROM alert_rules"))
                .isEqualTo(Map.of("customer_id", "globex", "name", "Untouched", "enabled", true));
        mockMvc.perform(get("/api/v1/access-log").header("Authorization", auth))
                .andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(5))
                .andExpect(jsonPath("$[*].action").value(contains(
                        "RULE_DELETED", "RULE_CHANGED", "RULE_CHANGED", "RULE_CHANGED", "RULE_CREATED")))
                .andExpect(jsonPath("$[0].detail.name[0]").value("Edited"))
                .andExpect(jsonPath("$[1].detail.enabled").value(contains(false, true)))
                .andExpect(jsonPath("$[2].detail.enabled").value(contains(true, false)))
                .andExpect(jsonPath("$[3].detail.name").value(contains("Original", "Edited")))
                .andExpect(jsonPath("$[4].detail.name[1]").value("Original"));
        assertThat(jdbc.queryForList("SELECT DISTINCT customer_id, actor, operator FROM access_log"))
                .containsExactly(Map.of("customer_id", "acme", "actor", "user-42", "operator", false));
    }

    private static List<MockHttpServletRequestBuilder> ruleChanges() {
        return List.of(post(RULES).contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"New\"}"),
                put(RULES + "/r-1").contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"Changed\"}"),
                put(RULES + "/r-1").contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"Existing\",\"enabled\":false}"),
                delete(RULES + "/r-1"));
    }

    private static List<MockHttpServletRequestBuilder> previewsAndExports() {
        return List.of(post(RULES + "/validate").contentType(MediaType.APPLICATION_JSON).content("{}"),
                post(RULES + "/dry-run").contentType(MediaType.APPLICATION_JSON).content("{}"),
                get(REPORT), get(REPORT).param("format", "csv"), head(REPORT), head(REPORT).param("format", "csv"));
    }

    private void forbidden(MockHttpServletRequestBuilder request) throws Exception {
        var result = mockMvc.perform(request).andExpect(status().isForbidden())
                .andExpect(header().doesNotExist("Content-Disposition"));
        if (!"HEAD".equals(result.andReturn().getRequest().getMethod())) {
            result.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                    .andExpect(jsonPath("$.error").value("forbidden"))
                    .andExpect(jsonPath("$.message").isString());
        }
    }

    @Test
    void anOperatorMayActAsAnotherCustomerButAUserMayNot() throws Exception {
        provision("platform", "ADMIN", true);
        String operator = TestJwks.sign(TestJwks.idTokenClaims("platform").claim("email", "ada@platform.example")
                .claim("cognito:groups", List.of("operators", "customer-admins")).build());
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + operator)
                        .header(RequestScope.ACTING_HEADER, "acme").header(RequestScope.REASON_HEADER, "ticket"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value("platform"))
                .andExpect(jsonPath("$.roles").value(contains("USER", "ADMIN", "OPERATOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())))
                .andExpect(jsonPath("$.actingAs").value("acme"));
        assertThat(jdbc.queryForMap("SELECT customer_id, actor, actor_name, operator, target, reason FROM access_log"))
                .isEqualTo(Map.of("customer_id", "acme", "actor", "user-42", "actor_name", "ada@platform.example",
                        "operator", true, "target", "me", "reason", "ticket"));

        provision("other-co", "ADMIN", false);
        String user = TestJwks.sign(TestJwks.idTokenClaims("other-co").claim("cognito:groups", List.of("customer-admins")).build());
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + user)
                        .header(RequestScope.ACTING_HEADER, "acme"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("forbidden"));
    }

    /** The dev role header is read by a filter that only the open chain has. */
    @Test
    void devRoleHeaderIsIgnoredWhenAuthIsEnforced() throws Exception {
        String token = TestJwks.sign(TestJwks.idTokenClaims("acme").build());
        mockMvc.perform(as("other-co", "admin,operator", get("/api/v1/me")).header("Authorization", "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value("acme"))
                .andExpect(jsonPath("$.roles").value(contains("USER", "AUDITOR")))
                .andExpect(jsonPath("$.permissions").value(equalTo(List.of())));
        mockMvc.perform(as("other-co", "admin,operator", post(RULES)).header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"Failed login\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("forbidden"));
        mockMvc.perform(get("/api/v1/operator/customers").header("Authorization", "Bearer " + token)
                        .header(Roles.DEV_ROLES_HEADER, "operator"))
                .andExpect(status().isForbidden());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM alert_rules", Integer.class)).isZero();
    }

    @Test
    void duplicateBearerHeadersAreRejectedWithoutEchoingCredentials() throws Exception {
        String valid = bearer(List.of("customer-auditors"));
        mockMvc.perform(get("/api/v1/me").header("Authorization", valid, valid))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Bearer error=\"invalid_token\""))
                .andExpect(jsonPath("$.error").value("unauthenticated"));
    }

    @Test
    void missingTokenIs401WithTheSharedErrorShape() throws Exception {
        mockMvc.perform(get("/api/v1/audit-logs"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().exists("WWW-Authenticate"))
                .andExpect(jsonPath("$.error").value("unauthenticated"))
                .andExpect(jsonPath("$.message").isString());
    }

    @Test
    void devHeaderIsIgnoredWhenAuthIsEnforced() throws Exception {
        mockMvc.perform(get("/api/v1/me").header(CurrentCustomer.DEV_HEADER, "acme"))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(as("acme", "admin", post(RULES)).contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"x\"}"))
                .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.error").value("unauthenticated"));
        mockMvc.perform(as("acme", "analyst", get(REPORT))).andExpect(status().isUnauthorized());
    }

    @Test
    void expiredTokenIs401() throws Exception {
        JWTClaimsSet claims = TestJwks.idTokenClaims("acme")
                .expirationTime(Date.from(Instant.now().minusSeconds(600)))
                .build();
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + TestJwks.sign(claims)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void wrongIssuerIs401() throws Exception {
        JWTClaimsSet claims = TestJwks.idTokenClaims("acme")
                .issuer("https://cognito-idp.us-east-1.amazonaws.com/us-east-1_OTHERPOOL")
                .build();
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + TestJwks.sign(claims)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void tokenForAnotherAppClientIs401() throws Exception {
        JWTClaimsSet claims = TestJwks.idTokenClaims("acme").audience("some-other-client").build();
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + TestJwks.sign(claims)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void accessTokenIs401BecauseItCarriesNoCustomer() throws Exception {
        JWTClaimsSet claims = TestJwks.idTokenClaims("acme").claim("token_use", "access").build();
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + TestJwks.sign(claims)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void idTokenWithoutCustomerIs401() throws Exception {
        JWTClaimsSet claims = TestJwks.idTokenClaims("acme").claim("custom:customer_id", null).build();
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + TestJwks.sign(claims)))
                .andExpect(status().isUnauthorized());
    }

    /** Signed by the right pool, but not usable: such an id could never have been stored for a real customer. */
    @Test
    void idTokenWithAMalformedCustomerOrWithoutASubjectIs401() throws Exception {
        for (JWTClaimsSet claims : List.of(TestJwks.idTokenClaims("a/../b").build(), TestJwks.idTokenClaims(" ").build(),
                TestJwks.idTokenClaims("acme").claim("custom:customer_id", 42).build(),
                TestJwks.idTokenClaims("acme").claim("custom:customer_id", List.of("acme")).build(),
                TestJwks.idTokenClaims("acme").subject("first\nsecond").build(),
                TestJwks.idTokenClaims("acme").expirationTime(null).build(),
                TestJwks.idTokenClaims("acme").expirationTime(Date.from(Instant.now().minusSeconds(1))).build(),
                TestJwks.idTokenClaims("acme").claim("custom:grant_version", null).build(),
                TestJwks.idTokenClaims("acme").claim("auth_time", null).build(),
                TestJwks.idTokenClaims("acme").claim("auth_time", Instant.now().plusSeconds(20).getEpochSecond()).build(),
                TestJwks.idTokenClaims("acme").subject(null).build())) {
            mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + TestJwks.sign(claims)))
                    .andExpect(status().isUnauthorized());
        }
    }

    /** A user changing a rule is on record under their own name; an operator's is not shown. */
    @Test
    void changesAreRecordedUnderTheNameInTheToken() throws Exception {
        provision("acme", "ADMIN", false);
        String user = TestJwks.sign(TestJwks.idTokenClaims("acme").claim("email", "ada@acme.example")
                .claim("cognito:groups", List.of("customer-admins")).build());
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + user))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.roles").value(contains("USER", "ADMIN")))
                .andExpect(jsonPath("$.permissions").value(containsInAnyOrder("PREVIEW_RULES", "EXPORT_REPORTS", "MANAGE_RULES")));
        mockMvc.perform(get("/api/v1/operator/customers").header("Authorization", "Bearer " + user))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/api/v1/alert-rules").header("Authorization", "Bearer " + user)
                .contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"Failed login\"}")).andExpect(status().isCreated());

        mockMvc.perform(get("/api/v1/access-log").header("Authorization", "Bearer " + user))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].actor").value("ada@acme.example"))
                .andExpect(jsonPath("$[0].operator").value(false));
        mockMvc.perform(get("/api/v1/access-log")).andExpect(status().isUnauthorized());
    }

    /** TLS ends in front of us, so this has to be said on every response, not only on those that came in over it. */
    @Test
    void browsersAreToldToStayOnHttps() throws Exception {
        for (String path : List.of("/index.html", "/api/v1/me")) {
            mockMvc.perform(get(path)).andExpect(header().string("Strict-Transport-Security", "max-age=31536000"));
        }
    }

    @Test
    void tokenSignedByAKeyNotInTheJwksIs401() throws Exception {
        String token = TestJwks.signWithUnknownKey(TestJwks.idTokenClaims("acme").build());
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + token))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void unsignedTokenIs401() throws Exception {
        String token = TestJwks.unsigned(TestJwks.idTokenClaims("acme").build());
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + token))
                .andExpect(status().isUnauthorized());
    }

    /**
     * The console's files and its client-side routes are public GETs in
     * both modes: HTML and JavaScript hold no data. Everything else that is
     * not the API stays closed, whatever the method.
     */
    @Test
    void consoleShellAndRoutesAreOpenButNothingElseIs() throws Exception {
        // "/" is Boot's welcome page: a forward to index.html, which MockMvc
        // records rather than follows
        mockMvc.perform(get("/")).andExpect(status().isOk());
        mockMvc.perform(get("/index.html"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_HTML))
                .andExpect(content().string(containsString("test shell")));
        mockMvc.perform(get("/alerts/al-1"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("test shell")));
        mockMvc.perform(get("/callback").param("code", "x")).andExpect(status().isOk());
        mockMvc.perform(get("/config.json"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.authEnabled").value(true))
                .andExpect(jsonPath("$.issuerUri").value(TestJwks.ISSUER))
                .andExpect(jsonPath("$.clientId").value(TestJwks.CLIENT_ID));

        mockMvc.perform(get("/assets/missing.js"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("not_found"));
        mockMvc.perform(post("/anything-else")).andExpect(status().isUnauthorized());
        String token = TestJwks.sign(TestJwks.idTokenClaims("acme").build());
        // Outside the API nobody looks at a token, so being signed in changes nothing
        mockMvc.perform(post("/anything-else").header("Authorization", "Bearer " + token))
                .andExpect(status().isUnauthorized());
    }

    /**
     * The console rule is a permit decided on the decoded path, and it
     * comes after the API rules, so spelling the prefix with a
     * percent-encoded letter (which the firewall allows and MVC decodes to
     * the same controller) changes nothing: still a token, still the role.
     */
    @Test
    void percentEncodedApiPrefixIsStillTheApi() throws Exception {
        // URI.create: the String builders treat "%" as a template character and
        // re-encode it, which the firewall then rejects; this sends the raw path
        URI operator = URI.create("/%61pi/v1/operator/customers");
        mockMvc.perform(get(operator))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error").value("unauthenticated"));
        mockMvc.perform(get(URI.create("/%61pi/v1/me")))
                .andExpect(status().isUnauthorized());
        String user = TestJwks.sign(TestJwks.idTokenClaims("acme").build());
        mockMvc.perform(get(operator).header("Authorization", "Bearer " + user))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.error").value("forbidden"));
        URI env = URI.create("/%61ctuator/env");
        mockMvc.perform(get(env)).andExpect(status().isUnauthorized());
        mockMvc.perform(get(env).header("Authorization", "Bearer " + user))
                .andExpect(status().isUnauthorized());
    }

    /** The bare prefix is the API too, never a page. */
    @Test
    void bareApiPrefixIsNotAPage() throws Exception {
        mockMvc.perform(get("/api")).andExpect(status().isUnauthorized());
        String token = TestJwks.sign(TestJwks.idTokenClaims("acme").build());
        mockMvc.perform(get("/api").header("Authorization", "Bearer " + token))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("not_found"));
    }

    /**
     * A malformed header keeps the bearer entry point's verdict (401
     * invalid_token, named in WWW-Authenticate) and gets the shared body;
     * the entry point only ever overrides a status below 400.
     */
    @Test
    void malformedBearerHeaderKeepsTheBearerVerdictAndTheSharedShape() throws Exception {
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer not a token at all"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", containsString("invalid_token")))
                .andExpect(jsonPath("$.error").value("unauthenticated"))
                .andExpect(jsonPath("$.message").value(containsString("Authorization")));
    }

    @Test
    void actingAsIsReadOnlyAndMustLookLikeACustomerId() throws Exception {
        provision("platform", null, true);
        String operator = TestJwks.sign(TestJwks.idTokenClaims("platform")
                .claim("cognito:groups", List.of("operators")).build());
        mockMvc.perform(put("/api/v1/alert-rules/r-1").header("Authorization", "Bearer " + operator)
                        .header(RequestScope.ACTING_HEADER, "acme")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"x\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.message").value(containsString("read-only")));
        mockMvc.perform(get("/api/v1/me").header("Authorization", "Bearer " + operator)
                        .header(RequestScope.ACTING_HEADER, "acme' OR 1=1"))
                .andExpect(status().isBadRequest());
    }

    /** Only our bundle runs, and the browser may talk to us, the issuer and the hosted UI. */
    @Test
    void contentSecurityPolicyNamesOnlyOurOriginsAndCognito() throws Exception {
        mockMvc.perform(get("/index.html"))
                .andExpect(header().string("Content-Security-Policy", containsString("script-src 'self';")))
                .andExpect(header().string("Content-Security-Policy",
                        containsString("connect-src 'self' https://cognito-idp.us-east-1.amazonaws.com " + HOSTED_UI + ";")))
                .andExpect(header().string("Content-Security-Policy", containsString("frame-ancestors 'none'")));
    }

    /** An API path nothing handles is a JSON 404, never the HTML shell with a 200. */
    @Test
    void unknownApiPathsAreNotTheShell() throws Exception {
        String token = TestJwks.sign(TestJwks.idTokenClaims("acme").build());
        mockMvc.perform(get("/api/v1/nothing-here").header("Authorization", "Bearer " + token))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("not_found"));
    }

    /**
     * The internal ALB probes this and has no token to present. It is the
     * one open path in enforced mode; the two tests below pin both halves of
     * that - it really is open, and nothing else about actuator is.
     */
    @Test
    void healthIsReachableWithoutAToken() throws Exception {
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                // show-details=never: no datasource URL, no component list
                // leaking to an unauthenticated caller.
                .andExpect(jsonPath("$.components").doesNotExist());
    }

    @Test
    void livenessIsReachableWithoutAToken() throws Exception {
        mockMvc.perform(get("/actuator/health/liveness"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
        // To look at one could take a signing key or the database
        mockMvc.perform(get("/actuator/health/liveness").header("Authorization", "Bearer nonsense"))
                .andExpect(status().isOk());
    }

    @Test
    void otherActuatorPathsStayClosed() throws Exception {
        mockMvc.perform(get("/actuator/env")).andExpect(status().isUnauthorized());
        mockMvc.perform(get("/actuator/beans")).andExpect(status().isUnauthorized());
    }

    @Test
    void otherActuatorPathsStayClosedEvenWithAValidToken() throws Exception {
        String token = TestJwks.sign(TestJwks.idTokenClaims("acme").build());
        mockMvc.perform(get("/actuator/env").header("Authorization", "Bearer " + token))
                .andExpect(status().isUnauthorized());
    }
}

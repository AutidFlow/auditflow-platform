package com.auditflow.alerting.testing;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AlertRule;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.rules.AlertRuleRows;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The real Postgres with the real migrations, one for the whole test run,
 * and the rows a test starts from.
 */
public final class TestDatabase {

    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");
    private static final HikariDataSource DATA_SOURCE;
    private static final HikariDataSource SENDER;

    static {
        POSTGRES.start();
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(POSTGRES.getJdbcUrl());
        config.setUsername(POSTGRES.getUsername());
        config.setPassword(POSTGRES.getPassword());
        config.setMaximumPoolSize(20);
        DATA_SOURCE = new HikariDataSource(config);
        Flyway.configure().dataSource(DATA_SOURCE).locations("classpath:db/migration").load().migrate();
        new JdbcTemplate(DATA_SOURCE).execute(
                "CREATE ROLE sender LOGIN PASSWORD 'local-fixture' IN ROLE auditflow_alerting");
        HikariConfig runtime = new HikariConfig();
        runtime.setJdbcUrl(POSTGRES.getJdbcUrl());
        runtime.setUsername("sender");
        runtime.setPassword("local-fixture");
        SENDER = new HikariDataSource(runtime);
    }

    private static final JdbcTemplate JDBC = new JdbcTemplate(DATA_SOURCE);

    private TestDatabase() {
    }

    public static PostgreSQLContainer container() {
        return POSTGRES;
    }

    public static JdbcTemplate jdbc() {
        return JDBC;
    }

    public static PlatformTransactionManager transactions() {
        return new JdbcTransactionManager(DATA_SOURCE);
    }

    public static JdbcTemplate sender() {
        return new JdbcTemplate(SENDER);
    }

    public static PlatformTransactionManager senderTransactions() {
        return new JdbcTransactionManager(SENDER);
    }

    public static void approve(String customer, String channel, String destination) {
        JDBC.update("""
                INSERT INTO alert_destination_approvals (customer_id, channel, destination_sha256)
                VALUES (?, ?, encode(sha256(convert_to(?, 'UTF8')), 'hex'))
                ON CONFLICT (customer_id, channel)
                DO UPDATE SET destination_sha256 = EXCLUDED.destination_sha256
                """, customer, channel, destination);
    }

    public static void empty() {
        JDBC.execute("TRUNCATE alert_history, alert_turns, alert_rules, audit_events, retired_events, alert_destination_approvals, set_aside_events");
    }

    /** A rule that every event of its customer trips. */
    public static AlertRule.Builder rule(String ruleId, String customerId, String... channels) {
        return AlertRule.builder().ruleId(ruleId).customerId(customerId).name("Name of " + ruleId)
                .notificationChannels(List.of(channels));
    }

    public static AlertRule save(AlertRule.Builder builder) {
        AlertRule rule = builder.build();
        JDBC.update("INSERT INTO alert_rules (" + AlertRuleRows.COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                AlertRuleRows.insertParams(rule));
        return rule;
    }

    /** An enriched event that enrichment has stored before publishing it, as it always does. */
    public static AuditEvent savedEvent(String eventId, String customerId) {
        return save(event(eventId, customerId));
    }

    /** With personal data in every field that has room for some. */
    public static AuditEvent.Builder event(String eventId, String customerId) {
        return AuditEvent.builder().eventId(eventId).customerId(customerId)
                .type(EventType.AUTH_EVENT).action("LOGIN_FAILURE").riskLevel(RiskLevel.HIGH)
                .timestamp(Instant.parse("2026-07-01T10:15:30Z"))
                .userId("jane.doe@example.org").ipAddress("203.0.113.7").resource("customers_table")
                .query("SELECT iban FROM customers").sessionId("session-1").location("Utrecht");
    }

    public static AuditEvent save(AuditEvent.Builder builder) {
        AuditEvent event = builder.build();
        JDBC.update("""
                        INSERT INTO audit_events (event_id, customer_id, user_id, session_id, occurred_at, event_type,
                                                  resource, action, risk_level, evidence_key, evidence_sha256)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                event.getEventId(), event.getCustomerId(), event.getUserId(), event.getSessionId(),
                Timestamp.from(event.getTimestamp()), event.getType().name(), event.getResource(), event.getAction(),
                event.getRiskLevel().name(), "customer_id=" + event.getCustomerId() + "/" + event.getEventId() + ".jsonl",
                EvidenceJson.digest(event));
        return event;
    }

    /** The alerts of one event, in full. */
    public static List<Map<String, Object>> alertsFor(String eventId) {
        return JDBC.queryForList("SELECT * FROM alert_history WHERE event_id = ? ORDER BY rule_name", eventId);
    }

    /** What became of the one alert an event raised. */
    public static String delivery(String eventId) {
        return JDBC.queryForObject("SELECT delivery FROM alert_history WHERE event_id = ?", String.class, eventId);
    }

    /** Why the attempts for this event's alert did not end the matter, in their order. */
    public static List<String> failures(String eventId) {
        return JDBC.queryForList("""
                SELECT f FROM alert_history, unnest(failures) WITH ORDINALITY u (f, n) WHERE event_id = ? ORDER BY n
                """, String.class, eventId);
    }

    /** As if everything so far had happened that much earlier. */
    public static void timePasses(Duration duration) {
        JDBC.update("""
                UPDATE alert_history SET triggered_at = triggered_at - ? * interval '1 millisecond',
                                         next_attempt_at = next_attempt_at - ? * interval '1 millisecond'""",
                duration.toMillis(), duration.toMillis());
        JDBC.update("UPDATE alert_turns SET free_at = free_at - ? * interval '1 millisecond'", duration.toMillis());
    }
}

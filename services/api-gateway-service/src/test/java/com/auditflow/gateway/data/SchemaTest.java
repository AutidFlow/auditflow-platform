package com.auditflow.gateway.data;

import com.auditflow.gateway.DatabaseTest;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What the migrations promise, applied by a login that is no more than Aurora's master user is. */
class SchemaTest extends DatabaseTest {

    private static final Instant NOW = Instant.parse("2026-09-08T12:34:56Z");

    /** Evidence is what was written down at the time. Our own login cannot rewrite it either; retention can remove it. */
    @Test
    void aRecordedEventCannotBeChanged() {
        event("e-1", "acme", NOW, "risk_level", "CRITICAL");

        assertThatThrownBy(() -> jdbc.update("UPDATE audit_events SET risk_level = 'LOW'"))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("append-only");
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type) VALUES ('e-1', 'acme', now(), 'API_CALL')
                ON CONFLICT (customer_id, event_id) DO UPDATE SET event_type = excluded.event_type"""))
                .hasMessageContaining("append-only");
        assertThat(jdbc.update("DELETE FROM audit_events")).isEqualTo(1);
    }

    /** Retrying the separate schema job leaves a current database unchanged. */
    @Test
    void migratingAgainDoesNothing() {
        assertThat(flyway(jdbc).load().migrate().migrationsExecuted).isZero();
        assertThat(jdbc.queryForList("SELECT version FROM flyway_schema_history WHERE success", String.class))
                .doesNotHaveDuplicates().contains("1");
    }

    @Test
    void upgradeFromV15KeepsExistingReferencesAndNeverEnqueuesHistory() {
        JdbcTemplate old = newDatabase("upgrade_v15");
        flyway(old).target("15").load().migrate();
        old.update("""
                INSERT INTO audit_events (event_id, customer_id, source_id, occurred_at, event_type, evidence_key, evidence_sha256)
                VALUES ('same', 'first', 'one', now(), 'API_CALL', 'customer_id=first/v15.jsonl', repeat('a', 64)),
                       ('same', 'second', NULL, now(), 'API_CALL', NULL, NULL)
                """);
        String references = """
                SELECT customer_id, event_id, source_id, evidence_key, evidence_sha256
                FROM audit_events ORDER BY customer_id
                """;
        var before = old.queryForList(references);
        flyway(old).load().migrate();
        assertThat(old.queryForList(references)).isEqualTo(before);
        assertThat(old.queryForList("SELECT FROM audit_events WHERE source_sha256 IS NOT NULL")).isEmpty();
        assertThat(old.queryForList("SELECT FROM event_publications")).isEmpty();
        assertThat(old.queryForList("SELECT FROM event_conflicts")).isEmpty();
        old.execute("SELECT auditflow_require_schema_16(current_schema)");
        old.execute("DELETE FROM flyway_schema_history WHERE version='16'");
        assertThatThrownBy(() -> old.execute("SELECT auditflow_require_schema_16(current_schema)"))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("incomplete application migrations");
    }

    @Test
    void upgradeFromV16ClosesUnverifiedRetriesWithoutInventingAReference() {
        JdbcTemplate old = newDatabase("upgrade_v16");
        flyway(old).target("16").load().migrate();
        old.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, evidence_key, evidence_sha256)
                VALUES ('same', 'first', now(), 'API_CALL', 'customer_id=first/event.jsonl', repeat('a', 64))
                """);
        old.update("""
                INSERT INTO alert_history (alert_id, customer_id, event_id, channels, notified_channels,
                                           attempts, delivered_at)
                VALUES ('none', 'first', 'same', 'slack', NULL, 0, NULL),
                       ('some', 'first', 'same', 'slack,email', 'slack', 2, now()),
                       ('all', 'first', 'same', 'slack', 'slack', 1, now())
                """);
        String receipts = """
                SELECT alert_id, customer_id, event_id, channels, notified_channels, attempts, triggered_at, delivered_at
                FROM alert_history ORDER BY alert_id
                """;
        var before = old.queryForList(receipts);
        flyway(old).load().migrate();
        assertThat(old.queryForList(receipts)).isEqualTo(before);
        assertThat(old.queryForList("SELECT delivery FROM alert_history ORDER BY alert_id", String.class))
                .containsExactly("SENT", "FAILED", "PARTIAL");
        assertThat(old.queryForList("""
                SELECT FROM alert_history WHERE next_attempt_at IS NOT NULL OR evidence_key IS NOT NULL
                   OR evidence_sha256 IS NOT NULL
                """)).isEmpty();
        old.execute("SELECT auditflow_require_schema_17(current_schema)");
        old.execute("DELETE FROM flyway_schema_history WHERE version='17'");
        assertThatThrownBy(() -> old.execute("SELECT auditflow_require_schema_17(current_schema)"))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("incomplete application migrations");
    }

    @Test
    void upgradeFromV17CreatesNoReceiptsForUnverifiedObjects() {
        JdbcTemplate old = newDatabase("upgrade_v17");
        flyway(old).target("17").load().migrate();
        old.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, evidence_key, evidence_sha256)
                VALUES ('existing', 'first', now(), 'API_CALL', 'customer_id=first/event.jsonl', repeat('a', 64))
                """);
        var rows = old.queryForList("SELECT * FROM audit_events");
        flyway(old).load().migrate();
        assertThat(old.queryForList("SELECT * FROM audit_events")).isEqualTo(rows);
        assertThat(old.queryForList("SELECT * FROM evidence_uploads")).isEmpty();
        old.execute("SELECT auditflow_require_schema_18(current_schema)");
        old.execute("DELETE FROM flyway_schema_history WHERE version='18'");
        assertThatThrownBy(() -> old.execute("SELECT auditflow_require_schema_18(current_schema)"))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("incomplete application migrations");
    }

    /** Nothing before the ledger existed can be proven, so the upgrade adds no claim about it. */
    @Test
    void upgradeFromV18KeepsEveryRowAndClaimsNoCoverageForThePast() {
        JdbcTemplate old = newDatabase("upgrade_v18");
        flyway(old).target("18").load().migrate();
        old.update("""
                INSERT INTO ingestion_sources (source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)
                VALUES ('shop', 'first', 'mysql', gen_random_uuid(), true, 'A')
                """);
        old.queryForList("SELECT * FROM issue_ingestion_credential('shop')");
        old.update("""
                INSERT INTO audit_events (event_id, customer_id, source_id, occurred_at, event_type, evidence_key, evidence_sha256)
                VALUES ('same', 'first', 'shop', now(), 'API_CALL', 'customer_id=first/event.jsonl', repeat('a', 64)),
                       ('same', 'second', NULL, now(), 'API_CALL', NULL, NULL)
                """);
        old.update("""
                INSERT INTO evidence_uploads (bucket, evidence_key, object_sha256)
                VALUES ('b', 'customer_id=first/day=2026-09-01/' || repeat('a', 64) || '.jsonl', repeat('a', 64))
                """);
        old.update("INSERT INTO retired_events (customer_id, event_id) VALUES ('second', 'gone')");
        old.update("""
                INSERT INTO event_conflicts (customer_id, event_id, evidence_key, evidence_sha256)
                VALUES ('first', 'same', 'customer_id=first/other.jsonl', repeat('b', 64))
                """);
        old.update("""
                INSERT INTO audit_events (event_id, customer_id, source_id, occurred_at, event_type)
                VALUES ('early', 'first', 'shop', '2026-08-01T00:00:00Z', 'API_CALL')
                """);
        List<String> existing = List.of("ingestion_sources", "ingestion_credentials", "audit_events",
                "audit_event_counts", "evidence_uploads", "retired_events", "event_conflicts");
        var before = existing.stream().map(table -> contents(old, table)).toList();

        flyway(old).load().migrate();

        assertThat(existing.stream().map(table -> contents(old, table)).toList()).isEqualTo(before);
        for (String table : List.of("source_coverage", "accepted_batches", "ledger_starts", "set_aside_events", "processing_progress", "processing_confirmed",
                "processing_interruptions", "retention_horizon")) {
            assertThat(contents(old, table)).as(table).isEmpty();
        }
        assertThat(old.queryForObject("SELECT earliest_event_at = '2026-08-01T00:00:00Z' FROM ingestion_sources", Boolean.class))
                .as("what a source stored before it was enrolled").isTrue();
        assertThat(old.queryForList("SELECT FROM event_conflicts WHERE occurred_at IS NULL")).as("its time is not known").hasSize(1);
        old.execute("SELECT auditflow_require_schema_19(current_schema)");
        old.execute("DELETE FROM flyway_schema_history WHERE version='19'");
        assertThatThrownBy(() -> old.execute("SELECT auditflow_require_schema_19(current_schema)"))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("incomplete application migrations");
    }

    @Test
    void upgradeFromV19KeepsWaitingPublicationsAndRefusesNone() {
        JdbcTemplate old = newDatabase("upgrade_v19_publications");
        flyway(old).target("19").load().migrate();
        old.update("""
                INSERT INTO event_publications (customer_id, event_ids, evidence_keys, evidence_sha256, payload, acknowledged_at)
                VALUES ('first', ARRAY['same'], ARRAY['k'], ARRAY['d'], '\\x00', NULL),
                       ('second', ARRAY['same'], ARRAY['k'], ARRAY['d'], NULL, now())
                """);
        old.update("""
                UPDATE event_publications SET attempts = 1, lease_token = gen_random_uuid(), lease_until = clock_timestamp() + interval '30 seconds'
                 WHERE customer_id = 'first'
                """);
        var before = old.queryForList("SELECT to_jsonb(p)::text FROM event_publications p ORDER BY id", String.class);

        flyway(old).load().migrate();

        assertThat(old.queryForList("SELECT (to_jsonb(p) - 'refused_at' - 'event_count')::text FROM event_publications p ORDER BY id", String.class)).isEqualTo(before);
        assertThat(old.queryForList("SELECT FROM event_publications WHERE refused_at IS NOT NULL OR event_count IS NOT NULL")).isEmpty();
        assertThatThrownBy(() -> old.update("""
                INSERT INTO event_publications (customer_id, event_ids, evidence_keys, evidence_sha256, payload, event_count)
                VALUES ('first', ARRAY['next'], ARRAY['k'], ARRAY['d'], '\\x00', 2)
                """)).as("a wrong count").isInstanceOf(DataAccessException.class);
        // What a copy of the release before it does with the batch that it holds
        assertThat(old.update("""
                UPDATE event_publications SET acknowledged_at = clock_timestamp(), lease_token = NULL, lease_until = NULL
                 WHERE customer_id = 'first' AND lease_until > clock_timestamp()
                """)).isOne();
        assertThat(old.queryForList("SELECT FROM event_publications WHERE payload IS NOT NULL")).isEmpty();
        old.execute("SELECT auditflow_require_schema_20(current_schema)");
        old.execute("DELETE FROM flyway_schema_history WHERE version='20'");
        assertThatThrownBy(() -> old.execute("SELECT auditflow_require_schema_20(current_schema)"))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("incomplete application migrations");
    }

    /** What was waiting before the upgrade must still be sent, and nothing is claimed about attempts that nobody recorded. */
    @Test
    void upgradeFromV19GivesEveryWaitingCustomerATurnAndKeepsItsAlerts() {
        JdbcTemplate old = newDatabase("upgrade_v19_alerts");
        flyway(old).target("19").load().migrate();
        old.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, evidence_key, evidence_sha256)
                SELECT 'same', customer, now(), 'API_CALL', 'customer_id=' || customer || '/event.jsonl', repeat('a', 64)
                FROM unnest(ARRAY['new', 'retried', 'done']) customer
                """);
        old.update("""
                INSERT INTO alert_history (alert_id, customer_id, event_id, channels, notified_channels, delivery, attempts,
                                           next_attempt_at, evidence_key, evidence_sha256)
                SELECT 'of-' || customer, customer, 'same', 'slack', '', delivery, attempts, due,
                       'customer_id=' || customer || '/same.jsonl', repeat('a', 64)
                FROM (VALUES ('new', 'PENDING', 0, now()), ('retried', 'PENDING', 2, now()), ('done', 'FAILED', 6, NULL))
                    a (customer, delivery, attempts, due)
                """);
        String unchanged = "SELECT (to_jsonb(h) - 'failures')::text FROM alert_history h ORDER BY alert_id";
        var before = old.queryForList(unchanged, String.class);

        flyway(old).load().migrate();

        assertThat(old.queryForList(unchanged, String.class)).isEqualTo(before);
        assertThat(old.queryForList("""
                SELECT customer_id FROM alert_turns WHERE alert_id IS NULL AND free_at <= now() AND NOT slow ORDER BY 1
                """, String.class)).containsExactly("new", "retried");
        assertThat(old.queryForList("SELECT alert_id || coalesce(failures::text, '') FROM alert_history ORDER BY 1", String.class))
                .containsExactly("of-done", "of-new", "of-retried{\"not recorded\",\"not recorded\"}");
        old.execute("SELECT auditflow_require_schema_22(current_schema)");
        // Every service asks for the last of these only, so it has to look at the ones before it too
        for (String missing : List.of("20", "21")) {
            old.update("UPDATE flyway_schema_history SET success = NOT success WHERE version = ?", missing);
            assertThatThrownBy(() -> old.execute("SELECT auditflow_require_schema_22(current_schema)")).as(missing)
                    .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("incomplete application migrations");
            old.update("UPDATE flyway_schema_history SET success = NOT success WHERE version = ?", missing);
        }
        old.execute("SELECT auditflow_require_schema_22(current_schema)");
        old.execute("DELETE FROM flyway_schema_history WHERE version='22'");
        assertThatThrownBy(() -> old.execute("SELECT auditflow_require_schema_22(current_schema)"))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("incomplete application migrations");
    }

    private static List<String> contents(JdbcTemplate database, String table) {
        return database.queryForList("SELECT (" + (table.equals("ingestion_sources") ? "to_jsonb(t) - 'earliest_event_at'"
                : table.equals("event_conflicts") ? "to_jsonb(t) - 'occurred_at' - 'source_sha256'" : "to_jsonb(t)") + ")::text FROM " + table + " t ORDER BY 1", String.class);
    }

    @Test
    void populatedV8KeepsOwnershipAndHistoryWhileClosingRuntimeAccess() {
        JdbcTemplate old = newDatabase("upgrade_v8");
        flyway(old).target("8").load().migrate();
        old.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, evidence_key, evidence_sha256)
                VALUES ('same', 'first', now(), 'API_CALL', 'customer_id=first/v8.jsonl', repeat('a', 64)),
                       ('same', 'second', now(), 'API_CALL', 'customer_id=second/v8.jsonl', repeat('b', 64))""");
        old.update("""
                INSERT INTO access_log(entry_id, customer_id, at, last_at, actor, operator, action, target, times, reason, detail)
                VALUES (gen_random_uuid(), 'second', now(), now(), 'support', true, 'VIEWED', 'events', 3, 'ticket', NULL),
                       (gen_random_uuid(), 'first', now(), now(), 'admin', false, 'RULE_CHANGED', 'Renamed rule', 1,
                        NULL, '{"name":["Original rule","Renamed rule"]}'),
                       (gen_random_uuid(), 'first', now(), now(), 'analyst', false, 'REPORT_DOWNLOADED', 'SOC2', 1,
                        NULL, '{"format":"CSV","from":"2026-09-01T00:00:00Z","to":"2026-10-01T00:00:00Z"}')""");
        old.update("INSERT INTO alert_rules (rule_id, customer_id, name) VALUES ('r', 'first', 'Renamed rule')");
        old.update("""
                INSERT INTO alert_history(alert_id, rule_id, customer_id, event_id, rule_name, delivery,
                                          channels, notified_channels, attempts, delivered_at, next_attempt_at)
                VALUES ('a', 'r', 'first', 'earlier', 'Original rule', 'FAILED', 'email', '', 3, NULL, NULL),
                       ('retry', 'r', 'first', 'same', 'Renamed rule', 'PENDING', 'slack,email', 'slack', 1,
                        now() - interval '2 minutes', now() - interval '1 minute')""");
        String evidence = "SELECT customer_id, event_id, evidence_key, evidence_sha256 FROM audit_events ORDER BY customer_id";
        String receipts = "SELECT * FROM access_log ORDER BY entry_id";
        String alerts = """
                SELECT alert_id, rule_id, customer_id, event_id, triggered_at, rule_name, channels,
                       notified_channels, attempts, delivered_at FROM alert_history ORDER BY alert_id
                """;
        var pointers = old.queryForList(evidence);
        var ledger = old.queryForList(receipts);
        var snapshots = old.queryForList(alerts);

        var job = flyway(old).load();
        job.migrate();
        assertThat(job.migrate().migrationsExecuted).isZero();
        assertThat(old.queryForList(evidence)).isEqualTo(pointers);
        assertThat(old.queryForList(receipts)).isEqualTo(ledger);
        assertThat(old.queryForList(alerts)).isEqualTo(snapshots);
        assertThat(old.queryForObject("SELECT sum(n) FROM audit_event_counts WHERE dimension='total'", Long.class))
                .isEqualTo(2L);
        assertThat(old.queryForObject("SELECT count(*) FROM audit_events WHERE source_id IS NULL", Long.class))
                .isEqualTo(2L);
        String url = old.execute((ConnectionCallback<String>) c -> c.getMetaData().getURL());
        JdbcTemplate runtime = new JdbcTemplate(new DriverManagerDataSource(url, "gateway", "restricted"));
        runtime.execute("SELECT auditflow_require_runtime('auditflow_gateway')");
        assertThatThrownBy(() -> runtime.queryForList(evidence))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("permission denied");
        TenantJdbc tenants = new TenantJdbc(runtime, new DataSourceTransactionManager(runtime.getDataSource()),
                Duration.ofSeconds(10), Duration.ofSeconds(30));
        tenants.read("first", scope -> {
            assertThat(scope.queryForList(evidence)).containsExactly(pointers.get(0));
            assertThat(scope.queryForList("SELECT action FROM access_log", String.class))
                    .containsExactlyInAnyOrder("RULE_CHANGED", "REPORT_DOWNLOADED");
            assertThat(scope.queryForObject("SELECT name FROM alert_rules", String.class)).isEqualTo("Renamed rule");
            assertThat(scope.queryForList(alerts)).isEqualTo(snapshots);
            return null;
        });
        tenants.read("second", scope -> {
            assertThat(scope.queryForList(evidence)).containsExactly(pointers.get(1));
            assertThat(scope.queryForObject("SELECT times FROM access_log", Integer.class)).isEqualTo(3);
            assertThat(scope.queryForList(alerts)).isEmpty();
            return null;
        });
        assertThatThrownBy(() -> tenants.write("first", scope -> scope.update("DELETE FROM access_log")))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("permission denied");
        assertThat(old.queryForList(receipts)).isEqualTo(ledger);

        old.execute("CREATE ROLE upgrade_sender LOGIN PASSWORD 'restricted' IN ROLE auditflow_alerting");
        JdbcTemplate sender = new JdbcTemplate(new DriverManagerDataSource(url, "upgrade_sender", "restricted"));
        sender.execute("SELECT auditflow_require_runtime('auditflow_alerting')");
        assertThatThrownBy(() -> sender.queryForList(evidence))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("permission denied");
        assertThat(sender.update("""
                UPDATE alert_history SET attempts=attempts+1, next_attempt_at=now()+interval '1 minute'
                WHERE customer_id='first' AND alert_id='retry' AND delivery='PENDING'
                    AND attempts=1 AND next_attempt_at<=now()""")).isZero();
        assertThat(sender.update("""
                UPDATE alert_history SET delivery='SENT', notified_channels=notified_channels || ',email',
                    delivered_at=clock_timestamp(), next_attempt_at=NULL
                WHERE customer_id='first' AND alert_id='retry' AND delivery='PENDING'
                    AND attempts=2 AND notified_channels='slack'""")).isZero();
        assertThat(sender.update("UPDATE alert_history SET delivery='PENDING' WHERE customer_id='first'")).isZero();
        assertThat(old.queryForList(alerts)).isEqualTo(snapshots);
        assertThat(old.queryForList("SELECT delivery FROM alert_history ORDER BY alert_id", String.class))
                .containsExactly("FAILED", "PARTIAL");
        assertThat(old.queryForList("SELECT FROM alert_history WHERE next_attempt_at IS NOT NULL")).isEmpty();
    }

    /** How an existing installation gets here: the first version, with data in it. */
    @Test
    void anExistingDatabaseKeepsItsDataAndGetsItsCounts() {
        JdbcTemplate old = newDatabase("upgrade");
        flyway(old).target("1").load().migrate();
        old.update("INSERT INTO customers (customer_id, name) VALUES ('acme', 'Acme Corp')");
        old.update("INSERT INTO alert_rules (rule_id, customer_id, name) VALUES ('r-1', 'acme', 'Failed login')");
        old.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, risk_level, user_id, controls)
                SELECT 'e-' || i, 'acme', timestamptz '2026-09-01T00:00:00Z' + i * interval '1 hour', 'AUTH_EVENT', 'HIGH', 'boris', 'SOC2:AC-2,SOC2:IA-2'
                FROM generate_series(1, 100) i""");
        old.update("""
                INSERT INTO alert_history (alert_id, rule_id, event_id, customer_id, notified_channels)
                VALUES ('al-1', 'r-1', 'e-1', 'acme', 'slack'), ('al-2', 'r-1', 'e-2', 'acme', ''), ('al-3', NULL, 'e-3', 'acme', NULL)""");

        flyway(old).load().migrate();

        assertThat(old.queryForList("SELECT dimension, value, sum(n)::int AS n FROM audit_event_counts GROUP BY 1, 2 ORDER BY 1, 2"))
                .containsExactly(count("control", "SOC2:AC-2"), count("control", "SOC2:IA-2"),
                        count("framework_risk", "SOC2:HIGH"), count("framework_type", "SOC2:AUTH_EVENT"),
                        count("risk", "HIGH"), count("total", ""), count("type", "AUTH_EVENT"), count("user", "boris"));
        assertThat(old.queryForObject("SELECT count(*) FROM audit_events WHERE recorded_at IS NOT NULL", Integer.class))
                .as("we do not know when they were recorded, and do not say we do").isZero();
        assertThat(old.queryForList("SELECT delivery || ' ' || coalesce(rule_name, '?') FROM alert_history ORDER BY alert_id", String.class))
                .as("and none of them is sent again").containsExactly("SENT Failed login", "FAILED Failed login", "FAILED ?");
        old.update("INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type) VALUES ('new', 'acme', now(), 'API_CALL')");
        assertThat(old.queryForObject("SELECT recorded_at IS NOT NULL FROM audit_events WHERE event_id = 'new'", Boolean.class)).isTrue();
    }

    /**
     * The primary key is (customer_id, event_id), so its index already leads
     * with customer_id. A separate index on customer_id alone would be paid
     * for on every insert and used by nothing.
     */
    @Test
    void theRedundantSingleColumnCustomerIndexesAreGone() {
        List<String> indexes = jdbc.queryForList("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'", String.class);

        assertThat(indexes).doesNotContain("idx_audit_events_customer_id", "idx_alert_history_customer_id",
                        "idx_audit_events_customer_occurred", "idx_audit_events_customer_user",
                        "idx_alert_history_customer_triggered", "idx_alert_history_customer_rule", "idx_alert_history_rule_id")
                .contains("idx_audit_events_newest", "idx_alert_history_newest")
                .as("retention deletes by time across all customers").contains("idx_audit_events_occurred_at");
    }

    private static Map<String, Object> count(String dimension, String value) {
        return Map.of("dimension", dimension, "value", value, "n", 100);
    }

    private static FluentConfiguration flyway(JdbcTemplate database) {
        return Flyway.configure().dataSource(database.getDataSource()).locations("classpath:db/migration");
    }

    private JdbcTemplate newDatabase(String name) {
        jdbc.execute("CREATE DATABASE " + name);
        String url = jdbc.execute((ConnectionCallback<String>) connection -> connection.getMetaData().getURL());
        return new JdbcTemplate(new DriverManagerDataSource(url.replaceFirst("/auditflow\\b", "/" + name), "service", "service"));
    }
}

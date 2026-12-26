package com.auditflow.gateway.data;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Use separate authenticated sessions here. SET ROLE from an owner is not a runtime-login test. */
class RuntimePrivilegesTest extends DatabaseTest {

    @ParameterizedTest
    @ValueSource(strings = {"gateway", "guest", "ingestion", "enrichment", "alerting"})
    void runtimeLoginsDoNotOwnOrAdministerTheSchema(String workload) {
        var db = login(workload);
        db.execute("SELECT auditflow_require_runtime('auditflow_" + workload + "')");
        assertThat(db.queryForObject("SELECT rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb"
                + " FROM pg_roles WHERE rolname = session_user", Boolean.class)).isFalse();
        for (var sql : new String[]{
                "SET ROLE service", "CREATE TABLE public.not_allowed(id int)",
                "ALTER TABLE audit_events DISABLE ROW LEVEL SECURITY", "DELETE FROM audit_events",
                "UPDATE access_log SET times = 1", "DELETE FROM access_log",
                "DELETE FROM synthetic_gateway", "INSERT INTO synthetic_gateway VALUES ('local')",
                "UPDATE identity_grants SET enabled = true", "SELECT * FROM identity_grants",
                "SELECT * FROM ingestion_credentials", "DELETE FROM alert_destination_approvals",
                "SET ROLE auditflow_reconciliation", "SELECT * FROM event_conflicts",
                "SELECT * FROM event_replays", "DELETE FROM retired_events",
                "UPDATE event_publications SET payload=NULL", "DELETE FROM event_publications",
                "SELECT * FROM evidence_uploads", "DELETE FROM evidence_uploads",
                "UPDATE evidence_uploads SET object_sha256=repeat('a', 64)",
                "SELECT * FROM flyway_schema_history"}) {
            denied(db, sql);
        }
        if (!workload.equals("ingestion")) {
            denied(db, "SELECT source_coverage_state('')");
            denied(db, "SELECT record_source_coverage('', now(), now(), NULL)");
        }
        if (!workload.equals("enrichment")) {
            denied(db, "SELECT evidence_upload_confirmed('bucket', 'key', repeat('a', 64))");
            denied(db, "INSERT INTO evidence_uploads (bucket, evidence_key, object_sha256) VALUES ('b','k','d')");
            denied(db, "SELECT * FROM event_publications");
            denied(db, "SELECT * FROM retired_events");
        }
        if (!workload.equals("alerting")) {
            denied(db, "SELECT alert_evidence_key('first', 'same', repeat('a', 64))");
        }
        if (!workload.equals("gateway")) {
            denied(db, "SELECT * FROM operator_directory(now())");
            denied(db, "SET ROLE auditflow_gateway");
        }
        if (!workload.equals("gateway")) {
            denied(db, "SET ROLE auditflow_tenant");
        }
    }

    @Test
    void roleMismatchAndOwnerCredentialsFailTheRuntimeCheck() {
        assertThatThrownBy(() -> jdbc.execute("SELECT auditflow_require_runtime('auditflow_gateway')"))
                .isInstanceOf(DataAccessException.class);
        assertThatThrownBy(() -> serviceJdbc.execute("SELECT auditflow_require_runtime('auditflow_ingestion')"))
                .isInstanceOf(DataAccessException.class);
        for (String table : new String[]{"audit_events", "access_log", "customers", "alert_rules", "alert_history"}) {
            denied(serviceJdbc, "SELECT * FROM " + table);
        }
        serviceJdbc.execute("SELECT auditflow_require_runtime('auditflow_gateway')");
    }

    @Test
    void theGuestLoginCannotChangeItsScopeOrEditRules() {
        event("same", "helios-payments", Instant.now());
        event("same", "foreign", Instant.now());
        insert("alert_rules", "customer_id", "helios-payments", "rule_id", "r", "name", "unchanged");
        var guest = login("guest");
        new TransactionTemplate(new DataSourceTransactionManager(guest.getDataSource())).executeWithoutResult(tx -> {
            guest.execute("SET LOCAL ROLE auditflow_guest");
            assertThat(guest.queryForList("SELECT customer_id FROM audit_events", String.class)).isEmpty();
            guest.execute("SET LOCAL auditflow.customer_id = 'foreign'");
            assertThat(guest.queryForList("SELECT customer_id FROM audit_events", String.class)).isEmpty();
            guest.execute("SET LOCAL auditflow.customer_id = 'helios-payments'");
            assertThat(guest.queryForList("SELECT customer_id FROM audit_events", String.class))
                    .containsExactly("helios-payments");
        });
        denied(guest, "UPDATE alert_rules SET enabled = false");
        denied(guest, "DELETE FROM alert_rules");
        assertThat(jdbc.queryForObject("SELECT enabled FROM alert_rules WHERE rule_id='r'", Boolean.class)).isTrue();
    }

    @Test
    void anUploadConfirmationRequiresTheExactBucketKeyAndDigest() {
        var writer = login("enrichment");
        String hash = "a".repeat(64);
        String key = "customer_id=first/day=2026-09-01/" + hash + ".jsonl";
        writer.update("INSERT INTO evidence_uploads (bucket,evidence_key,object_sha256) VALUES (?,?,?)",
                "first-bucket", key, hash);
        String check = "SELECT evidence_upload_confirmed(?, ?, ?)";
        assertThat(writer.queryForObject(check, Boolean.class, "first-bucket", key, hash)).isTrue();
        assertThat(writer.queryForObject(check, Boolean.class, "other-bucket", key, hash)).isFalse();
        assertThat(writer.queryForObject(check, Boolean.class, "first-bucket", key, "b".repeat(64))).isFalse();
        assertThat(writer.queryForObject(check, Boolean.class, "first-bucket", key.replace("first", "other"), hash)).isFalse();
        var verifier = login("reconciliation");
        new TransactionTemplate(new DataSourceTransactionManager(verifier.getDataSource())).executeWithoutResult(tx -> {
            verifier.execute("SET LOCAL auditflow.customer_id = 'other'");
            assertThat(verifier.queryForList("SELECT * FROM evidence_uploads")).isEmpty();
            verifier.execute("SET LOCAL auditflow.customer_id = 'first'");
            assertThat(verifier.queryForList("SELECT evidence_key FROM evidence_uploads", String.class)).containsExactly(key);
        });
    }

    @Test
    void workersCanOnlyPerformTheirOwnOperations() {
        event("same", "first", Instant.now());
        event("same", "second", Instant.now().minusSeconds(3 * 86400));
        var writer = login("enrichment");
        var sender = login("alerting");
        denied(sender, "SELECT user_id FROM audit_events");
        denied(sender, "SELECT evidence_key, evidence_sha256 FROM audit_events");
        denied(sender, "UPDATE alert_history SET customer_id='other'");
        denied(writer, "SELECT * FROM alert_history");
        for (String field : new String[]{"query", "user_id", "session_id", "ip_address", "tags", "action", "resource"}) {
            denied(writer, "SELECT " + field + " FROM audit_events");
        }
        assertThat(writer.queryForList("""
                SELECT customer_id, event_id, evidence_key, evidence_sha256, source_sha256 FROM audit_events
                """)).hasSize(2);
        denied(writer, "UPDATE event_publications SET ready_at=now()");
        denied(writer, "UPDATE audit_event_counts SET n=0");
        assertThatThrownBy(() -> writer.execute("SELECT purge_expired_events(now(), 100)"))
                .isInstanceOf(DataAccessException.class);
        assertThat(writer.queryForObject("SELECT purge_expired_events(now() - interval '2 days', 10)",
                Integer.class)).isOne();
        assertThat(jdbc.queryForList("SELECT customer_id FROM audit_events", String.class)).containsExactly("first");
        assertThat(jdbc.queryForList("SELECT DISTINCT customer_id FROM audit_event_counts", String.class))
                .containsExactly("first");
    }

    /** What a report needs. The first reader is pinned to one customer, the second serves whichever is verified. */
    @ParameterizedTest
    @ValueSource(strings = {"guest", "reconciliation"})
    void recoveryRecordsAreReadOneCustomerAtATime(String workload) {
        for (String customer : new String[]{"helios-payments", "foreign"}) {
            insert("ingestion_sources", "source_id", "shop-" + customer, "customer_id", customer, "kind", "api",
                    "approval_ref", "A");
            insert("source_coverage", "customer_id", customer, "source_id", "shop-" + customer, "span", 1,
                    "claimed_from", Instant.now().minusSeconds(60), "covered_from", Instant.now(), "covered_to", Instant.now(),
                    "opened_because", "FIRST_ENROLLMENT", "confirmed_at", Instant.now());
            insert("retired_events", "customer_id", customer, "event_id", "same");
        }
        String[] reads = {"SELECT customer_id FROM (SELECT source_id, customer_id, kind, enrolled_at, retired_at"
                + " FROM ingestion_sources) s", "SELECT customer_id FROM source_coverage",
                "SELECT customer_id FROM (SELECT customer_id, event_id FROM retired_events) e"};
        var db = onOneConnection(login(workload));
        for (String sql : reads) {
            assertThat(db.queryForList(sql, String.class)).as("no customer was ever set: " + sql).isEmpty();
            scoped(db, "helios-payments", () -> assertThat(db.queryForList(sql, String.class)).as(sql)
                    .containsExactly("helios-payments"));
            scoped(db, "foreign", () -> assertThat(db.queryForList(sql, String.class)).as(sql)
                    .containsExactly(workload.equals("guest") ? new String[0] : new String[]{"foreign"}));
            assertThat(db.queryForList(sql, String.class)).as("the last customer is gone: " + sql).isEmpty();
        }
        for (String sql : new String[]{"SELECT approval_ref FROM ingestion_sources", "SELECT mysql_instance FROM ingestion_sources",
                "INSERT INTO source_coverage DEFAULT VALUES", "UPDATE source_coverage SET covered_to = now()",
                "DELETE FROM source_coverage", "UPDATE ingestion_sources SET retired_at = now()"}) {
            denied(db, sql);
        }
    }

    private static final String SET_ASIDE = """
            INSERT INTO set_aside_events (consumer, topic, partition, record_offset, customer_id, event_id, source_id, occurred_at, broker_at)
            VALUES (?, ?, 0, ?, ?, ?, NULL, NULL, now()) ON CONFLICT DO NOTHING""";

    @ParameterizedTest
    @ValueSource(strings = {"enrichment", "alerting"})
    void aConsumerRecordsWhatItSetsAsideOnceAndCannotTakeItBack(String workload) {
        var db = login(workload);
        assertThat(db.update(SET_ASIDE, workload, "audit-events", 7, "first", "same")).isOne();
        assertThat(db.update(SET_ASIDE, workload, "audit-events", 7, "second", "same")).as("the same record again").isZero();
        assertThat(db.update(SET_ASIDE, workload, "audit-events", 8, null, null)).as("nobody can be named").isOne();
        // A finished transaction leaves '' as the customer. It must never match a row.
        assertThatThrownBy(() -> db.update(SET_ASIDE, workload, "audit-events", 9, "", "same"))
                .isInstanceOf(DataIntegrityViolationException.class);

        assertThat(jdbc.queryForList("SELECT customer_id FROM set_aside_events ORDER BY record_offset", String.class))
                .containsExactly("first", null);
        for (String sql : new String[]{"SELECT * FROM set_aside_events", "UPDATE set_aside_events SET customer_id = 'second'",
                "DELETE FROM set_aside_events", "INSERT INTO set_aside_events (recorded_at) VALUES (now())"}) {
            denied(db, sql);
        }
    }

    /** The other consumer's receipt at the same position would otherwise pass for this one's. */
    @Test
    void neitherConsumerCanOccupyTheOthersPositions() {
        for (String workload : new String[]{"enrichment", "alerting"}) {
            String other = workload.equals("enrichment") ? "alerting" : "enrichment";
            var db = login(workload);
            assertThatThrownBy(() -> db.update(SET_ASIDE, other, "audit-events", 105, null, null))
                    .rootCause().hasMessageContaining("row-level security");
            assertThat(db.update(SET_ASIDE, workload, "audit-events", 105, null, null)).isOne();
        }
        jdbc.execute("TRUNCATE set_aside_events");
        login("alerting").update(SET_ASIDE, "alerting", "audit-events", 105, null, null);
        assertThat(login("enrichment").update(SET_ASIDE, "enrichment", "audit-events", 105, "helios-payments", "lost")).isOne();
        var customer = login("guest");
        scoped(customer, "helios-payments", () -> assertThat(customer.queryForList(
                "SELECT event_id FROM set_aside_events", String.class)).containsExactly("lost"));
    }

    /**
     * It may be anybody's event, so nobody's period is proven. Every customer
     * reads the same coarse time, without a count or a position.
     */
    @Test
    void anUnattributableEventLeavesNoPeriodProven() {
        String sql = "SELECT count(*) FROM processing_interruptions WHERE reason = 'UNATTRIBUTED_RECORD'"
                + " AND to_at > now() AND to_at = date_trunc('day', to_at, 'UTC')";
        login("enrichment").update(SET_ASIDE, "enrichment", "audit-events", 1, "helios-payments", "same");
        login("alerting").update(SET_ASIDE, "alerting", "audit-events-enriched", 2, null, null);
        assertThat(jdbc.queryForList("SELECT * FROM processing_interruptions"))
                .as("what alerting reads is stored already").isEmpty();

        for (int offset = 3; offset < 6; offset++) {
            login("enrichment").update(SET_ASIDE, "enrichment", "audit-events", offset, null, "same");
        }
        for (String workload : new String[]{"guest", "reconciliation"}) {
            var db = login(workload);
            scoped(db, "helios-payments", () -> assertThat(db.queryForObject(sql, Long.class)).isOne());
        }
        denied(login("enrichment"), "SELECT note_unattributed_record()");
    }

    @Test
    void anUnattributableRecordIsInvisibleToEveryCustomer() {
        var writer = login("enrichment");
        writer.update(SET_ASIDE, "enrichment", "audit-events", 1, "helios-payments", "same");
        writer.update(SET_ASIDE, "enrichment", "audit-events", 2, "foreign", "same");
        writer.update(SET_ASIDE, "enrichment", "audit-events", 3, null, "same");
        String sql = "SELECT customer_id FROM (SELECT customer_id, event_id, source_id, occurred_at, broker_at, recorded_at"
                + " FROM set_aside_events) s";
        for (String workload : new String[]{"guest", "reconciliation"}) {
            var db = onOneConnection(login(workload));
            assertThat(db.queryForList(sql, String.class)).isEmpty();
            scoped(db, "helios-payments", () -> assertThat(db.queryForList(sql, String.class)).containsExactly("helios-payments"));
            scoped(db, "foreign", () -> assertThat(db.queryForList(sql, String.class))
                    .containsExactly(workload.equals("guest") ? new String[0] : new String[]{"foreign"}));
            assertThat(db.queryForList(sql, String.class)).isEmpty();
        }
        denied(login("guest"), "SELECT record_offset FROM set_aside_events");
        denied(login("guest"), "SELECT consumer FROM set_aside_events");
        var verifier = login("reconciliation");
        scoped(verifier, "foreign", () -> assertThat(verifier.queryForObject(
                "SELECT topic || '/' || partition || '/' || record_offset FROM set_aside_events", String.class))
                .as("replay needs to find it").isEqualTo("audit-events/0/2"));
        for (String workload : new String[]{"gateway", "guest", "ingestion", "reconciliation"}) {
            denied(login(workload), "INSERT INTO set_aside_events (consumer, topic, partition, record_offset)"
                    + " VALUES ('enrichment', 't', 0, 0)");
        }
    }

    @Test
    void storedProgressAndTheConfirmedTimeOnlyMoveForward() {
        var writer = login("enrichment");
        String progress = "SELECT record_processing_progress('audit-events', 3, ?)";
        assertThat(writer.queryForObject(progress, Long.class, 10L)).isEqualTo(10);
        assertThat(writer.queryForObject(progress, Long.class, 4L)).as("a worker that lost the partition").isEqualTo(10);
        assertThat(writer.queryForObject("SELECT next_offset FROM processing_progress WHERE topic = 'audit-events'"
                + " AND partition = 3", Long.class)).isEqualTo(10);

        String confirm = "SELECT confirm_processing(now() - ? * interval '1 minute') = now() - ? * interval '1 minute'";
        assertThat(writer.queryForObject(confirm, Boolean.class, 5, 5)).isTrue();
        assertThat(jdbc.queryForObject("SELECT through < now() - interval '4 minutes' FROM processing_confirmed", Boolean.class)).isTrue();
        writer.execute("SELECT confirm_processing(now() - interval '1 hour')");
        assertThat(jdbc.queryForObject("SELECT through > now() - interval '6 minutes' FROM processing_confirmed", Boolean.class)).isTrue();

        for (String sql : new String[]{"SELECT confirm_processing(now() + interval '1 minute')", "SELECT confirm_processing(NULL)",
                "SELECT confirm_processing('-infinity')", "SELECT record_processing_progress('audit-events', 3, -1)",
                "SELECT record_processing_interruption(NULL, 'RECORDS_EXPIRED')",
                "SELECT record_processing_interruption('-infinity', 'RECORDS_EXPIRED')",
                "SELECT record_processing_interruption(now() + interval '1 hour', 'RECORDS_EXPIRED')",
                "SELECT record_processing_interruption(now(), 'UNATTRIBUTED_RECORD')",
                "SELECT record_processing_interruption(now(), 'BORED')", "SELECT record_processing_interruption(now(), NULL)"}) {
            assertThatThrownBy(() -> writer.execute(sql)).as(sql).isInstanceOf(DataAccessException.class);
        }
        for (String sql : new String[]{"UPDATE processing_progress SET next_offset = 0", "DELETE FROM processing_progress",
                "INSERT INTO processing_progress VALUES ('t', 0, 0)", "UPDATE processing_confirmed SET through = now()",
                "DELETE FROM processing_interruptions"}) {
            denied(writer, sql);
        }
    }

    /** These describe the deployment, not a customer, and still need a verified customer to be read. */
    @Test
    void deploymentTimesAreReadWithinACustomersScope() {
        var writer = login("enrichment");
        writer.execute("SELECT confirm_processing(now())");
        writer.execute("SELECT purge_expired_events(now() - interval '2 days', 10)");
        for (int attempt = 0; attempt < 2; attempt++) {
            writer.execute("SELECT record_processing_interruption('2026-09-01T00:00:00Z', 'RECORDS_EXPIRED')");
        }
        assertThat(jdbc.queryForObject("SELECT to_at = '2026-09-01T00:05:00Z' FROM processing_interruptions", Boolean.class))
                .as("a source clock may run five minutes ahead of the broker").isTrue();
        for (String workload : new String[]{"guest", "reconciliation"}) {
            var db = onOneConnection(login(workload));
            String confirmed = "SELECT count(through) FROM processing_confirmed";
            String interrupted = "SELECT count(to_at) FROM processing_interruptions WHERE reason = 'RECORDS_EXPIRED'";
            String purged = "SELECT count(purged_before) FROM retention_horizon";
            assertThat(db.queryForObject(confirmed, Long.class)).isZero();
            assertThat(db.queryForObject(purged, Long.class)).isZero();
            scoped(db, "helios-payments", () -> {
                assertThat(db.queryForObject(purged, Long.class)).isOne();
                assertThat(db.queryForObject(confirmed, Long.class)).isOne();
                assertThat(db.queryForObject(interrupted, Long.class)).as("repeating one adds nothing").isOne();
            });
            assertThat(db.queryForObject(confirmed, Long.class)).isZero();
            assertThat(db.queryForObject(interrupted, Long.class)).isZero();
        }
        for (String workload : new String[]{"gateway", "guest", "ingestion", "alerting", "reconciliation"}) {
            var db = login(workload);
            denied(db, "SELECT * FROM processing_progress");
            denied(db, "SELECT record_processing_progress('t', 0, 1)");
            denied(db, "SELECT confirm_processing(now())");
            denied(db, "SELECT record_processing_interruption(now(), 'RECORDS_EXPIRED')");
        }
    }

    private static void scoped(JdbcTemplate db, String customer, Runnable work) {
        new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource())).executeWithoutResult(tx -> {
            db.queryForObject("SELECT set_config('auditflow.customer_id', ?, true)", String.class, customer);
            work.run();
        });
    }

    /** As a pool hands it out: a customer setting that ended leaves an empty string, not null. */
    private static JdbcTemplate onOneConnection(JdbcTemplate db) {
        return new JdbcTemplate(new SingleConnectionDataSource(db.execute((ConnectionCallback<String>) c ->
                c.getMetaData().getURL()), ((DriverManagerDataSource) db.getDataSource()).getUsername(), "runtime", true));
    }

    private static void denied(JdbcTemplate db, String sql) {
        assertThatThrownBy(() -> db.execute(sql)).as(sql)
                .isInstanceOf(DataAccessException.class).rootCause()
                .hasMessageMatching("(?is).*(permission denied|must be owner|must be able to set role).*");
    }

    private JdbcTemplate login(String workload) {
        String username = "runtime_" + workload;
        if (!Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = ?)", Boolean.class, username))) {
            jdbc.execute("CREATE ROLE " + username + " LOGIN PASSWORD 'runtime' IN ROLE auditflow_" + workload);
        }
        String url = jdbc.execute((ConnectionCallback<String>) c -> c.getMetaData().getURL());
        return new JdbcTemplate(new DriverManagerDataSource(url, username, "runtime"));
    }
}

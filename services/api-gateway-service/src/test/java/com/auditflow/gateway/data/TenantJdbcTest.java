package com.auditflow.gateway.data;

import com.auditflow.gateway.DatabaseTest;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * That one customer cannot be shown another's rows, even by a query of
 * ours that is wrong. None of the SQL here says {@code WHERE customer_id}.
 */
class TenantJdbcTest extends DatabaseTest {

    private static final Instant NOW = Instant.now();

    @Autowired
    private TenantJdbc tenant;
    @Autowired
    private PlatformTransactionManager transactions;

    @BeforeEach
    void twoCustomers() {
        for (String customer : List.of("acme", "globex")) {
            insert("customers", "customer_id", customer, "name", customer + " Inc");
            event("evt-1", customer, NOW, "controls", "SOC2:CC6.1", "user_id", "boris");
            insert("alert_rules", "rule_id", "rule-" + customer, "customer_id", customer, "name", "Any");
            insert("alert_history", "alert_id", "alert-" + customer, "customer_id", customer, "event_id", "evt-1");
            insert("access_log", "entry_id", UUID.randomUUID(), "customer_id", customer, "at", NOW, "last_at", NOW,
                    "actor", "someone", "operator", true, "action", "VIEWED", "target", "stats");
            insert("ingestion_sources", "source_id", "shop-" + customer, "customer_id", customer, "kind", "api",
                    "approval_ref", "A");
            insert("source_coverage", "customer_id", customer, "source_id", "shop-" + customer, "span", 1,
                    "claimed_from", NOW, "covered_from", NOW, "covered_to", NOW,
                    "opened_because", "FIRST_ENROLLMENT", "confirmed_at", NOW);
            insert("retired_events", "customer_id", customer, "event_id", "evt-0");
            insert("event_conflicts", "customer_id", customer, "event_id", "evt-1", "occurred_at", NOW,
                    "evidence_key", "customer_id=" + customer + "/e", "evidence_sha256", "a".repeat(64));
            insert("set_aside_events", "consumer", "enrichment", "topic", "audit-events", "topic_id", "a".repeat(22), "partition", 0,
                    "record_offset", customer.length(), "customer_id", customer, "broker_at", NOW);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"customers", "audit_events", "audit_event_counts", "alert_rules", "alert_history", "access_log",
            "ingestion_sources", "source_coverage", "retired_events", "set_aside_events", "event_conflicts"})
    void aQueryThatForgetsTheCustomerStillReturnsOnlyTheirs(String table) {
        String everyone = "SELECT DISTINCT customer_id FROM " + table;

        assertThat(jdbc.queryForList(everyone, String.class)).contains("acme", "globex");
        assertThat(asCustomer("acme", everyone)).containsExactly("acme");
        assertThat(asCustomer("initech", everyone)).isEmpty();
    }

    @Test
    void anotherCustomersRowsCannotBeWrittenEither() {
        assertThatThrownBy(() -> tenant.write("acme", scope -> scope.update(
                "INSERT INTO alert_rules (rule_id, customer_id, name) VALUES ('planted', 'globex', 'x')")))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("row-level security");
        assertThatThrownBy(() -> tenant.write("acme", scope -> scope.update(
                "UPDATE alert_rules SET customer_id = 'globex'")))
                .as("giving a rule away").isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("row-level security");

        assertThat(tenant.<Integer>write("acme", scope -> scope.update("UPDATE alert_rules SET enabled = false"))).isEqualTo(1);
        assertThat(tenant.<Integer>write("acme", scope -> scope.update("DELETE FROM alert_rules"))).isEqualTo(1);
        assertThat(jdbc.queryForList("SELECT rule_id FROM alert_rules WHERE enabled", String.class)).containsExactly("rule-globex");
    }

    /** The evidence, the counts and the log are for reading. Only the pipeline and the gateway itself add to them. */
    @ParameterizedTest
    @ValueSource(strings = {
            "DELETE FROM audit_events", "UPDATE audit_events SET risk_level = 'LOW'",
            "UPDATE audit_event_counts SET n = 0", "DELETE FROM alert_history",
            "UPDATE access_log SET reason = 'nothing to see'", "DELETE FROM access_log",
            "UPDATE customers SET name = 'x'", "UPDATE source_coverage SET covered_to = now()",
            "DELETE FROM source_coverage", "SELECT approval_ref FROM ingestion_sources",
            "SELECT mysql_instance FROM ingestion_sources", "UPDATE ingestion_sources SET retired_at = now()",
            "SELECT * FROM ingestion_credentials", "SELECT evidence_key FROM retired_events",
            "SELECT record_offset FROM set_aside_events", "DELETE FROM set_aside_events",
            "SELECT evidence_key FROM event_conflicts", "SELECT through FROM processing_confirmed", "SELECT id FROM accepted_batches",
            "SELECT * FROM users", "SELECT * FROM flyway_schema_history"})
    void aCustomersScopeOnlyWritesWhereTheApiDoes(String sql) {
        assertThatThrownBy(() -> tenant.write("acme", scope -> {
            scope.execute(sql);
            return null;
        })).isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("permission denied");
    }

    @Test
    void readingCannotWrite() {
        assertThatThrownBy(() -> tenant.read("acme", scope -> scope.update("DELETE FROM alert_rules")))
                .isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("read-only transaction");
    }

    /** The connection goes back to a pool that everybody borrows from. */
    @Test
    void nothingOfTheScopeIsLeftOnTheConnection() {
        String whoAndWhere = """
                SELECT current_user || '/' || coalesce(current_setting('auditflow.customer_id', true), '')
                       || '/' || current_setting('statement_timeout') || '/' || pg_backend_pid()""";
        String before = serviceJdbc.queryForObject(whoAndWhere, String.class);

        String inside = tenant.read("acme", scope -> scope.queryForObject(whoAndWhere, String.class));
        assertThat(inside).startsWith("auditflow_tenant/acme/10s/");
        assertThat(serviceJdbc.queryForObject(whoAndWhere, String.class)).as("after an ordinary read").isEqualTo(before);

        assertThatThrownBy(() -> tenant.write("acme", scope -> {
            throw new IllegalStateException("half way");
        })).hasMessage("half way");
        assertThat(serviceJdbc.queryForObject(whoAndWhere, String.class)).as("after a failure").isEqualTo(before);
        assertThat(before).startsWith("gateway//0/");
        assertThat(inside).as("it was the same connection").endsWith(before.substring(before.lastIndexOf('/')));
    }

    @Test
    void oneConnectionCanChangeCustomersAfterCommitRollbackAndDatabaseOrApplicationFailure() {
        Integer pid = serviceJdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
        String edit = "UPDATE alert_rules SET name = ?";
        assertThat(tenant.<Integer>write("acme", scope -> scope.update(edit, "Committed"))).isOne();
        verifyReuse(pid);

        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            serviceJdbc.execute("SET LOCAL ROLE auditflow_tenant");
            serviceJdbc.execute("SET LOCAL auditflow.customer_id = 'acme'");
            assertThat(serviceJdbc.update(edit, "Rolled back")).isOne();
            status.setRollbackOnly();
        });
        verifyReuse(pid);

        assertThatThrownBy(() -> tenant.write("acme", scope -> {
            assertThat(scope.update(edit, "Database error")).isOne();
            return scope.update("UPDATE alert_rules SET customer_id = 'globex'");
        })).isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining("row-level security");
        verifyReuse(pid);

        assertThatThrownBy(() -> tenant.write("acme", scope -> {
            assertThat(scope.update(edit, "Application error")).isOne();
            throw new IllegalStateException("interrupted");
        })).isInstanceOf(IllegalStateException.class).hasMessage("interrupted");
        verifyReuse(pid);
    }

    private void verifyReuse(Integer pid) {
        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            assertThat(serviceJdbc.queryForObject("SELECT pg_backend_pid()", Integer.class)).isEqualTo(pid);
            assertThat(serviceJdbc.queryForObject("SELECT current_user", String.class)).isEqualTo("gateway");
            serviceJdbc.execute("SET LOCAL ROLE auditflow_tenant");
            assertThat(serviceJdbc.queryForList("SELECT * FROM alert_rules")).isEmpty();
        });
        tenant.read("globex", scope -> {
            assertThat(scope.queryForObject("SELECT pg_backend_pid()", Integer.class)).isEqualTo(pid);
            assertThat(scope.queryForList("SELECT rule_id, name FROM alert_rules"))
                    .singleElement().satisfies(row -> assertThat(row)
                            .containsEntry("rule_id", "rule-globex").containsEntry("name", "Any"));
            return null;
        });
        assertThat(asCustomer("acme", "SELECT name FROM alert_rules")).containsExactly("Committed");
    }

    @Test
    void operationsKeptForLaterDoNotWork() {
        AtomicReference<JdbcOperations> kept = new AtomicReference<>();
        tenant.read("acme", scope -> {
            kept.set(scope);
            return null;
        });

        assertThatThrownBy(() -> kept.get().queryForList("SELECT customer_id FROM audit_events", String.class))
                .isInstanceOf(DataAccessException.class);
    }

    @Test
    void aScopeCannotBeOpenedInsideAnotherOne() {
        assertThatThrownBy(() -> tenant.read("acme", scope -> tenant.read("globex", inner -> null)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new TransactionTemplate(transactions).execute(status -> tenant.read("acme", scope -> null)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aReadSeesOneSnapshot() {
        List<Integer> counts = tenant.read("acme", scope -> {
            Integer first = scope.queryForObject("SELECT count(*) FROM audit_events", Integer.class);
            jdbcOnAnotherConnection(() -> event("evt-2", "acme", NOW));
            return List.of(first, scope.queryForObject("SELECT count(*) FROM audit_events", Integer.class));
        });

        assertThat(counts).containsExactly(1, 1);
        assertThat(tenant.<Integer>read("acme", scope -> scope.queryForObject("SELECT count(*) FROM audit_events", Integer.class)))
                .isEqualTo(2);
    }

    @Test
    void aSlowStatementIsStopped() {
        TenantJdbc impatient = new TenantJdbc(serviceJdbc, transactions, Duration.ofMillis(100), Duration.ofSeconds(30));

        assertThatThrownBy(() -> impatient.read("acme", scope -> scope.queryForList("SELECT pg_sleep(20)")))
                .isInstanceOf(QueryTimeoutException.class);
    }

    @Test
    void aTransactionThatIsLeftIdleLosesItsConnectionAndThePoolRecovers() {
        TenantJdbc impatient = new TenantJdbc(serviceJdbc, transactions, Duration.ofSeconds(10), Duration.ofMillis(100));

        assertThatThrownBy(() -> impatient.read("acme", scope -> {
            sleep(400);
            return scope.queryForList("SELECT 1");
        })).isInstanceOf(RuntimeException.class);
        assertThat(tenant.<Integer>read("acme", scope -> scope.queryForObject("SELECT 1", Integer.class))).isEqualTo(1);
    }

    /** Alerting needs the rules to record alerts of this customer, and others wait behind them. */
    @Test
    void aWriteThatStandsStillReleasesARuleAfterTenSeconds() throws Exception {
        TenantJdbc patient = new TenantJdbc(serviceJdbc, transactions, Duration.ofSeconds(10), Duration.ofSeconds(30));
        jdbc.update("INSERT INTO alert_rules (rule_id, customer_id, name) VALUES ('held', 'acme', 'Held')");
        CountDownLatch locked = new CountDownLatch(1), over = new CountDownLatch(1);
        CompletableFuture<Void> still = CompletableFuture.runAsync(() -> patient.write("acme", scope -> {
            scope.update("UPDATE alert_rules SET name = 'Changed' WHERE rule_id = 'held' AND customer_id = 'acme'");
            locked.countDown();
            try {
                return over.await(1, TimeUnit.MINUTES);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }));
        try {
            assertThat(locked.await(10, TimeUnit.SECONDS)).isTrue();
            Instant start = Instant.now();
            jdbc.queryForList("SELECT rule_id FROM alert_rules WHERE rule_id = 'held' FOR NO KEY UPDATE");
            assertThat(Duration.between(start, Instant.now())).isLessThan(Duration.ofSeconds(15));
        } finally {
            over.countDown();
        }
        assertThat(still.handle((done, lost) -> lost != null).get(10, TimeUnit.SECONDS)).as("its change is gone").isTrue();
        assertThat(jdbc.queryForObject("SELECT name FROM alert_rules WHERE rule_id = 'held'", String.class)).isEqualTo("Held");
    }

    /** PostgreSQL waits for the rest of a statement without any limit, so another copy has to end it. */
    @Test
    void aCopyThatStopsInTheMiddleOfAStatementReleasesWhatItHasLocked() throws Exception {
        jdbc.execute("CREATE TABLE unfinished (id int); GRANT INSERT, SELECT ON unfinished TO gateway");
        String url = ((HikariDataSource) serviceJdbc.getDataSource()).getJdbcUrl();
        try (Connection still = DriverManager.getConnection(url, "gateway", "restricted")) {
            still.setAutoCommit(false);
            try (var statement = still.createStatement()) {
                statement.execute("LOCK TABLE unfinished IN ROW EXCLUSIVE MODE");
            }
            // The server now waits for the rows, as it would for the rest of a statement
            still.unwrap(PGConnection.class).getCopyAPI().copyIn("COPY unfinished FROM STDIN");
            Instant start = Instant.now();
            try {
                jdbc.execute("SET lock_timeout = '30s'; ALTER TABLE unfinished ADD COLUMN free int");
            } finally {
                // The driver would wait for the end of the statement too
                still.abort(Runnable::run);
            }
            assertThat(Duration.between(start, Instant.now())).isLessThan(Duration.ofSeconds(20));
        } finally {
            jdbc.execute("DROP TABLE unfinished");
        }
    }

    /**
     * Under row-level security a condition may only use an index when its
     * operator is known not to leak, and not all of them are. So these are
     * the plans as the customer's role gets them.
     */
    @Test
    void theListsStillReadTheirIndexesInOrder() {
        jdbc.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, risk_level)
                SELECT 'e-' || i, 'customer-' || i % 50, now() - i * interval '1 minute', 'AUTH_EVENT',
                       CASE WHEN i % 1000 = 0 THEN 'CRITICAL' ELSE 'LOW' END
                FROM generate_series(1, 10000) i""");
        jdbc.update("""
                INSERT INTO alert_history (alert_id, event_id, customer_id, triggered_at)
                SELECT 'a-' || i, 'e-' || i, 'customer-' || i % 50, now() - i * interval '1 minute'
                FROM generate_series(1, 10000) i""");
        jdbc.execute("ANALYZE audit_events, alert_history");

        assertThat(plan("""
                SELECT event_id FROM audit_events WHERE customer_id = 'customer-0'
                ORDER BY occurred_at DESC, event_id DESC LIMIT 50"""))
                .as("the first page").contains("idx_audit_events_newest").doesNotContain("Seq Scan", "Bitmap");
        assertThat(plan("""
                SELECT event_id FROM audit_events WHERE customer_id = 'customer-0'
                AND (occurred_at, event_id) < (now() - interval '1 day', 'e-7')
                ORDER BY occurred_at DESC, event_id DESC LIMIT 50"""))
                .as("the next page starts where the last one ended")
                .contains("idx_audit_events_newest", "ROW(occurred_at").doesNotContain("Seq Scan", "Bitmap");
        assertThat(plan("""
                SELECT event_id FROM audit_events WHERE customer_id = 'customer-0'
                AND occurred_at >= now() - interval '1 day' AND occurred_at < now() ORDER BY occurred_at, event_id"""))
                .as("a report finds its period").contains("idx_audit_events_newest").doesNotContain("Seq Scan");
        assertThat(plan("""
                SELECT event_id FROM audit_events WHERE customer_id = 'customer-0' AND risk_level = 'CRITICAL'
                ORDER BY occurred_at DESC, event_id DESC LIMIT 50"""))
                .as("rare and important").contains("idx_audit_events_customer_serious").doesNotContain("Seq Scan");
        assertThat(plan("""
                SELECT alert_id FROM alert_history WHERE customer_id = 'customer-0'
                ORDER BY triggered_at DESC, alert_id DESC LIMIT 50"""))
                .contains("idx_alert_history_newest").doesNotContain("Seq Scan", "Bitmap");
    }

    private String plan(String sql) {
        return String.join("\n", asCustomer("customer-0", "EXPLAIN " + sql));
    }

    private List<String> asCustomer(String customer, String sql) {
        return tenant.read(customer, scope -> scope.queryForList(sql, String.class));
    }

    private static void jdbcOnAnotherConnection(Runnable work) {
        Thread thread = new Thread(work);
        thread.start();
        try {
            thread.join();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}

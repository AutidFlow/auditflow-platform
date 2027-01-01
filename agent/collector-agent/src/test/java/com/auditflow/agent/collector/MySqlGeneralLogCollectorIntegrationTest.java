package com.auditflow.agent.collector;

import com.auditflow.agent.SourceBinding;
import com.auditflow.common.model.AuditEvent;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

@Testcontainers(disabledWithoutDocker = true)
class MySqlGeneralLogCollectorIntegrationTest {

    @Container
    static final MySQLContainer MYSQL = new MySQLContainer("mysql:9")
            .withDatabaseName("resistance").withUsername("test").withPassword("test")
            .withConfigurationOverride("mysql-conf");

    private static SingleConnectionDataSource root;
    private static SingleConnectionDataSource reader;
    private static JdbcTemplate db;

    @TempDir
    Path directory;

    @BeforeAll
    static void connect() throws java.sql.SQLException {
        String url = MYSQL.getJdbcUrl().replace("/resistance", "/mysql");
        root = new SingleConnectionDataSource(url, "root", "test", true);
        db = new JdbcTemplate(root);
        db.execute("CREATE USER agent IDENTIFIED BY 'read-only'");
        db.execute("GRANT SELECT ON mysql.general_log TO agent");
        reader = new SingleConnectionDataSource(url, "agent", "read-only", true);
        reader.getConnection().setReadOnly(true);
    }

    @AfterAll
    static void close() {
        if (reader != null) {
            reader.destroy();
        }
        if (root != null) {
            root.destroy();
        }
    }

    @BeforeEach
    void resetLog() {
        db.execute("SET GLOBAL general_log = ON");
        db.execute("TRUNCATE TABLE mysql.general_log");
    }

    private MySqlGeneralLogCollector collector(int batchSize, Duration lookback) {
        return new MySqlGeneralLogCollector(reader, new SourceBinding("resistance", "orders", instance()),
                "resistance-mysql", batchSize,
                directory.resolve("agent.checkpoint").toString(), lookback, Optional::empty);
    }

    private static String instance() {
        return db.queryForObject("SELECT @@global.server_uuid", String.class);
    }

    @Test
    void localCollectionChecksTheSyntheticCustomerAndInstanceBeforeEveryPage() throws Exception {
        var file = directory.resolve("agent.checkpoint");
        var local = new MySqlGeneralLogCollector(reader, new SourceBinding("resistance", "synthetic", null),
                "orders", 500, file.toString(), Duration.ZERO, Optional::empty);
        assertThatIllegalStateException().isThrownBy(local::collect);
        db.execute("CREATE DATABASE auditflow_fixture");
        db.execute("CREATE TABLE auditflow_fixture.synthetic_source (customer_id VARCHAR(64), mysql_instance CHAR(36))");
        db.execute("GRANT SELECT ON auditflow_fixture.synthetic_source TO agent");
        db.execute("INSERT INTO auditflow_fixture.synthetic_source VALUES ('other', @@global.server_uuid)");
        assertThatIllegalStateException().isThrownBy(local::collect);
        db.execute("UPDATE auditflow_fixture.synthetic_source SET customer_id='resistance', mysql_instance=UUID()");
        assertThatIllegalStateException().isThrownBy(local::collect);
        assertThat(file).doesNotExist();
        assertThat(logReads()).isZero();

        db.execute("UPDATE auditflow_fixture.synthetic_source SET mysql_instance=@@global.server_uuid");
        db.execute("INSERT INTO auditflow_fixture.synthetic_source VALUES ('resistance', @@global.server_uuid)");
        assertThatIllegalStateException().isThrownBy(local::collect);
        assertThat(logReads()).isZero();
        db.execute("DELETE FROM auditflow_fixture.synthetic_source LIMIT 1");
        drain(local);
        db.execute("SELECT 'private' AS fixture_probe");
        assertThat(drain(local)).anySatisfy(event -> {
            assertThat(event.getQuery()).isEqualTo("SELECT ? AS fixture_probe");
            assertThat(event.getSourceId()).isEqualTo("synthetic");
        });
        String approved = Files.readString(file);
        int reads = logReads();
        assertThat(reads).isPositive();
        db.execute("DELETE FROM auditflow_fixture.synthetic_source");
        db.execute("SELECT 'private' AS after_removal");
        assertThatIllegalStateException().isThrownBy(local::collect);
        local.commit();
        assertThat(logReads()).isEqualTo(reads);
        assertThat(Files.readString(file)).isEqualTo(approved);
    }

    private static int logReads() {
        return db.queryForObject("""
                SELECT count(*) FROM mysql.general_log WHERE user_host LIKE 'agent[%'
                  AND CONVERT(argument USING utf8mb4) LIKE '%FROM mysql.general_log%'
                """, Integer.class);
    }

    @Test
    void aNewServerOrReassignedSourceCannotReadOrAdvanceAnExistingCheckpoint() throws Exception {
        drain(collector(500, Duration.ZERO));
        var file = directory.resolve("agent.checkpoint");
        String before = Files.readString(file);
        db.execute("SELECT 'secret' AS pending_marker");
        for (SourceBinding unapproved : List.of(
                new SourceBinding("resistance", "orders", "00000000-0000-0000-0000-000000000000"),
                new SourceBinding("other", "orders", instance()),
                new SourceBinding("resistance", "other-source", instance()))) {
            var changed = new MySqlGeneralLogCollector(reader, unapproved, "mysql", 10, file.toString(), Duration.ZERO, Optional::empty);
            assertThatIllegalStateException().isThrownBy(changed::collect);
            changed.commit();
            assertThat(Files.readString(file)).isEqualTo(before);
        }
        assertThat(drain(collector(500, Duration.ZERO))).anySatisfy(event -> {
            assertThat(event.getQuery()).contains("pending_marker").doesNotContain("secret");
            assertThat(event.getSourceId()).isEqualTo("orders");
        });
    }

    private static List<AuditEvent> drain(MySqlGeneralLogCollector collector) {
        List<AuditEvent> events = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            events.addAll(collector.collect());
            collector.commit();
            if (!collector.isBehind()) {
                return events;
            }
        }
        throw new AssertionError("collector did not drain the backlog");
    }

    @Test
    void collectsAndRedactsAStatementFromTheGeneralLog() {
        var collector = collector(500, Duration.ZERO);
        drain(collector);
        db.execute("CREATE TABLE IF NOT EXISTS resistance.user_account (email VARCHAR(255))");
        db.execute("SELECT * FROM resistance.user_account WHERE email = 'private@example.com'");
        assertThat(drain(collector)).anySatisfy(event -> {
            assertThat(event.getQuery()).contains("user_account", "email = ?").doesNotContain("private");
            assertThat(event.getCustomerId()).isEqualTo("resistance");
            assertThat(event.getAction()).isEqualTo("SELECT");
            assertThat(event.getIpAddress()).isNotBlank();
        });
    }

    @Test
    void checkpointHoldsUntilCommittedAndSurvivesRestart() {
        var first = collector(500, Duration.ZERO);
        drain(first);
        db.execute("SELECT 'private' AS retry_probe");
        var events = first.collect();
        assertThat(events).anyMatch(event -> event.getQuery() != null && event.getQuery().contains("retry_probe"));
        assertThat(first.collect()).containsExactlyElementsOf(events);

        // No commit. A new process reads the same rows even though they are before its startup time.
        var restarted = collector(500, Duration.ZERO);
        assertThat(drain(restarted)).containsExactlyElementsOf(events);
        assertThat(drain(collector(500, Duration.ofHours(1)))).isEmpty();
    }

    /** One that needs too much memory would stop the collector at its row again and again. Anybody can send one. */
    @Test
    void severalOfTheLongestStatementsFitIntoOnePage() {
        long longest = Runtime.getRuntime().maxMemory() / 16;
        db.execute("SET GLOBAL general_log = OFF");
        try {
            db.execute("CREATE TABLE mysql.long_log LIKE mysql.general_log");
            // all of it is code, and a character that is not latin1 doubles what a text takes
            for (String end : List.of("a.b FROM sql_log_off", "a.b FROM sql_log_off", "a.b INTO @v FROM sql_log_off", "\u00ff.b" + ", a.b".repeat(20))) {
                db.update("INSERT INTO mysql.long_log SELECT NOW(6), 'root[root] @ localhost []', 7, 1, 'Query', CONCAT("
                        + "CAST('SELECT \u540d.b, ' AS BINARY), REPEAT('a.b, ', ?), CAST(CONVERT(? USING latin1) AS BINARY))", longest / 5 - 10, end);
            }
            db.execute("RENAME TABLE mysql.general_log TO mysql.replaced_log, mysql.long_log TO mysql.general_log");
            db.execute("DROP TABLE mysql.replaced_log");
        } finally {
            db.execute("SET GLOBAL general_log = ON");
        }
        assertThat(drain(collector(500, Duration.ofDays(1)))).filteredOn(event -> event.getQuery() != null
                        && event.getQuery().startsWith("SELECT \u540d.b, a.b")).extracting(AuditEvent::getAction)
                .containsExactly("SELECT", "SELECT", "AUDIT_CONFIG_CHANGE", "SELECT");
    }

    @Test
    void aLoginThatShowsItsSuccessInALaterPageIsConfirmedOnceEvenAfterARestart() throws Exception {
        drain(collector(500, Duration.ZERO));
        String url = MYSQL.getJdbcUrl();
        try (var client = java.sql.DriverManager.getConnection(url, "test", "test")) {
            // Leave only the first row of this session in the log, as for a client that connects and waits
            long session = idOf(client);
            keepOnlyTheLoginOf(session);
            List<AuditEvent> login = drain(collector(500, Duration.ZERO));
            assertThat(actions(login)).containsOnlyOnce("LOGIN_ATTEMPT").doesNotContain("LOGIN_SUCCESS");
            assertThat(drain(collector(500, Duration.ZERO))).extracting(AuditEvent::getAction)
                    .doesNotContain("LOGIN_SUCCESS");

            client.createStatement().execute("SELECT 1 AS first_use");
            var confirming = collector(500, Duration.ZERO);
            List<AuditEvent> use = confirming.collect();
            assertThat(actions(use)).containsSubsequence("LOGIN_SUCCESS", "SELECT").containsOnlyOnce("LOGIN_SUCCESS");
            AuditEvent success = use.stream().filter(e -> "LOGIN_SUCCESS".equals(e.getAction())).findFirst().orElseThrow();
            assertThat(success.getUserId()).isEqualTo("test");
            assertThat(login).extracting(AuditEvent::getEventId).doesNotContain(success.getEventId());

            // Not committed: a new process says the same again, and after the commit nothing more
            var again = collector(500, Duration.ZERO);
            assertThat(again.collect()).containsExactlyElementsOf(use);
            again.commit();
            client.createStatement().execute("SELECT 1 AS second_use");
            assertThat(actions(drain(collector(500, Duration.ZERO)))).contains("SELECT").doesNotContain("LOGIN_SUCCESS");
        }
    }

    @Test
    void aLogThatWasReplacedProvesNothingAboutTheLoginsBeforeIt() throws Exception {
        drain(collector(500, Duration.ZERO));
        try (var client = java.sql.DriverManager.getConnection(MYSQL.getJdbcUrl(), "test", "test")) {
            keepOnlyTheLoginOf(idOf(client));
            assertThat(actions(drain(collector(500, Duration.ZERO)))).contains("LOGIN_ATTEMPT");
            db.execute("TRUNCATE TABLE mysql.general_log");
            client.createStatement().execute("SELECT 1 AS after_replacement");
            // What is in the new table can be older than the login, and of another session with its number
            assertThat(actions(drain(collector(500, Duration.ZERO)))).contains("SELECT", "AUDIT_CONFIG_CHANGE")
                    .doesNotContain("LOGIN_SUCCESS");
        }
    }

    @Test
    void aLoginThatADatabaseRefusedNeverLooksLikeASuccess() {
        var collector = collector(1, Duration.ZERO);
        drain(collector);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                java.sql.DriverManager.getConnection(MYSQL.getJdbcUrl(), "agent", "read-only"))
                .hasMessageContaining("Access denied");
        db.execute("SELECT 1 AS after_refusal");
        List<AuditEvent> events = drain(collector);
        assertThat(events).filteredOn(event -> event.getUserId().equals("agent"))
                .extracting(AuditEvent::getAction).contains("LOGIN_FAILURE").doesNotContain("LOGIN_SUCCESS");
        assertThat(events).extracting(AuditEvent::getQuery).contains("SELECT ? AS after_refusal");
        assertThat(db.queryForList("SELECT command_type FROM mysql.general_log WHERE CONVERT(argument USING utf8mb4) "
                + "LIKE 'Access denied%'", String.class)).isNotEmpty();
    }

    private static List<String> actions(List<AuditEvent> events) {
        return events.stream().map(AuditEvent::getAction).toList();
    }

    private static long idOf(java.sql.Connection client) throws java.sql.SQLException {
        try (var row = client.createStatement().executeQuery("SELECT CONNECTION_ID()")) {
            row.next();
            return row.getLong(1);
        }
    }

    /** A log table takes no DELETE, so it is swapped for a copy without the other rows. */
    private static void keepOnlyTheLoginOf(long session) {
        db.execute("SET GLOBAL general_log = OFF");
        try {
            db.execute("CREATE TABLE mysql.general_log_login LIKE mysql.general_log");
            db.execute("INSERT INTO mysql.general_log_login SELECT * FROM mysql.general_log "
                    + "WHERE thread_id = " + session + " AND command_type = 'Connect'");
            db.execute("RENAME TABLE mysql.general_log TO mysql.general_log_old, mysql.general_log_login TO mysql.general_log");
            db.execute("DROP TABLE mysql.general_log_old");
        } finally {
            db.execute("SET GLOBAL general_log = ON");
        }
    }

    @Test
    void everyStatementInABacklogLargerThanOneBatchIsCollectedExactlyOnce() {
        var collector = collector(8, Duration.ZERO);
        drain(collector);
        for (int i = 0; i < 25; i++) {
            db.execute("SET autocommit = 1");
        }
        for (int i = 0; i < 23; i++) {
            // A projected name survives redaction. Comments are private and must disappear.
            db.execute("SELECT 1 AS gap_probe_" + i);
        }
        var events = drain(collector);
        assertThat(events).extracting(AuditEvent::getEventId).doesNotHaveDuplicates();
        assertThat(events).hasSize(23);
        for (int i = 0; i < 23; i++) {
            assertThat(events.get(i).getQuery()).isEqualTo("SELECT ? AS gap_probe_" + i);
        }
    }

    @Test
    void aRestartDoesNotSkipRowsLoggedWhileDown() {
        db.execute("SELECT 1 AS before_start");
        var first = collector(500, Duration.ZERO);
        assertThat(drain(first)).extracting(AuditEvent::getQuery).isEmpty();

        db.execute("SELECT 1 AS while_down_1");
        db.execute("SELECT 1 AS while_down_2");
        assertThat(drain(collector(500, Duration.ofHours(1)))).extracting(AuditEvent::getQuery)
                .containsExactly("SELECT ? AS while_down_1", "SELECT ? AS while_down_2");
    }

    @Test
    void firstRunCanLookBackButUnboundLegacyCheckpointsNeedReconciliation() throws Exception {
        db.execute("SELECT 1 AS recent_marker");
        var withLookback = collector(500, Duration.ofHours(1));
        assertThat(withLookback.collect()).extracting(AuditEvent::getQuery).contains("SELECT ? AS recent_marker");
        Files.writeString(directory.resolve("agent.checkpoint"), """
                {"since":"2020-01-01T00:00:00Z","sinceThreadId":1,"seenAtBoundary":[]}
                """);
        assertThatIllegalStateException().isThrownBy(() -> collector(500, Duration.ZERO).collect());
    }

    @Test
    void changingOrTruncatingTheLogCannotSilentlyEndCoverage() {
        var collector = collector(500, Duration.ZERO);
        drain(collector);
        try {
            db.execute("SET GLOBAL general_log = OFF");
            assertThat(drain(collector)).extracting(AuditEvent::getAction).contains("AUDIT_CONFIG_CHANGE");
            assertThat(drain(collector)).isEmpty();
        } finally {
            db.execute("SET GLOBAL general_log = ON");
        }
        assertThat(drain(collector)).extracting(AuditEvent::getAction).contains("AUDIT_CONFIG_CHANGE");
        db.execute("TRUNCATE TABLE mysql.general_log");
        db.execute("SELECT 1 AS after_truncate");
        var events = drain(collector);
        assertThat(events).extracting(AuditEvent::getQuery).contains("SELECT ? AS after_truncate");
        assertThat(events).extracting(AuditEvent::getAction).contains("AUDIT_CONFIG_CHANGE");
    }

    @Test
    void invalidTenantFailsAtStartup() {
        assertThatIllegalStateException().isThrownBy(() ->
                new SourceBinding("../other", "orders", instance()));
    }
}

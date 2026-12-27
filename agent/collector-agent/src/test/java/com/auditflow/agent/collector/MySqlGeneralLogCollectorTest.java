package com.auditflow.agent.collector;

import com.auditflow.agent.collector.LogRow.Cut;
import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.sql.SqlRedactor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class MySqlGeneralLogCollectorTest {

    private static final Instant NOW = Instant.parse("2026-08-31T12:00:00Z");

    private static LogInterpreter interpreter() {
        return new LogInterpreter(() -> AuditEvent.builder().customerId("resistance").resource("resistance-mysql"));
    }

    private static LogRow row(String command, String text) {
        return new LogRow(LogRow.id(NOW, 42, text), NOW, "springstudent[springstudent] @ localhost [127.0.0.1]",
                42, false, command, text, Cut.NO, false);
    }

    @Test
    void mapsALogRowToARedactedEvent() {
        var rows = interpreter();
        rows.add(row("Query", "SELECT * FROM job_application WHERE owner_account_id = 7"));
        AuditEvent event = rows.events().get(0);
        assertThat(event.getType()).isEqualTo(EventType.DATABASE_QUERY);
        assertThat(event.getCustomerId()).isEqualTo("resistance");
        assertThat(event.getUserId()).isEqualTo("springstudent");
        assertThat(event.getIpAddress()).isEqualTo("127.0.0.1");
        assertThat(event.getResource()).isEqualTo("resistance-mysql");
        assertThat(event.getAction()).isEqualTo("SELECT");
        assertThat(event.getQuery()).isEqualTo("SELECT * FROM job_application WHERE owner_account_id = ?");
        assertThat(event.getRawLog()).isNull();
        assertThat(event.getEventId()).startsWith("mysql-");
    }

    @Test
    void eventIdIsDeterministicForTheSameRow() {
        assertThat(LogRow.id(NOW, 1, "SELECT 1")).isEqualTo(LogRow.id(NOW, 1, "SELECT 1"))
                .isNotEqualTo(LogRow.id(NOW, 2, "SELECT 1"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"SET autocommit=1", "SHOW VARIABLES", "select @@session.tx_isolation", "USE app",
            "SET NAMES utf8", "SHOW WARNINGS", "", "/* comment */"})
    void dropsOnlyKnownChatter(String statement) {
        assertThat(StatementClassifier.classify(statement, Cut.NO)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT MAX(event_time) FROM mysql.general_log", "SELECT * FROM information_schema.tables",
            "SELECT @@a FROM users", "SET @x = (SELECT id FROM users)", "SELECT /* general_log */ * FROM orders"})
    void aSensitiveReadCannotDisappearBecauseOfItsText(String statement) {
        assertThat(StatementClassifier.classify(statement, Cut.NO)).isPresent();
    }

    @ParameterizedTest
    @ValueSource(strings = {"SET GLOBAL general_log='OFF'", "TRUNCATE TABLE mysql.general_log",
            "SET @@session.sql_log_off = 1", "SET PERSIST log_output = 'FILE'", "DROP TABLE mysql.general_log",
            "DELETE FROM mysql.general_log", "RENAME TABLE mysql.general_log TO mysql.other",
            "ALTER TABLE mysql.general_log ENGINE=CSV", "SET GLOBAL general_log_file = '/tmp/log'"})
    void detectsChangesToAuditSettings(String statement) {
        var finding = StatementClassifier.classify(statement, Cut.NO).orElseThrow();
        assertThat(finding.type()).isEqualTo(EventType.PERMISSION_CHANGE);
        assertThat(finding.action()).isEqualTo("AUDIT_CONFIG_CHANGE");
    }

    @Test
    void onlyAStatementThatCanSetSqlLogOffTakesASessionOutOfTheLog() {
        for (String statement : List.of("SET sql_log_off = 1", "SET @p='C:\\', @@session.sql_log_off=1",
                "SELECT 1; SET LOCAL SQL_LOG_OFF=1", "CREATE PROCEDURE p() SET sql_log_off=1")) {
            assertThat(StatementClassifier.classify(statement, Cut.NO).orElseThrow().silence()).as(statement).isTrue();
        }
        for (String statement : List.of("SET GLOBAL general_log = 0", "SELECT @@sql_log_off FROM t",
                "SELECT 'SET sql_log_off = 1' FROM t", "UPDATE t SET note = 'sql_log_off'")) {
            assertThat(StatementClassifier.classify(statement, Cut.NO).orElseThrow().silence()).as(statement).isFalse();
        }
    }

    @Test
    void whatOnlyDefinesARoutineIsNotOverWithARestart() {
        for (String statement : List.of("CREATE PROCEDURE p() SET sql_log_off=1", "ALTER EVENT e DO SET @@sql_log_off = 1",
                "/*!50003 CREATE*/ /*!50017 DEFINER=`a`@`b`*/ /*!50003 TRIGGER t BEFORE INSERT ON x FOR EACH ROW SET sql_log_off=1 */",
                "CREATE FUNCTION f() RETURNS INT BEGIN SET @s = 'SET sql_log_off = 1'; PREPARE s FROM @s; RETURN 1; END",
                "SELECT 1; CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO SET sql_log_off=1")) {
            var finding = StatementClassifier.classify(statement, Cut.NO).orElseThrow();
            assertThat(finding.lasting() && finding.silence()).as(statement).isTrue();
        }
        for (String statement : List.of("SET sql_log_off = 1", "CREATE TABLE sql_log_off (id INT)",
                "INSERT INTO notes VALUES ('CREATE PROCEDURE p() SET sql_log_off=1')", "CREATE PROCEDURE p() SELECT 1")) {
            assertThat(StatementClassifier.classify(statement, Cut.NO).orElseThrow().lasting()).as(statement).isFalse();
        }
    }

    /** Whatever is visible, those who saw all of it decide. */
    @Test
    void aStatementThatWasCutOffIsNeverChatter() {
        for (String statement : List.of("SET autocommit=1      ", "SET autocommit=1 /* padding", "/* padding */",
                "INSERT INTO t VALUES ('it\\'s'), ('a; b CREATE", "CREATE PROCEDURE p() SET sql_log_off = 1; ")) {
            for (Cut cut : List.of(Cut.HARMLESS, Cut.SILENCING, Cut.LASTING)) {
                var finding = StatementClassifier.classify(statement, cut).orElseThrow();
                assertThat(finding.silence()).as(statement).isEqualTo(cut != Cut.HARMLESS);
                assertThat(finding.lasting()).as(statement).isEqualTo(cut == Cut.LASTING);
            }
        }
        assertThat(StatementClassifier.classify("/* padding */", Cut.HARMLESS).orElseThrow().query()).isNull();
    }

    /** The log keeps less than 16 MB. What is visible of the rest decides whether a restart is enough. */
    @Test
    void whatTheLogCutOffCanDefineARoutineUnlessItIsKnownToBeSomethingElse() {
        for (String statement : List.of("CREATE   ", "create /* TABLE ", "ALTER /* x */ -- VIEW", "/* CREATE TABLE t */", "",
                "/* padding", "SELECT 1; CREATE /* TABLE", "SELECT 1;  ", "SELECT 1; CREA", "CREATE DEFINER=user@localhost /*",
                "CREATE DEFINER = `table`@`index` /*", "CREATE DEFINER=view /*", "CREATE AGGREGATE /*", "/*!50003 CREATE*/ /* TABLE",
                "SELECT " + "a, ".repeat(2_000) + "b; CREATE /*", "CREATE TABLE t (a INT); ALTER /*",
                // code for one version of the server, and a comment for another
                "CREATE /*!99999 TABLE */ /* padding", "/*!99999 SELECT */ CREATE /* padding", "CREATE /*M! TABLE */ /* padding")) {
            var finding = StatementClassifier.classify(statement, Cut.UNKNOWN).orElseThrow();
            assertThat(finding.lasting() && finding.silence()).as(statement).isTrue();
        }
        for (String statement : List.of("INSERT INTO notes VALUES ('; CREATE ", "INSERT INTO notes VALUES (1) /* ; CREATE ",
                "INSERT INTO notes VALUES ('/*!99999 a */', '/*M! ", "INSERT INTO `/*!` VALUES (1) -- /*! ",
                "INSERT INTO notes VALUES ('it\\'s; CREATE ", "SELECT 1; SET @x = 1 ", "UPDATE created SET alter_at = ",
                "CREATE TABLE t (a INT", "create temporary table t (", "CREATE UNIQUE INDEX i ON t (", "ALTER TABLE t ADD EVENT_ID",
                "CREATE USER a IDENTIFIED BY '", "ALTER DATABASE d /*", "CREATE OR REPLACE VIEW v AS SELECT ",
                "CREATE ALGORITHM=MERGE DEFINER=`a`@`b` SQL SECURITY DEFINER VIEW v AS ", "CREATE DEFINER='a'@'%' VIEW v AS ")) {
            var finding = StatementClassifier.classify(statement, Cut.UNKNOWN).orElseThrow();
            assertThat(finding.silence()).as(statement).isTrue();
            assertThat(finding.lasting()).as(statement).isFalse();
        }
    }

    private static LogRow login(String command, String userHost, String text, int second) {
        Instant time = NOW.plusSeconds(second);
        return new LogRow(LogRow.id(time, 42, text), time, userHost, 42, false, command, text, Cut.NO, false);
    }

    /** A page can end after any row, and another one when the log is read again. */
    @Test
    void whatAnEventSaysDoesNotDependOnThePageItsRowIsOn() {
        LogRow attempt = login("Connect", "[app] @ localhost []", "app@localhost on shop using Socket", 0);
        LogRow anonymous = login("Connect", "", "", 0);
        LogRow refused = login("Init DB", "app[app] @ localhost []", "Access denied for user 'app'@'%' to database 'shop'", 1);
        for (List<LogRow> log : List.of(List.of(attempt, login("Query", "account[app] @ localhost []", "SELECT 1 FROM t", 1)),
                List.of(attempt, refused), List.of(anonymous, login("Quit", "[late] @ localhost [::1]", "", 1)),
                List.of(attempt, login("Connect", "[app] @ localhost []", "Access denied for user 'app'@'localhost'", 1)))) {
            List<AuditEvent> events = new ArrayList<>(read(log));
            log.forEach(row -> events.addAll(read(List.of(row))));
            assertThat(events.stream().map(MySqlGeneralLogCollectorTest::said).distinct().map(said -> said.get(0)))
                    .as(log.toString()).doesNotHaveDuplicates();
        }
    }

    private static List<AuditEvent> read(List<LogRow> page) {
        var rows = interpreter();
        page.forEach(rows::add);
        return rows.events();
    }

    private static List<Object> said(AuditEvent event) {
        return Arrays.asList(event.getEventId(), event.getAction(), event.getType(), event.getUserId(), event.getIpAddress(),
                event.getTimestamp());
    }

    @ParameterizedTest
    @ValueSource(strings = {"GRANT SELECT ON app.* TO joe", "CREATE USER jane IDENTIFIED BY 'private'",
            "REVOKE SELECT ON app.* FROM joe", "SET ROLE admin", "SET PASSWORD = 'private'", "DROP ROLE old"})
    void identifiesPermissionChanges(String statement) {
        var finding = StatementClassifier.classify(statement, Cut.NO).orElseThrow();
        assertThat(finding.type()).isEqualTo(EventType.PERMISSION_CHANGE);
        assertThat(finding.query()).doesNotContain("private");
    }

    @Test
    void aPreparedStatementIsReportedOnlyWhenExecuted() {
        var rows = interpreter();
        rows.add(row("Prepare", "SELECT * FROM t INTO OUTFILE ?"));
        rows.add(row("Execute", "SELECT * FROM t INTO OUTFILE 'private'"));
        assertThat(rows.events()).singleElement().satisfies(event -> {
            assertThat(event.getType()).isEqualTo(EventType.DATA_EXPORT);
            assertThat(event.getQuery()).doesNotContain("private");
        });
    }

    @Test
    void withholdingAnAmbiguousSuffixKeepsTheCollectorsConservativeJudgment() {
        var rows = interpreter();
        rows.add(row("Query", "SELECT 'a\\'b' INTO OUTFILE 'private_marker'"));
        rows.add(row("Query", "SET @path='C:\\', @@session.sql_log_off=1"));
        rows.add(row("Query", "GRANT SELECT ON t TO 'a\\'b'"));
        rows.add(row("Query", "SELECT 'C:\\\\OUTFILE' FROM t"));

        assertThat(rows.events()).extracting(AuditEvent::getType).containsExactly(
                EventType.DATA_EXPORT, EventType.PERMISSION_CHANGE, EventType.PERMISSION_CHANGE, EventType.DATABASE_QUERY);
        assertThat(rows.events()).extracting(AuditEvent::getAction).containsExactly(
                "SELECT", "AUDIT_CONFIG_CHANGE", "GRANT", "SELECT");
        assertThat(rows.events()).extracting(AuditEvent::getQuery).containsExactly(
                "SELECT ?", "SET @path=?", "GRANT SELECT ON t TO ?", "SELECT ? FROM t");
    }

    @Test
    void theFirstVerbCannotRuleOutLaterStatementsInAWithheldSuffix() {
        var rows = interpreter();
        rows.add(row("Query", "SELECT 'C:\\'; SET @@session.sql_log_off=1"));
        rows.add(row("Query", "UPDATE t SET path='C:\\'; SELECT id INTO OUTFILE 'private_marker' FROM t"));
        rows.add(row("Query", "UPDATE t SET path='C:\\'; SELECT id FROM t"));
        rows.add(row("Query", "SELECT 'ordinary; SET general_log=0' FROM t"));

        assertThat(rows.events()).extracting(AuditEvent::getType).containsExactly(
                EventType.PERMISSION_CHANGE, EventType.DATA_EXPORT, EventType.DATABASE_QUERY, EventType.DATABASE_QUERY);
        assertThat(rows.events()).extracting(AuditEvent::getAction).containsExactly(
                "AUDIT_CONFIG_CHANGE", "UPDATE", "UPDATE", "SELECT");
        assertThat(rows.events()).extracting(AuditEvent::getQuery).containsExactly(
                "SELECT ?", "UPDATE t SET path=?", "UPDATE t SET path=?", "SELECT ? FROM t");
    }

    @Test
    void aLoginRequiresConfirmationAndNeverIncludesThePassword() {
        var rows = interpreter();
        rows.add(row("Connect", "user@host on db using TCP/IP"));
        assertThat(rows.events().get(0).getAction()).isEqualTo("LOGIN_ATTEMPT");
        rows.add(row("Connect", "Access denied for user 'private'"));
        rows.add(row("Connect", "user@host on db using TCP/IP"));
        rows.add(row("Query", "SET autocommit=1"));
        assertThat(rows.events()).extracting(AuditEvent::getAction).containsExactly("LOGIN_FAILURE", "LOGIN_SUCCESS");
        assertThat(rows.events()).allSatisfy(event -> assertThat(event.getQuery()).isNull());
    }

    @Test
    void neitherAnActionNorTheQueryCanCarryLiteralsOrComments() {
        for (int i = 0; i < 100; i++) {
            var finding = StatementClassifier.classify("SELECT\n'private" + i + "', 'O''Brien', 'a\\'b',"
                    + " 42, 3.14 FROM table2 /* private */", Cut.NO).orElseThrow();
            assertThat(finding.action()).isEqualTo("SELECT");
            assertThat(finding.query()).isEqualTo("SELECT ?, ?, ?");
            var unambiguous = StatementClassifier.classify("SELECT\n'private" + i + "', 'O''Brien', 'a''b',"
                    + " 42, 3.14 FROM table2 /* private */", Cut.NO).orElseThrow();
            assertThat(unambiguous.action()).isEqualTo("SELECT");
            assertThat(unambiguous.query()).isEqualTo("SELECT ?, ?, ?, ?, ? FROM table2");
        }
        var with = StatementClassifier.classify("WITH c AS (SELECT 1) DELETE FROM orders", Cut.NO).orElseThrow();
        assertThat(with.action()).isEqualTo("DELETE");
        String longSql = "SELECT " + "x, ".repeat(900) + "y FROM t";
        assertThat(SqlRedactor.MYSQL.redact(longSql).length()).isLessThanOrEqualTo(2001);
    }

    @Test
    void userNamesFitTheWireWithoutCollapsingDistinctAccounts() {
        assertThat(Account.of(null).user()).isEqualTo("unknown");
        assertThat(Account.of("plainuser").user()).isEqualTo("plainuser");
        String prefix = "a".repeat(100);
        assertThat(Account.fitting(prefix + "\n")).hasSizeLessThanOrEqualTo(64)
                .doesNotContain("\n").isNotEqualTo(Account.fitting(prefix + "x"));
        assertThat(Account.fitting("ab\u202ecd")).doesNotContain("\u202e");
    }
}

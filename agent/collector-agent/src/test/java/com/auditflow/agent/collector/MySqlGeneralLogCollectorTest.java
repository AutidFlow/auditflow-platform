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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MySqlGeneralLogCollectorTest {

    private static final Instant NOW = Instant.parse("2026-08-31T12:00:00Z");

    private static LogInterpreter interpreter() {
        return interpreter(Map.of(), NOW.minusSeconds(3600));
    }

    private static LogInterpreter interpreter(Map<Long, OpenLogin> openLogins, Instant startedAt) {
        return new LogInterpreter(() -> AuditEvent.builder().customerId("resistance").resource("resistance-mysql"),
                openLogins, startedAt);
    }

    private static Map<Long, OpenLogin> afterALogin() {
        var rows = interpreter();
        rows.add(row("Connect", "user@host on db using TCP/IP"));
        assertThat(rows.events()).extracting(AuditEvent::getAction).containsExactly("LOGIN_ATTEMPT");
        return rows.openLogins();
    }

    /** One that is not too long to be read as it is. */
    private static LogRow plain(String id, Instant time, String userHost, long session, boolean own, String command,
                                String text) {
        return new LogRow(id, time, userHost, session, own, command, text, LogRow.Cut.NO, false, false);
    }

    private static LogRow row(String command, String text) {
        return new LogRow(LogRow.id(NOW, 42, text), NOW, "springstudent[springstudent] @ localhost [127.0.0.1]",
                42, false, command, text, Cut.NO, false, false);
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

    /** MySQL runs every one of these, and the session is outside of the log after it. */
    @Test
    void aStatementThatNamesSqlLogOffTakesASessionOutUnlessItIsProvenHarmless() {
        for (String statement : List.of("/*!99999 SELECT */ SET sql_log_off=1", "/*M!#*/SET sql_log_off=1", "/*M! SELECT */ SET sql_log_off=1",
                "/*!99999 SELECT /* x */ */ SET sql_log_off=1", "/* /*! */ SET sql_log_off=1", "/*/ SELECT 1 */ SET sql_log_off=1",
                "SET autocommit=/*!1/*!,sql_log_off=1*/", "SET NAMES utf8mb4, sql_log_off=1", "DO 1; SET sql_log_off=1",
                "--\u007f'\nSET sql_log_off=1 -- '", "SELECT 1 --\u007f'\n; SET sql_log_off=1 -- '",
                "SELECT 1 --\ufffd'\n; SET sql_log_off=1 -- '", "SET\ufffdsql_log_off=1", "SET \u015fql_log_off=1",
                "SET sql_l\u00f6g_off=1", "SET sql_l\ufffdg_off=1", "SET sql_l\ufffd0\ufffd2g_off=1", "SET\"sql_log_off\"=1",
                "PREPARE s FROM 'SET sql_log_off=1'", "SELECT 'a\\'; SET sql_log_off=1 -- '",
                "SELECT 1 AS \"a`\"; SET sql_log_off=1; SELECT 1 AS \"`\"", "SELECT 1 AS \"a\\\"; SET sql_log_off=1 -- \"",
                // the last byte of a character can be a quote or a backslash in the character set of the session
                "SELECT 1 AS `\u4f60`` ; SET sql_log_off=1 -- `", "SELECT '\u4f60\\\\' , ' ; SET sql_log_off=1 -- '",
                "USE `\ufffd`; SET sql_log_off=1 -- `",
                // a routine can run what it is given, and the log does not show it
                "CALL sys.execute_prepared_stmt('SET sql_log_off=1')", "SET @v = 'SET sql_log_off=1'", "SELECT 'SET sql_log_off=1' INTO @v",
                "SELECT 1, 'SET sql_log_off=1' INTO @a, @v FROM t", "SELECT id, @v := 'SET sql_log_off=1' FROM t",
                "INSERT INTO t SELECT @v:='SET sql_log_off=1'", "SELECT 'it\\'s', 'SET sql_log_off=1' INTO @a, @v",
                "SELECT 1.0INTO @v FROM t WHERE a = 'sql_log_off'", "SELECT " + "a.b, ".repeat(900) + "@v := 'SET sql_log_off=1'",
                "SET @a = 1" + ", @a = 1".repeat(400) + ", sql_log_off = 1", "SELECT " + "1, ".repeat(900) + "1; SET sql_log_off=1")) {
            var finding = StatementClassifier.classify(statement, Cut.NO).orElseThrow();
            assertThat(finding.silence()).as(statement).isTrue();
            assertThat(finding.lasting()).as(statement).isFalse();
            assertThat(finding.action()).as(statement).isEqualTo("AUDIT_CONFIG_CHANGE");
        }
        for (String statement : List.of("/*!99999 SELECT */ CREATE PROCEDURE p() SET sql_log_off=1",
                "/*M! SELECT */ ALTER EVENT e DO SET sql_l\u00f6g_off=1", "PREPARE s FROM 'CREATE EVENT e DO SET sql_log_off=1'",
                "CREATE LIBRARY l LANGUAGE JAVASCRIPT AS $$ ' $$; SET sql_log_off=1 -- '",
                "CREATE DEFINER=`a\ufffd`@`PROCEDURE p() SET sql_log_off=1 -- ` VIEW v AS SELECT 1")) {
            var finding = StatementClassifier.classify(statement, Cut.NO).orElseThrow();
            assertThat(finding.lasting() && finding.silence()).as(statement).isTrue();
        }
    }

    /** Otherwise anybody who fills in a form could end the coverage of a customer. */
    @Test
    void whatAnApplicationStoresAboutSqlLogOffIsHarmless() {
        String typed = "ana@example.com, 'CREATE PROCEDURE p() SET sql_log_off=1; -- /*!99999 x */ \u00e9";
        String quoted = "'" + typed.replace("'", "''") + "'";
        for (String statement : List.of("INSERT INTO notes (body) VALUES (" + quoted + ")", "UPDATE t SET note = " + quoted + ";",
                "INSERT INTO notes VALUES " + ("(1, " + quoted + "), ").repeat(500) + "(1, '')",
                "INSERT INTO notes VALUES (\"" + typed + "\")", "REPLACE INTO notes VALUES (" + quoted + ")",
                "INSERT INTO notes VALUES ('it\\'s about sql_log_off, C:\\\\')", "INSERT INTO `\u540d` VALUES ('sql_log_off')",
                "WITH a AS (SELECT 1) SELECT * FROM notes WHERE body LIKE " + quoted, "DELETE FROM notes WHERE body = " + quoted,
                "(SELECT " + quoted + " FROM t)",
                "SELECT 1; INSERT INTO notes VALUES (" + quoted + ")", "SELECT @@sql_log_off, t.a FROM t",
                "INSERT INTO settings SELECT @@session.sql_log_off", "CREATE TABLE t (a INT COMMENT " + quoted + ")",
                "SELECT /* sql_log_off */ 1 FROM t", "EXPLAIN SELECT " + quoted + " FROM t")) {
            var finding = StatementClassifier.classify(statement, Cut.NO).orElseThrow();
            assertThat(finding.silence()).as(statement).isFalse();
            assertThat(finding.lasting()).as(statement).isFalse();
        }
        assertThat(StatementClassifier.classify("SHOW VARIABLES LIKE 'sql_log_off'", Cut.NO)).isEmpty();
        assertThat(StatementClassifier.classify("SELECT @@sql_log_off", Cut.NO)).isEmpty();
    }

    /** The start of a long statement in another character set. MySQL cannot search the rest for a name with accents. */
    @Test
    void theStartOfAStatementThatNobodyCanReadIsHarmlessUnlessItShowsAnAttempt() {
        String typed = "ana@example.com, 'it''s \ufffd'; SET".replace("'", "''");
        String picture = "\ufffdPNG\\'; @a := \ufffd\\\\\\'; SET \ufffd_\ufffd, @\\0";
        for (String start : List.of("INSERT INTO notes VALUES " + ("(1, '" + typed + "'), ").repeat(500) + "(1, '\ufffd",
                "INSERT INTO pictures VALUES (_binary'" + picture.repeat(500), "UPDATE pictures SET data = '" + picture)) {
            assertThat(StatementClassifier.startsHarmless(start)).as(start).isTrue();
        }
        for (String start : List.of("SET @padding = '\ufffd", "INSERT INTO notes VALUES ('a'); ", "/*M! SELECT */ 1, '\ufffd",
                "SELECT 'a\\'; SET sql_l\ufffdg_off = 1 -- '", "SELECT 'a\\', 'sql_l\ufffdg_off' INTO @x, @v -- '",
                "SELECT 'a\\'; SET t\ufffdme_zone = 1 -- '", "SELECT 1 AS `\ufffd``; SET sql_l\ufffdg_off = 1 -- `",
                "SELECT 'a\\'; SET @padding = '\ufffd", "DELETE FROM notes WHERE body = 'a\\', '\ufffd",
                "SELECT " + "a.b, ".repeat(900) + "'\ufffd' INTO @v; SELECT '")) {
            assertThat(StatementClassifier.startsHarmless(start)).as(start).isFalse();
        }
    }

    /** Everything after the quote is a string to {@link com.auditflow.common.sql.SqlRedactor}, and code to MySQL. */
    @ParameterizedTest
    @ValueSource(strings = {"--\u007f'\n%s -- '", "--\ufffd'\n%s -- '", "SELECT 'a\\'; %s -- '", "SELECT 1 AS `\u4f60``; %s -- `"})
    void whatCannotBeReadWithCertaintyRulesNothingOut(String hidden) {
        for (String statement : List.of("DROP USER a", "REVOKE ALL ON *.* FROM a")) {
            assertThat(StatementClassifier.classify(hidden.formatted(statement), Cut.NO).orElseThrow().type())
                    .isEqualTo(EventType.PERMISSION_CHANGE);
        }
        assertThat(StatementClassifier.classify(hidden.formatted("TRUNCATE mysql.general_log"), Cut.NO).orElseThrow().action())
                .isEqualTo("AUDIT_CONFIG_CHANGE");
        assertThat(StatementClassifier.classify("INSERT INTO notes VALUES ('it\\'s about GRANT and general_log')", Cut.NO)
                .orElseThrow().type()).isEqualTo(EventType.DATABASE_QUERY);
    }

    @Test
    void whatOnlySomeServersRunRulesNothingOut() {
        for (String statement : List.of("/*!99999 SELECT */ GRANT ALL ON *.* TO a", "/*!99999 INSERT */ CREATE USER a",
                "/*M! SELECT */ SET ROLE admin", "/*!80000GRANT*/ ALL ON *.* TO a", "SELECT /*!1/*!; DROP USER a*/")) {
            assertThat(StatementClassifier.classify(statement, Cut.NO).orElseThrow().type()).as(statement)
                    .isEqualTo(EventType.PERMISSION_CHANGE);
        }
        for (String statement : List.of("/*!99999 INSERT */ SELECT 1 /*!1/*!INTO OUTFILE 'a'*/", "SELECT 1 INTO/*!80000OUTFILE*/ 'a'")) {
            assertThat(StatementClassifier.classify(statement, Cut.NO).orElseThrow().type()).as(statement)
                    .isEqualTo(EventType.DATA_EXPORT);
        }
        for (String statement : List.of("/*!99999 SELECT */ SET GLOBAL general_log = 0", "SET autocommit=/*!1/*!,GLOBAL general_log=0*/",
                "/*!99999 INSERT */ TRUNCATE mysql.general_log")) {
            assertThat(StatementClassifier.classify(statement, Cut.NO).orElseThrow().action()).as(statement)
                    .isEqualTo("AUDIT_CONFIG_CHANGE");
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
        return new LogRow(LogRow.id(time, 42, text), time, userHost, 42, false, command, text, Cut.NO, false, false);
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
    void laterActivityConfirmsALoginOfAnEarlierReadOnceWithAnIdOfItsOwn() {
        var open = afterALogin();
        var later = interpreter(open, NOW.minusSeconds(3600));
        later.add(row("Query", "SET autocommit=1"));
        later.add(row("Query", "SET autocommit=1"));
        assertThat(later.events()).singleElement().satisfies(event -> {
            assertThat(event.getAction()).isEqualTo("LOGIN_SUCCESS");
            assertThat(event.getUserId()).isEqualTo("springstudent");
            assertThat(event.getEventId()).startsWith("mysql-").isNotEqualTo(open.get(42L).eventId());
            assertThat(event.getQuery()).isNull();
        });
        assertThat(later.openLogins()).isEmpty();
    }

    @Test
    void anUnansweredLoginStaysOpenAndARefusalEndsIt() {
        var open = afterALogin();
        assertThat(interpreter(open, NOW.minusSeconds(3600)).openLogins()).isEqualTo(open);
        var refused = interpreter(open, NOW.minusSeconds(3600));
        refused.add(row("Connect", "Access denied for user 'private'"));
        refused.add(row("Query", "SET autocommit=1"));
        assertThat(refused.events()).extracting(AuditEvent::getAction).containsExactly("LOGIN_FAILURE");
        var noDatabase = interpreter(open, NOW.minusSeconds(3600));
        noDatabase.add(row("Init DB", "Access denied for user 'private'@'%' to database 'x'"));
        assertThat(noDatabase.events()).extracting(AuditEvent::getAction).containsExactly("LOGIN_FAILURE");
    }

    @Test
    void aSessionThatGoesOnAfterARefusedDatabaseWasLoggedInAfterAll() {
        LogRow denied = row("Init DB", "Access denied for user 'private'@'%' to database 'x'");
        Instant start = NOW.minusSeconds(3600);
        for (LogRow next : new LogRow[] {row("Query", "SET autocommit=1"), row("Quit", ""), denied}) {
            // all in one read
            var together = interpreter();
            together.add(row("Connect", "user@host on db using TCP/IP"));
            together.add(denied);
            together.add(next);
            // each in its own
            var second = interpreter(afterALogin(), start);
            second.add(denied);
            var third = interpreter(second.openLogins(), start);
            third.add(next);

            assertThat(together.events()).extracting(AuditEvent::getAction).startsWith("LOGIN_FAILURE", "LOGIN_SUCCESS");
            assertThat(second.events()).extracting(AuditEvent::getAction).containsExactly("LOGIN_FAILURE");
            assertThat(second.events().get(0)).isEqualTo(together.events().get(0))
                    .extracting(AuditEvent::getEventId).isNotEqualTo(denied.id());
            assertThat(third.events()).isEqualTo(together.events().subList(1, together.events().size()));
            assertThat(third.openLogins()).isEmpty();
        }
    }

    @Test
    void theEndOfASessionThatWasRefusedProvesNothingWhenItsLoginNamedNobody() {
        LogRow connect = plain("mysql-unnamed", NOW, "[] @  [127.0.0.1]", 42, false, "Connect", "");
        LogRow denied = row("Init DB", "Access denied for user 'private'@'%' to database 'x'");
        Instant start = NOW.minusSeconds(3600);
        for (LogRow next : new LogRow[] {row("Quit", ""), row("Query", "SET autocommit=1")}) {
            var together = interpreter();
            together.add(connect);
            together.add(denied);
            together.add(next);
            var first = interpreter();
            first.add(connect);
            var second = interpreter(first.openLogins(), start);
            second.add(denied);
            var third = interpreter(second.openLogins(), start);
            third.add(next);

            String[] expected = next.command().equals("Quit") ? new String[0] : new String[] {"LOGIN_SUCCESS"};
            assertThat(third.events()).extracting(AuditEvent::getAction).containsExactly(expected);
            assertThat(together.events()).extracting(AuditEvent::getAction).startsWith("LOGIN_FAILURE");
            assertThat(together.events().subList(1, together.events().size())).isEqualTo(third.events());
        }
    }

    @Test
    void aSecondRefusalProvesNothingEitherWhenTheLoginNamedNobody() {
        var rows = interpreter();
        rows.add(plain("mysql-unnamed", NOW, "[] @  [127.0.0.1]", 42, false, "Connect", ""));
        for (String id : new String[] {"mysql-refused-1", "mysql-refused-2"}) {
            rows.add(plain(id, NOW, "private[private] @ localhost [127.0.0.1]", 42, false, "Init DB",
                    "Access denied for user 'private'@'%' to database 'x'"));
        }
        assertThat(rows.events()).extracting(AuditEvent::getAction).containsExactly("LOGIN_FAILURE", "LOGIN_FAILURE");
        assertThat(rows.events()).extracting(AuditEvent::getEventId).doesNotHaveDuplicates();
    }

    @Test
    void aRefusalInALaterReadIsAFailedLoginEvenWhenTheServerDoesNotSayWhenItStarted() {
        var later = interpreter(afterALogin(), null);
        later.add(row("Init DB", "Access denied for user 'private'@'%' to database 'x'"));
        assertThat(later.events()).extracting(AuditEvent::getAction).containsExactly("LOGIN_FAILURE");
    }

    @Test
    void afterARestartARefusedDatabaseIsNotTheOutcomeOfAnOlderLogin() {
        var restarted = interpreter(afterALogin(), NOW.plusSeconds(1));
        restarted.add(plain("mysql-later", NOW.plusSeconds(2), "other[other] @ localhost []", 42, false,
                "Init DB", "Access denied for user 'other'@'%' to database 'x'"));
        assertThat(restarted.events()).extracting(AuditEvent::getType).containsExactly(EventType.DATABASE_QUERY);
    }

    @Test
    void aSessionNumberThatIsUsedAgainAfterARestartConfirmsNothing() {
        for (Instant startedAt : new Instant[] {NOW.plusSeconds(1), null}) {
            var restarted = interpreter(afterALogin(), startedAt);
            restarted.add(plain("mysql-later", NOW.plusSeconds(2), "other[other] @ localhost []", 42, false,
                    "Query", "SET autocommit=1"));
            assertThat(restarted.events()).isEmpty();
        }
        // Both from before the last restart: there can have been another one between them
        var backlog = interpreter(afterALogin(), NOW.plusSeconds(1));
        backlog.add(row("Query", "SET autocommit=1"));
        assertThat(backlog.events()).isEmpty();
        var refused = interpreter(afterALogin(), NOW.plusSeconds(1));
        refused.add(row("Init DB", "Access denied for user 'private'@'%' to database 'x'"));
        assertThat(refused.events()).extracting(AuditEvent::getAction).containsExactly("LOGIN_FAILURE");
    }

    @Test
    void anAttemptThatWasDeliveredNeverComesBackAsSomethingElseUnderItsId() {
        String attempt = afterALogin().get(42L).eventId();
        for (LogRow next : new LogRow[] {row("Query", "SET autocommit=1"), row("Quit", ""),
                row("Init DB", "Access denied for user 'private'@'%' to database 'x'")}) {
            // the agent stopped before it could commit, and reads the login again together with what followed
            var again = interpreter();
            again.add(row("Connect", "user@host on db using TCP/IP"));
            again.add(next);
            assertThat(again.events()).singleElement().satisfies(event -> {
                assertThat(event.getAction()).isIn("LOGIN_SUCCESS", "LOGIN_FAILURE");
                assertThat(event.getEventId()).startsWith("mysql-").isNotEqualTo(attempt);
            });
        }
    }

    @Test
    void theCollectorNeverConfirmsAnOlderLoginWithItsOwnSessionNumber() {
        for (boolean sameRead : new boolean[] {true, false}) {
            var rows = interpreter(sameRead ? Map.of() : afterALogin(), NOW.minusSeconds(3600));
            if (sameRead) {
                rows.add(row("Connect", "user@host on db using TCP/IP"));
            }
            int before = rows.events().size();
            rows.add(plain("mysql-own", NOW, "agent[agent] @ localhost []", 42, true, "Connect",
                    "agent@localhost on mysql using TCP/IP"));
            rows.add(plain("mysql-driver", NOW, "agent[agent] @ localhost []", 42, false, "Query", "SET autocommit=1"));
            assertThat(rows.events()).hasSize(before).allMatch(event -> event.getAction().equals("LOGIN_ATTEMPT"));
            assertThat(rows.openLogins()).isEmpty();
        }
    }

    @Test
    void loginsThatNobodyAnswersCannotFillTheCheckpoint() {
        Map<Long, OpenLogin> many = new HashMap<>();
        for (long session = 100; session < 100 + LogInterpreter.MAX_OPEN; session++) {
            many.put(session, new OpenLogin("mysql-" + session, NOW.minusSeconds(session), false, false));
        }
        var rows = interpreter(many, NOW.minusSeconds(3600));
        rows.add(row("Connect", "user@host on db using TCP/IP"));
        assertThat(rows.openLogins()).hasSize(LogInterpreter.MAX_OPEN).containsKeys(42L, 100L)
                .doesNotContainKey(99L + LogInterpreter.MAX_OPEN);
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

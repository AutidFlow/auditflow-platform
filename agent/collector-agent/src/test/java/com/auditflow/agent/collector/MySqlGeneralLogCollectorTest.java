package com.auditflow.agent.collector;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.sql.SqlRedactor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.HashMap;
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

    private static LogRow row(String command, String text) {
        return new LogRow(LogRow.id(NOW, 42, text), NOW, "springstudent[springstudent] @ localhost [127.0.0.1]",
                42, false, command, text);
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
        assertThat(StatementClassifier.classify(statement)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT MAX(event_time) FROM mysql.general_log", "SELECT * FROM information_schema.tables",
            "SELECT @@a FROM users", "SET @x = (SELECT id FROM users)", "SELECT /* general_log */ * FROM orders"})
    void aSensitiveReadCannotDisappearBecauseOfItsText(String statement) {
        assertThat(StatementClassifier.classify(statement)).isPresent();
    }

    @ParameterizedTest
    @ValueSource(strings = {"SET GLOBAL general_log='OFF'", "TRUNCATE TABLE mysql.general_log",
            "SET @@session.sql_log_off = 1", "SET PERSIST log_output = 'FILE'", "DROP TABLE mysql.general_log",
            "DELETE FROM mysql.general_log", "RENAME TABLE mysql.general_log TO mysql.other",
            "ALTER TABLE mysql.general_log ENGINE=CSV", "SET GLOBAL general_log_file = '/tmp/log'"})
    void detectsChangesToAuditSettings(String statement) {
        var finding = StatementClassifier.classify(statement).orElseThrow();
        assertThat(finding.type()).isEqualTo(EventType.PERMISSION_CHANGE);
        assertThat(finding.action()).isEqualTo("AUDIT_CONFIG_CHANGE");
    }

    @ParameterizedTest
    @ValueSource(strings = {"GRANT SELECT ON app.* TO joe", "CREATE USER jane IDENTIFIED BY 'private'",
            "REVOKE SELECT ON app.* FROM joe", "SET ROLE admin", "SET PASSWORD = 'private'", "DROP ROLE old"})
    void identifiesPermissionChanges(String statement) {
        var finding = StatementClassifier.classify(statement).orElseThrow();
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
            assertThat(third.events()).isEqualTo(together.events().subList(1, together.events().size()));
            assertThat(third.openLogins()).isEmpty();
        }
    }

    @Test
    void theEndOfASessionThatWasRefusedProvesNothingWhenItsLoginNamedNobody() {
        LogRow connect = new LogRow("mysql-unnamed", NOW, "[] @  [127.0.0.1]", 42, false, "Connect", "");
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
        rows.add(new LogRow("mysql-unnamed", NOW, "[] @  [127.0.0.1]", 42, false, "Connect", ""));
        for (String id : new String[] {"mysql-refused-1", "mysql-refused-2"}) {
            rows.add(new LogRow(id, NOW, "private[private] @ localhost [127.0.0.1]", 42, false, "Init DB",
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
        restarted.add(new LogRow("mysql-later", NOW.plusSeconds(2), "other[other] @ localhost []", 42, false,
                "Init DB", "Access denied for user 'other'@'%' to database 'x'"));
        assertThat(restarted.events()).extracting(AuditEvent::getType).containsExactly(EventType.DATABASE_QUERY);
    }

    @Test
    void aSessionNumberThatIsUsedAgainAfterARestartConfirmsNothing() {
        for (Instant startedAt : new Instant[] {NOW.plusSeconds(1), null}) {
            var restarted = interpreter(afterALogin(), startedAt);
            restarted.add(new LogRow("mysql-later", NOW.plusSeconds(2), "other[other] @ localhost []", 42, false,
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
            rows.add(new LogRow("mysql-own", NOW, "agent[agent] @ localhost []", 42, true, "Connect",
                    "agent@localhost on mysql using TCP/IP"));
            rows.add(new LogRow("mysql-driver", NOW, "agent[agent] @ localhost []", 42, false, "Query", "SET autocommit=1"));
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
                    + " 42, 3.14 FROM table2 /* private */").orElseThrow();
            assertThat(finding.action()).isEqualTo("SELECT");
            assertThat(finding.query()).isEqualTo("SELECT ?, ?, ?");
            var unambiguous = StatementClassifier.classify("SELECT\n'private" + i + "', 'O''Brien', 'a''b',"
                    + " 42, 3.14 FROM table2 /* private */").orElseThrow();
            assertThat(unambiguous.action()).isEqualTo("SELECT");
            assertThat(unambiguous.query()).isEqualTo("SELECT ?, ?, ?, ?, ? FROM table2");
        }
        var with = StatementClassifier.classify("WITH c AS (SELECT 1) DELETE FROM orders").orElseThrow();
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

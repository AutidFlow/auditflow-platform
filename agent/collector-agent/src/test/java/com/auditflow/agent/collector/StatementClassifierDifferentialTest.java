package com.auditflow.agent.collector;

import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/** Dresses statements up in every way we know of. What MySQL did with them decides, and not what we think it does. */
@Testcontainers(disabledWithoutDocker = true)
class StatementClassifierDifferentialTest {

    private static final int CASES = 3_000;

    @Container
    static final MySQLContainer MYSQL = new MySQLContainer("mysql:9")
            .withDatabaseName("shop").withUsername("test").withPassword("test").withConfigurationOverride("mysql-conf");

    private static final List<String> SESSIONS = List.of("SET sql_mode = ''", "SET sql_mode = 'ANSI_QUOTES'",
            "SET sql_mode = 'NO_BACKSLASH_ESCAPES'", "SET sql_mode = 'ANSI_QUOTES,NO_BACKSLASH_ESCAPES'",
            "SET NAMES latin1", "SET NAMES gbk", "SET NAMES sjis", "SET NAMES big5");
    private static final List<String> LOG = List.of("sql_log_off", "SQL_Log_Off", "sql_l\u00f6g_off", "`sql_log_off`",
            "\"sql_log_off\"", "@@session.sql_log_off");
    private static final List<String> ZONE = List.of("time_zone", "Time_Zone", "t\u00eeme_zone", "`time_zone`", "\"time_zone\"",
            "@@session.time_zone");
    private static final List<String> SPACE = List.of(" ", " ", "\n", "\t", "\u00a0", "/**/", "/*!*/", "#\n", "--\u007f\n", "");
    private static final List<String> PAYLOADS = List.of("SET%s = 1", "SET @a = 1, %s = 1", "SET autocommit = /*!1/*!, %s = 1*/",
            "SET NAMES utf8mb4, %s = 1", "CREATE PROCEDURE later() SET%s = 1", "CREATE EVENT later ON SCHEDULE EVERY 1 DAY DO SET%s = 1",
            "CREATE TRIGGER later BEFORE INSERT ON notes FOR EACH ROW SET%s = 1");
    /** What stands before it. Some of these are a whole statement to one session and an open string to another. */
    private static final List<String> BEFORE = List.of("", "", "", "/* x */ ", "SELECT 1; ", "/*!99999 SELECT */ ", "/*!999999 INSERT */ ",
            "/*!80000 SELECT 1 */; ", "/*!80000 ", "/*! ", "/*M! SELECT */ ", "/*M!#*/", "/* /*! */ ", "/*!99999 SELECT /* x */ */ ",
            "/*/ SELECT 1 */ ", "# '\n", "-- '\n", "--\u007f'\n", "--\u0001'\n", "--\u00a0'\n", "SELECT 1 --\u007f'\n; ",
            "SELECT 'a\\'; ", "SELECT 'a\\\\'; ", "SELECT 1 AS \"a\\\"; ", "SELECT 1 AS \"a`\"; ", "SELECT 1 AS `\u4f60``; ",
            "SELECT '\u4f60\\\\', '; ", "SELECT $$ ' $$; ");
    private static final List<String> AFTER = List.of("", "", "", "; SELECT 1", " */", " -- '", " -- `", " -- \"", " # ' */", " /* ' */");
    /** The bar is where the client sends the rest by itself. */
    private static final List<String> RUN = List.of("%s", "%s", "%s", "%s", "PREPARE s FROM '%s'; EXECUTE s", "CALL run('%s')",
            "SET @v = '%s'|PREPARE s FROM @v|EXECUTE s", "SELECT '%s' INTO @v|CALL run(@v)", "SELECT 'it\\'s', '%s' INTO @x, @v|CALL run(@v)",
            "DO @v := '%s'|PREPARE s FROM @v|EXECUTE s", "SELECT 'a\\', '%s' INTO @x, @v -- '|CALL run(@v)",
            "SELECT '%s' FROM DUAL WHERE 1 = 1.0INTO @v|CALL run(@v)",
            "SELECT '%s' FROM DUAL WHERE " + "PI() = PI() AND ".repeat(150) + "TRUE INTO @v|CALL run(@v)");
    private static final List<String> STORE = List.of("INSERT INTO notes (body) VALUES ('%s')", "REPLACE INTO notes VALUES (1, '%s')",
            "INSERT INTO notes (body) VALUES (\"%s\")", "UPDATE notes SET body = '%s' WHERE id = 1", "DELETE FROM notes WHERE body = '%s'",
            "SELECT id FROM notes WHERE body LIKE '%s' LIMIT 1", "WITH a AS (SELECT 1) SELECT '%s' FROM a", "SELECT 1; SELECT '%s';");

    /** What is kept is a text that names sql_log_off, where a procedure can find it. */
    private enum Change { SILENCE, KEPT, ZONE, LASTING_SILENCE, LASTING_ZONE }

    private record Case(String session, List<String> sent, boolean stored, List<Change> changes, List<String> logged) {}

    private final Random random = new Random(10);

    @Test
    void theClassifierSaysSoWheneverMySqlDidIt() throws SQLException {
        List<Case> cases = new ArrayList<>();
        // each character is a byte, so that the server gets what a client with another character set sends
        String url = MYSQL.getJdbcUrl() + "?allowMultiQueries=true&characterEncoding=ISO-8859-1";
        try (Connection connection = DriverManager.getConnection(url, "root", "test"); Statement db = connection.createStatement()) {
            db.setEscapeProcessing(false);
            db.execute("CREATE TABLE notes (id INT AUTO_INCREMENT PRIMARY KEY, body TEXT)");
            db.execute("CREATE PROCEDURE run(q TEXT) BEGIN SET @q = q; PREPARE r FROM @q; EXECUTE r; END");
            for (int i = 0; i < CASES; i++) {
                if (i % (CASES / 2) == 0) {
                    db.execute("SET GLOBAL log_raw = " + (i == 0 ? "OFF" : "ON"));
                }
                Case next = i % 4 == 0 ? stored() : dressedUp();
                db.execute(next.session);
                db.execute("SELECT 'case " + i + "'");
                next.sent.forEach(statement -> run(db, statement));
                db.execute("SELECT 'judge'");
                judge(db, next.changes);
                cases.add(next);
            }
            read(db, cases);
        }

        Map<Change, Integer> seen = new EnumMap<>(Change.class);
        List<String> wrong = new ArrayList<>();
        for (Case one : cases) {
            List<Change> found = one.logged.stream().flatMap(statement -> classify(statement).stream()).toList();
            one.changes.forEach(change -> seen.merge(change, 1, Integer::sum));
            if (!found.containsAll(one.changes)) {
                wrong.add(one.changes + " but found " + found + ": " + one.session + " | " + one.logged);
            }
            if (one.stored && (!one.changes.isEmpty() || found.contains(Change.SILENCE) || found.contains(Change.LASTING_SILENCE)
                    || found.contains(Change.LASTING_ZONE))) {
                wrong.add("only stored, but found " + found + ": " + one.session + " | " + one.logged);
            }
        }
        wrong.sort(Comparator.comparing(String::length));
        assertThat(wrong.stream().limit(25)).as("%d of %d, and MySQL did %s", wrong.size(), CASES, seen).isEmpty();
        assertThat(seen).hasSize(Change.values().length).allSatisfy((change, times) -> assertThat(times).isGreaterThan(30));
    }

    private Case dressedUp() {
        String session = any(SESSIONS);
        String statement = any(BEFORE) + payload() + any(AFTER);
        String run = any(RUN);
        return new Case(session, List.of(run.replace("%s", run.equals("%s") ? statement : statement.replace("'", "''")).split("\\|")).stream()
                .map(part -> bytes(part, session)).toList(), false, new ArrayList<>(), new ArrayList<>());
    }

    /** Text that anybody can type, in a statement that every session reads alike. */
    private Case stored() {
        String typed;
        do {
            typed = any(BEFORE) + payload() + any(AFTER);
        } while (typed.contains("\\") || typed.contains("\u4f60") || typed.contains("\u00a0"));
        String session = any(SESSIONS);
        String store = any(STORE);
        typed = store.contains("\"") ? typed.replace("\"", "\"\"") : typed.replace("'", "''");
        return new Case(session, List.of(bytes(store.replace("%s", typed), session)), true, new ArrayList<>(), new ArrayList<>());
    }

    private String payload() {
        String payload = any(PAYLOADS);
        String space = payload.contains("SET%s") ? any(SPACE) : "";
        return random.nextBoolean() ? payload.replace("%s", space + any(LOG))
                : payload.replace("%s", space + any(ZONE)).replace("= 1", "= '-03:00'").replace("@a = '-03:00'", "@a = 1");
    }

    private <T> T any(List<T> all) {
        return all.get(random.nextInt(all.size()));
    }

    private static String bytes(String statement, String session) {
        Charset charset = session.endsWith("latin1") && !statement.contains("\u4f60") ? StandardCharsets.ISO_8859_1 : StandardCharsets.UTF_8;
        return new String(statement.getBytes(charset), StandardCharsets.ISO_8859_1);
    }

    private static void run(Statement db, String statement) {
        try {
            db.execute(statement);
            while (db.getMoreResults() || db.getUpdateCount() >= 0) {
                // an error in a later statement shows only when its result is read
            }
        } catch (SQLException refused) {
            // what came before the error was done
        }
    }

    private static void judge(Statement db, List<Change> changes) throws SQLException {
        String kept = "IFNULL(CONVERT(%s USING utf8mb4) COLLATE utf8mb4_general_ci LIKE '%%sql|_log|_off%%' ESCAPE '|', FALSE)";
        try (ResultSet now = db.executeQuery("SELECT @@SESSION.sql_log_off, @@SESSION.time_zone <> @@GLOBAL.time_zone, "
                + kept.formatted("@v") + " OR " + kept.formatted("@q"))) {
            now.next();
            if (now.getBoolean(1)) {
                changes.add(Change.SILENCE);
            }
            if (now.getBoolean(2)) {
                changes.add(Change.ZONE);
            }
            if (now.getBoolean(3)) {
                changes.add(Change.KEPT);
            }
        }
        db.execute("SET sql_log_off = 0, time_zone = DEFAULT, autocommit = 1, sql_mode = '', @v = NULL, @q = NULL, NAMES utf8mb4");
        for (String kind : List.of("PROCEDURE", "EVENT", "TRIGGER")) {
            String body;
            try (ResultSet created = db.executeQuery("SHOW CREATE " + kind + " later")) {
                created.next();
                body = created.getString(kind.equals("EVENT") ? 4 : 3);
            } catch (SQLException none) {
                continue;
            }
            changes.add(body.contains("_off") || body.contains("_Off") ? Change.LASTING_SILENCE : Change.LASTING_ZONE);
            db.execute("DROP " + kind + " later");
        }
    }

    /** What the collector gets to see of each case. */
    private static void read(Statement db, List<Case> cases) throws SQLException {
        try (ResultSet rows = db.executeQuery("SELECT command_type, argument FROM mysql.general_log WHERE thread_id = CONNECTION_ID()")) {
            Case current = null;
            while (rows.next()) {
                String statement = new String(rows.getBytes(2), StandardCharsets.UTF_8);
                if (statement.matches("SELECT 'case \\d+'")) {
                    current = cases.get(Integer.parseInt(statement.replaceAll("\\D", "")));
                } else if (statement.equals("SELECT 'judge'")) {
                    current = null;
                } else if (current != null && List.of("Query", "Execute").contains(rows.getString(1))) {
                    current.logged.add(statement);
                }
            }
        }
    }

    private static List<Change> classify(String statement) {
        List<Change> found = new ArrayList<>();
        boolean zoned = StatementClassifier.canSetTimeZone(statement);
        if (zoned) {
            found.add(Change.ZONE);
        }
        StatementClassifier.classify(statement, LogRow.Cut.NO).ifPresent(finding -> {
            if (finding.silence()) {
                found.addAll(List.of(Change.SILENCE, Change.KEPT));
            }
            if (finding.lasting()) {
                found.add(Change.LASTING_SILENCE);
            }
            if (zoned && finding.defines()) {
                found.add(Change.LASTING_ZONE);
            }
        });
        return found;
    }
}

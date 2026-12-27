package com.auditflow.common.sql;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.List;
import java.util.Random;

import static com.auditflow.common.sql.SqlRedactor.ANY;
import static com.auditflow.common.sql.SqlRedactor.MYSQL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class SqlRedactorTest {

    @ParameterizedTest
    @EnumSource
    void theShapeStaysAndTheDataGoes(SqlRedactor redactor) {
        assertThat(redactor.redact(
                "SELECT * FROM user_account WHERE email = 'ana@example.com' AND phone = '555-0142' LIMIT 5"))
                .isEqualTo("SELECT * FROM user_account WHERE email = ? AND phone = ? LIMIT ?");
        assertThat(redactor.redact("INSERT INTO t (a, b2) VALUES ('x y', 42), (NULL, 3.14)"))
                .isEqualTo("INSERT INTO t (a, b2) VALUES (?, ?), (?, ?)");
        assertThat(redactor.redact("SELECT `order`.`id` FROM `order`")).isEqualTo("SELECT `order`.`id` FROM `order`");
        assertThat(redactor.redact(null)).isNull();
        assertThat(redactor.redact("")).isEmpty();
    }

    @ParameterizedTest
    @EnumSource
    void bareTruthValuesAndNullAreDataButLongerIdentifiersAreCode(SqlRedactor redactor) {
        assertThat(redactor.redact("UPDATE profiles SET opted_in=FALSE WHERE id=17"))
                .isEqualTo("UPDATE profiles SET opted_in=? WHERE id=?");
        assertThat(redactor.redact("SELECT true, tRuE, fAlSe, false, NULL, NuLl FROM t WHERE value IS NULL"))
                .isEqualTo("SELECT ?, ?, ?, ?, ?, ? FROM t WHERE value IS ?");
        assertThat(redactor.redact("SELECT is_true, false_alarm, nullable, `true2` FROM true_profiles"))
                .isEqualTo("SELECT is_true, false_alarm, nullable, `true2` FROM true_profiles");
    }

    @Test
    void aBacktickCanSurroundABareLiteralWhenTheDialectIsUnknown() {
        String query = "SELECT id ` TRUE ` flag, `false`, `null` FROM t";
        assertThat(MYSQL.redact(query)).isEqualTo(query);
        assertThat(ANY.redact(query)).isEqualTo("SELECT id ? flag, ?, ? FROM t");
        assertThat(ANY.redact(ANY.redact(query))).isEqualTo(ANY.redact(query));
    }

    /** Every way to write "12" or a name that a server would accept. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
            SELECT 0x3132                    | SELECT ?
            SELECT 0b0101                    | SELECT ?
            SELECT x'3132', X"3132"          | SELECT ?, ?
            SELECT b'01', n'ana', N'ana'     | SELECT ?, ?, ?
            SELECT _utf8mb4'ana'             | SELECT ?
            SELECT 1e5, 1.5E-3, .5, 2.       | SELECT ?, ?, ?, ?
            SELECT 5550142_x                 | SELECT ?
            SELECT "ana"                     | SELECT ?
            SELECT 'O''Brien'                | SELECT ?
            SELECT 'a' 'b'                   | SELECT ? ?
            SELECT 1 AS `555-0142`           | SELECT ? AS ?
            SELECT 1 AS `ana@example.com`    | SELECT ? AS ?
            """)
    void everySpellingOfALiteralIsData(String sql, String redacted) {
        assertThat(MYSQL.redact(sql)).isEqualTo(redacted);
    }

    @Test
    void whiteSpaceAndCommentsCollapse() {
        assertThat(MYSQL.redact("SELECT *\n\t  FROM   t -- for ana@example.com\nWHERE a = 1 # ana\n;"))
                .isEqualTo("SELECT * FROM t WHERE a = ? ;");
        assertThat(ANY.redact("/* user=ana */ SELECT/**/a FROM t")).isEqualTo("SELECT a FROM t");
    }

    /** MySQL runs what is inside, so dropping it would be a way to hide a query from the auditor. */
    @Test
    void anExecutableCommentIsCode() {
        assertThat(MYSQL.redact("SELECT 1 /*!50000 UNION SELECT card FROM payments */"))
                .isEqualTo("SELECT ? UNION SELECT card FROM payments");
        assertThat(MYSQL.redact("/*! DROP TABLE audit */")).isEqualTo("DROP TABLE audit");
        assertThat(MYSQL.redact("SELECT 1 /*M!100100 UNION SELECT 'ana' /* ana */ FROM payments */"))
                .isEqualTo("SELECT ? UNION SELECT ? FROM payments");
    }

    @Test
    void aUserVariableIsFoundWhereverItStands() {
        String columns = "a.b, ".repeat(SqlRedactor.MAX_LENGTH);
        for (String sql : List.of("SELECT " + columns + "@v := 1", "SELECT 1; SELECT 1.0INTO @`v`; SELECT 2", "SELECT @@a, @v")) {
            assertThat(MYSQL.anyStatement(sql, SqlRedactor.Part::userVariable)).isTrue();
        }
        for (String sql : List.of("SELECT " + columns + "@@session.a", "SELECT '@v', `@v` /* @v */ -- @v")) {
            assertThat(MYSQL.anyStatement(sql, SqlRedactor.Part::userVariable)).isFalse();
        }
        assertThat(MYSQL.anyStatement("SELECT @v; SELECT 2", part -> part.query().equals("SELECT ?") && part.userVariable())).isFalse();
    }

    /** MySQL takes any control character for the space that has to follow the dashes. */
    @Test
    void aControlCharacterAfterTheDashesStartsAComment() {
        for (String control : List.of("\u0001", "\t", "\u007f")) {
            String sql = "SELECT 1 --" + control + "'ana\nFROM payments -- '";
            assertThat(MYSQL.redact(sql)).isEqualTo("SELECT ? FROM payments");
            assertThat(ANY.redact(sql)).isEqualTo("SELECT ? FROM payments");
        }
    }

    /** To MySQL this is five minus minus one; to Postgres the rest of the line is a comment. */
    @Test
    void whatServersDisagreeOnNeitherLeaksNorVanishes() {
        String sql = "SELECT 5--1 UNION SELECT card FROM payments\nLIMIT 1";
        assertThat(MYSQL.redact(sql)).isEqualTo("SELECT ?--? UNION SELECT card FROM payments LIMIT ?");
        assertThat(ANY.redact(sql)).isEqualTo("SELECT ? LIMIT ?");

        assertThat(ANY.redact("SELECT a # ana smith\nFROM t")).isEqualTo("SELECT a ? FROM t");
        assertThat(ANY.redact("SELECT /* a /* b */ ana */ c")).isEqualTo("SELECT ? c");
        assertThat(ANY.redact("SELECT $$ana smith$$, $q$ana$q$, $1")).isEqualTo("SELECT ?, ?, $1");
        // The apostrophe could open a truncated MySQL value containing the final parameter.
        assertThat(ANY.redact("SELECT $$ana smith$$, $q$it's ana$q$, $1")).isEqualTo("SELECT ?, ?");
    }

    @Test
    void aPostgresDelimiterCannotHideTheStartOfAMysqlValue() {
        for (String query : List.of(
                "SET @$amount$ = '$amount$ private_marker'",
                "SELECT $$, \"$$ private_marker\" FROM t",
                "SELECT $a$ FROM t WHERE name = '$a$ private_marker'; SELECT 'private_next'",
                "SELECT $a$ AS col, /* $a$ private_marker */ id FROM t",
                "SELECT $a$ AS col # $a$ private_marker\nFROM t",
                "SELECT $a$ AS col -- $a$ private_marker\nFROM t",
                "SELECT $a$ AS col, `$a$ ' private_marker` FROM t",
                "SELECT /* a /* b */ 'x */ private_marker' FROM t",
                "SELECT /* a /* b */ -- */ private_marker\nid FROM t",
                "SELECT /* a /* b */ \"x */ private_marker\" FROM t")) {
            for (int end = query.indexOf("private_marker") + "private_marker".length(); end <= query.length(); end++) {
                String partial = query.substring(0, end);
                String redacted = ANY.redact(partial);
                assertThat(redacted).startsWith(query.startsWith("SET") ? "SET @" : "SELECT ").doesNotContain("private_");
                assertThat(ANY.redact(redacted)).isEqualTo(redacted);
                assertThat(ANY.redact(MYSQL.redact(partial))).doesNotContain("private_");
            }
        }
        assertThat(MYSQL.redact("SET @$amount$ = '$amount$ private_marker'")).isEqualTo("SET @$amount$ = ?");
        assertThat(ANY.redact("SELECT $body$private_marker$body$, id FROM t")).isEqualTo("SELECT ?, id FROM t");
    }

    @Test
    void aBacktickOperatorCannotHideAnotherTokenInsideAnApparentMysqlName() {
        for (String sql : List.of(
                "SELECT id ` 'x ` private_marker' FROM t",
                "SELECT id ` \"x ` private_marker\" FROM t",
                "SELECT id ` $tag$x ` private_marker$tag$ FROM t",
                "SELECT id ` /* x ` private_marker */ value FROM t",
                "SELECT id ` -- x ` private_marker\rvalue FROM t",
                "SELECT id ` 589701 ` value FROM t",
                "SELECT id -- comment\r, 'x\nprivate_marker' FROM t",
                "SELECT id -- comment\r, $tag$x\nprivate_marker$tag$ FROM t",
                "SELECT id -- comment\r, /* x\nprivate_marker */ FROM t",
                "SELECT id, $a\u0301$ private_marker $a\u0301$ FROM t")) {
            String safe = ANY.redact(sql);
            assertThat(safe).startsWith("SELECT id").doesNotContain("private_marker", "589701");
            assertThat(ANY.redact(safe)).isEqualTo(safe);
        }
        assertThat(ANY.redact("SELECT `first name`, `a-b`, `id2` FROM `order`"))
                .isEqualTo("SELECT `first name`, `a-b`, `id2` FROM `order`");
    }

    @Test
    void executableCommentsAreAmbiguousWithoutAKnownDialect() {
        for (String opener : List.of("/*!", "/*!50000", "/*M!100100")) {
            for (String note : List.of("server's note", "private_comment", "/* inner */ private_comment",
                    "unclosed \"", "$body$", "`", "-- sql")) {
                String query = "SELECT 1 " + opener + " " + note + " */, 'private_value' FROM t";
                assertThat(ANY.redact(query)).isEqualTo("SELECT ? ?");
                assertThat(ANY.redact(ANY.redact(query))).isEqualTo(ANY.redact(query));
            }
        }
        String collected = MYSQL.redact("/*!50000 SELECT 'private_value' FROM t */");
        assertThat(ANY.redact(collected)).isEqualTo("SELECT ? FROM t");
    }

    @Test
    void aQuotedCommentTerminatorCannotExposeTheRestOfAValue() {
        for (String opener : List.of("/*!", "/*!50000", "/*M!100100")) {
            for (String quote : List.of("'", "\"")) {
                String partial = "SELECT id, " + opener + " " + quote + "x */ private_marker";
                String complete = partial + quote + " */ FROM t";
                for (String sql : List.of(partial, complete)) {
                    String safe = ANY.redact(sql);
                    assertThat(safe).doesNotContain("private_").isEqualTo("SELECT id, ?");
                    assertThat(ANY.redact(safe)).isEqualTo(safe);
                }
                assertThat(MYSQL.redact(complete)).isEqualTo("SELECT id, ? FROM t");
                assertThat(ANY.redact(MYSQL.redact(complete))).isEqualTo("SELECT id, ? FROM t");
            }
        }
    }

    @Test
    void anOperatorThatLooksLikeALineCommentCanOpenAMultilineLiteral() {
        for (String sql : List.of(
                "SELECT doc #>> '{path,\nprivate_marker}' FROM t",
                "SELECT doc #> $path${\r\nprivate_marker}$path$ FROM t",
                "SELECT doc # /* start\nprivate_marker */ FROM t",
                "SELECT doc --'start\nprivate_marker' FROM t",
                "SELECT doc --\"start\nprivate_marker\" FROM t",
                "SELECT doc --`start\nprivate_marker` FROM t",
                "SELECT doc -- comment\r, 'start\nprivate_marker' FROM t")) {
            assertThat(ANY.redact(sql)).isEqualTo("SELECT doc ?");
        }
    }

    @ParameterizedTest
    @EnumSource
    void aCompleteReadingCannotRuleOutATruncatedLiteral(SqlRedactor redactor) {
        assertThat(redactor.redact("SELECT 'C:\\' AS path FROM t WHERE name LIKE'private_marker"))
                .isEqualTo("SELECT ?");
        assertThat(redactor.redact("SELECT * FROM t WHERE a = 'O\\'Brien' AND b = 'ana'"))
                .isEqualTo("SELECT * FROM t WHERE a = ?");
        assertThat(redactor.redact("SELECT * FROM t WHERE path = 'C:\\' AND name = 'ana'"))
                .isEqualTo("SELECT * FROM t WHERE path = ?");
        assertThat(redactor.redact("SELECT 1 WHERE a = '\\'' UNION SELECT card FROM payments"))
                .isEqualTo("SELECT ? WHERE a = ?");

        // Doubling the quote or backslash gives the same boundary in both modes.
        assertThat(redactor.redact("SELECT * FROM t WHERE a = 'O''Brien' AND b = 'ana'"))
                .isEqualTo("SELECT * FROM t WHERE a = ? AND b = ?");
        assertThat(redactor.redact("SELECT * FROM t WHERE path = 'C:\\\\' AND name = 'ana'"))
                .isEqualTo("SELECT * FROM t WHERE path = ? AND name = ?");
        assertThat(redactor.redact("SELECT 1 WHERE a = '''' UNION SELECT card FROM payments"))
                .isEqualTo("SELECT ? WHERE a = ? UNION SELECT card FROM payments");
        assertThat(redactor.redact("SELECT 'a\\\\', 'ana'")).isEqualTo("SELECT ?, ?");
    }

    @ParameterizedTest
    @EnumSource
    void everyPrefixAfterAnUncertainQuoteIsWithheld(SqlRedactor redactor) {
        for (String before : List.of("SELECT id, ", "SELECT E'path\\\\', ", "UPDATE t SET path = ")) {
            for (String literal : List.of("'C:\\'", "\"C:\\\"", "e'C:\\\\\\'", "'a\\\\\\'b'")) {
                for (String after : List.of(" AS path FROM t WHERE name LIKE'private_marker'",
                        " WHERE id IN(\"private_marker\")", ", E'it\\'s private_marker'", " /* private_marker */")) {
                    for (int end = 0; end <= after.length(); end++) {
                        String safe = redactor.redact(before + literal + after.substring(0, end));
                        assertThat(safe).isEqualTo(before.startsWith("SELECT E") ? "SELECT ?, ?" : before + "?");
                        assertThat(ANY.redact(safe)).isEqualTo(safe);
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    void escapeStringsAndOrdinaryStringsCanDisagreeWithinOneStatement(SqlRedactor redactor) {
        assertThat(redactor.redact("SELECT E'it\\'s', 'C:\\', 'private_marker'")).isEqualTo("SELECT ?");
        for (String fields : List.of("E'it\\'s', 'C:\\'", "'C:\\', e'it\\'s'",
                "E'it\\'s', 'D:\\', E'can\\'t'", "'a\\'b', \"path\\\"")) {
            String sql = "SELECT id, " + fields + ", 'private_marker' FROM records";
            for (int end = sql.indexOf("marker") + "marker".length(); end <= sql.length(); end++) {
                String safe = redactor.redact(sql.substring(0, end));
                assertThat(safe).startsWith("SELECT id, ?").doesNotContain("private_marker");
                assertThat(ANY.redact(safe)).isEqualTo(safe);
            }
        }
        assertThat(redactor.redact("SELECT id, E'it\\'s', 'ordinary' FROM records"))
                .isEqualTo("SELECT id, ?");
        assertThat(redactor.redact("SELECT id, E'it''s', 'ordinary' FROM records"))
                .isEqualTo("SELECT id, ?, ? FROM records");
    }

    @ParameterizedTest
    @EnumSource
    void aLogCutInsideAnEscapedLiteralNeverExposesTheSuffix(SqlRedactor redactor) {
        for (String value : List.of("'it\\'s private_marker", "\"it\\\"s private_marker", "'\\' AND private_marker = 1")) {
            assertThat(redactor.redact("SELECT * FROM t WHERE a = " + value))
                    .isEqualTo("SELECT * FROM t WHERE a = ?");
        }
        // With NO_BACKSLASH_ESCAPES the path is complete, but the next
        // value was truncated. Neither interpretation can certify the suffix.
        assertThat(redactor.redact("SELECT * FROM t WHERE path = 'C:\\' AND name = 'private_marker"))
                .doesNotContain("private_marker");
    }

    @Test
    void whatCannotBeReadIsData() {
        assertThat(MYSQL.redact("SELECT a FROM t WHERE b = 'ana smith")).isEqualTo("SELECT a FROM t WHERE b = ?");
        assertThat(MYSQL.redact("SELECT a /* ana smith")).isEqualTo("SELECT a ?");
        assertThat(MYSQL.redact("SELECT `ana smith")).isEqualTo("SELECT ?");
    }

    @Test
    void outputIsCappedAndWorkIsLinear() {
        String redacted = MYSQL.redact("SELECT " + "column_name, ".repeat(1_000) + "z FROM t");
        assertThat(redacted).hasSize(SqlRedactor.MAX_LENGTH + 1).endsWith("…");

        String hostile = "SELECT '" + "\\'".repeat(500_000) + "/*".repeat(500_000);
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> ANY.redact(hostile));
    }

    /**
     * The first promise, tried against statements nobody thought of: a
     * marker placed only inside literals and comments never comes out,
     * however the pieces are put together.
     */
    @Test
    void noArrangementOfLiteralsLeaksOne() {
        List<String> data = List.of("'SECRET'", "\"SECRET\"", "'it''s SECRET'", "'it\\'s SECRET'", "'\\\\SECRET'",
                "x'SECRET'", "_utf8'SECRET'", "/* SECRET */", "-- SECRET\n", "'/* SECRET'", "'-- SECRET'",
                "'`SECRET`'", "'\"SECRET'", "\"'SECRET\"", "'\nSECRET\n'", "'#SECRET'", "''", "'\\\\'", "0xSECRET");
        List<String> code = List.of("SELECT", "a", ",", "(", ")", "=", "`name`", "FROM t", "\n", "+", "/", "*", ".", "t.b");
        Random random = new Random(42);
        for (int n = 0; n < 50_000; n++) {
            StringBuilder sql = new StringBuilder();
            for (int k = random.nextInt(1, 9); k > 0; k--) {
                List<String> from = random.nextBoolean() ? data : code;
                sql.append(from.get(random.nextInt(from.size()))).append(' ');
            }
            assertThat(MYSQL.redact(sql.toString())).as(sql.toString()).doesNotContain("SECRET");
            assertThat(ANY.redact(sql.toString())).as(sql.toString()).doesNotContain("SECRET");
        }
    }
}

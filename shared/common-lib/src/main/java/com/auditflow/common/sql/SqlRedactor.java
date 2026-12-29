package com.auditflow.common.sql;

import java.util.Arrays;
import java.util.function.Predicate;

/**
 * Keeps the shape of a SQL statement and removes the data in it.
 *
 * <p>{@code SELECT * FROM users WHERE email = 'ana@example.com' LIMIT 5}
 * becomes {@code SELECT * FROM users WHERE email = ? LIMIT ?}: enough to
 * say who touched which table and how, without the audit trail becoming
 * the leak it exists to detect. It matters more here than in a log file.
 * What we store is locked against deletion for a year, so a customer's
 * phone number that gets in cannot be taken out again.
 *
 * <p>Two promises, which pull in opposite directions:
 *
 * <ul>
 *   <li><b>No literal gets through.</b> Strings, numbers, truth values,
 *       nulls and comments are data in every spelling a server accepts: {@code 0x3132},
 *       {@code x'31'}, {@code _utf8'a'}, {@code 1e5}, {@code $$a$$}.
 *       Whatever cannot be read with certainty counts as data.</li>
 *   <li><b>Keep unambiguous code.</b> Someone hiding a query from the
 *       auditor would dress it up as something we drop. So the inside of an
 *       executable comment is read as code at a known MySQL source. When
 *       the dialect is unknown, its opening delimiter and the rest of the
 *       query become {@code ?}. Other removed content leaves a {@code ?}
 *       behind unless it is a comment to every server.</li>
 * </ul>
 *
 * <p>The hard case is a backslash before a quote. {@code 'a\'} is a whole
 * string to one server and an unfinished one to another, depending on a
 * session setting we cannot see. A log may end inside the next literal,
 * and PostgreSQL escape strings can mix rules within one statement.
 * Once quote boundaries disagree, withhold the uncertain suffix.
 */
public enum SqlRedactor {

    /** As MySQL and MariaDB read it: {@code #} starts a comment, {@code --} only does so before a space or control character. */
    MYSQL,

    /**
     * For a statement from a server we know nothing about. Text that is a
     * comment to one kind of server and code to another is replaced with
     * {@code ?}, so it neither leaks nor vanishes.
     */
    ANY;

    /** Longer output is cut here and ends in an ellipsis. */
    public static final int MAX_LENGTH = 2_000;

    /** What each character of a statement is. */
    private static final byte SPACE = 0;
    private static final byte CODE = 1;
    private static final byte DATA = 2;

    /** @return the statement without its data, on one line; null for null */
    public String redact(String sql) {
        return inspect(sql).query();
    }

    /**
     * The collector needs to know when a quote could have hidden an entire clause, and when there is a comment that
     * some servers run. {@link #MYSQL} keeps what is in it as code, but the version of the server decides.
     */
    public record Redaction(String query, boolean ambiguousQuote, boolean executableComment) {}

    public Redaction inspect(String sql) {
        if (sql == null) {
            return new Redaction(null, false, false);
        }
        Reading reading = read(sql);
        return new Redaction(render(sql, reading.kinds, 0, sql.length()), reading.ambiguousQuote,
                reading.executableComment);
    }

    private Reading read(String sql) {
        Reading reading = new Reading(sql, this == ANY);
        if (this == ANY && (sql.indexOf('$') >= 0 || sql.contains("/*") || sql.indexOf('`') >= 0)) {
            // PostgreSQL dollar strings and nested comments may swallow a
            // MySQL opener. MySQL backticks can hide a PostgreSQL opener.
            // Read the entire log under both grammars, even if truncated.
            Reading mysql = new Reading(sql, false);
            retainCommonCode(reading.kinds, mysql.kinds);
            reading.ambiguousQuote |= mysql.ambiguousQuote;
        }
        return reading;
    }

    /**
     * One of several statements that were sent at once.
     *
     * @param query        without its data, cut at {@link #MAX_LENGTH}
     * @param userVariable whether there is a MySQL user variable anywhere in it, also in the part that was cut off
     */
    public record Part(String query, boolean userVariable) {}

    /**
     * Whether one of the statements passes the test. A long first one hides no other. Text after the last semicolon
     * counts as a statement, even when there is none.
     */
    public boolean anyStatement(String sql, Predicate<Part> test) {
        byte[] kinds = read(sql).kinds;
        boolean variable = false;
        for (int start = 0, i = 0; i <= kinds.length; i++) {
            if (i == kinds.length || kinds[i] == CODE && sql.charAt(i) == ';') {
                if (test.test(new Part(render(sql, kinds, start, i), variable))) {
                    return true;
                }
                start = i + 1;
                variable = false;
            } else if (kinds[i] == CODE && sql.charAt(i) == '@') {
                boolean system = sql.startsWith("@@", i);
                variable |= !system;
                i += system ? 1 : 0;
            }
        }
        return false;
    }

    private static void retainCommonCode(byte[] agreed, byte[] other) {
        for (int i = 0; i < agreed.length; i++) {
            if (agreed[i] != other[i]) {
                agreed[i] = DATA;
            }
        }
    }

    private static String render(String sql, byte[] kinds, int from, int to) {
        StringBuilder out = new StringBuilder(Math.min(to - from, MAX_LENGTH + 1));
        byte previous = SPACE;
        for (int i = from; i < to; i++) {
            byte kind = kinds[i];
            if (kind != SPACE && !(kind == DATA && previous == DATA)) {
                if (previous == SPACE && !out.isEmpty()) {
                    out.append(' ');
                }
                if (out.length() >= MAX_LENGTH) {
                    return out.append('…').toString();
                }
                out.append(kind == CODE ? sql.charAt(i) : '?');
            }
            previous = kind;
        }
        return out.toString();
    }

    /** One pass over the statement using one dialect's token boundaries. */
    private final class Reading {

        private final String sql;
        private final boolean postgresBoundaries;
        private final byte[] kinds;
        private boolean ambiguousQuote;
        private boolean executableComment;
        private boolean inExecutableComment;

        Reading(String sql, boolean postgresBoundaries) {
            this.sql = sql;
            this.postgresBoundaries = postgresBoundaries;
            this.kinds = new byte[sql.length()];
            for (int i = 0; i < sql.length(); ) {
                i = token(i);
            }
        }

        /** Classifies the token that starts at {@code i} and returns where the next one starts. */
        private int token(int i) {
            char c = sql.charAt(i);
            char next = at(i + 1);
            if (c == '\'' || c == '"') {
                return string(i, i);
            }
            if (c == '`' && !postgresBoundaries) {
                return quotedName(i);
            }
            if (c == '/' && next == '*') {
                return blockComment(i);
            }
            if (c == '*' && next == '/' && inExecutableComment) {
                inExecutableComment = false;
                return i + 2;
            }
            if (c == '-' && next == '-') {
                boolean commentToEveryone = i + 2 >= sql.length() || sql.charAt(i + 2) <= ' ' || sql.charAt(i + 2) == '\u007f';
                if (commentToEveryone || SqlRedactor.this == ANY) {
                    return lineComment(i, !commentToEveryone);
                }
            }
            if (c == '#') {
                return lineComment(i, SqlRedactor.this == ANY);
            }
            if (c == '$' && postgresBoundaries) {
                int end = dollarQuotedEnd(i);
                if (end > i) {
                    return mark(i, end, DATA);
                }
            }
            if (Character.isDigit(c) || c == '.' && Character.isDigit(next) && !isWordPart(at(i - 1))) {
                return mark(i, numberEnd(i), DATA);
            }
            if (isWordPart(c)) {
                return word(i);
            }
            if (c == '\\') {
                return mark(i, i + 1, DATA);
            }
            return c > ' ' && c < 127 ? mark(i, i + 1, CODE) : i + 1;
        }

        /** @param start before the quote when the string has a prefix, as in {@code x'31'} */
        private int string(int start, int open) {
            char quote = sql.charAt(open);
            int i = open + 1;
            while (i < sql.length()) {
                char c = sql.charAt(i);
                if (c == '\\') {
                    // Consume backslashes in pairs. Only an odd run before
                    // the matching quote can change where the value ends.
                    if (at(i + 1) == quote) {
                        ambiguousQuote = true;
                        return mark(start, sql.length(), DATA);
                    }
                    i += 2;
                } else if (c != quote) {
                    i++;
                } else if (at(i + 1) == quote) {
                    i += 2;
                } else {
                    return mark(start, i + 1, DATA);
                }
            }
            return mark(start, sql.length(), DATA);
        }

        /** Kept when it looks like a name. As a column alias it can hold anything. */
        private int quotedName(int open) {
            int close = sql.indexOf('`', open + 1);
            if (close < 0) {
                return mark(open, sql.length(), DATA);
            }
            boolean name = close > open + 1 && !Character.isDigit(sql.charAt(open + 1));
            for (int i = open + 1; i < close && name; i++) {
                char c = sql.charAt(i);
                name = isWordPart(c) || c == ' ' || c == '.' || c == '-';
                // A PostgreSQL operator can surround a literal or comment
                // that looks like part of a name. Mask the whole name to
                // avoid leaving a partial identifier on the next pass.
                if (SqlRedactor.this == ANY && (c == '$' || sql.startsWith("--", i)
                        || !isWordPart(at(i - 1)) && (Character.isDigit(c) || bareValue(i)))) {
                    name = false;
                }
            }
            if (name && SqlRedactor.this == ANY) {
                for (int i = open; i <= close; i++) {
                    kinds[i] = sql.charAt(i) == ' ' ? SPACE : CODE;
                }
                return close + 1;
            }
            return mark(open, close + 1, name ? CODE : DATA);
        }

        private int blockComment(int open) {
            int executable = sql.startsWith("/*!", open) ? open + 3 : sql.startsWith("/*M!", open) ? open + 4 : -1;
            executableComment |= executable > 0;
            if (executable > 0 && SqlRedactor.this == ANY) {
                // A comment terminator in PostgreSQL can be inside a quoted
                // MySQL value. Neither reading can certify the suffix alone.
                return mark(open, sql.length(), DATA);
            }
            if (executable > 0 && !inExecutableComment) {
                inExecutableComment = true;
                // an optional server version, then code
                int i = executable;
                while (i < executable + 6 && Character.isDigit(at(i))) {
                    i++;
                }
                return i;
            }
            int close = sql.indexOf("*/", open + 2);
            if (close < 0) {
                return mark(open, sql.length(), DATA);
            }
            int nested = postgresBoundaries ? sql.indexOf("/*", open + 2) : -1;
            if (nested >= 0 && nested < close) {
                // Postgres nests comments and MySQL does not: they disagree on where this one ends
                return mark(open, nestedEnd(open), DATA);
            }
            // A second executable opener inside MySQL code is ambiguous.
            return executable > 0 ? mark(open, close + 2, DATA) : close + 2;
        }

        private int nestedEnd(int open) {
            int depth = 0;
            for (int i = open; i < sql.length() - 1; i++) {
                if (sql.startsWith("/*", i)) {
                    depth++;
                    i++;
                } else if (sql.startsWith("*/", i)) {
                    i++;
                    if (--depth == 0) {
                        return i + 1;
                    }
                }
            }
            return sql.length();
        }

        /** {@code $$...$$} or {@code $tag$...$tag$}, a string to Postgres; {@code open} itself when it is neither. */
        private int dollarQuotedEnd(int open) {
            int tag = open + 1;
            // PostgreSQL accepts non-ASCII tag characters, including
            // combining marks that Character.isLetterOrDigit excludes.
            while ((isWordPart(at(tag)) || at(tag) >= 128) && at(tag) != '$') {
                tag++;
            }
            if (at(tag) != '$') {
                return open;
            }
            String delimiter = sql.substring(open, tag + 1);
            int close = sql.indexOf(delimiter, tag + 1);
            return close < 0 ? sql.length() : close + delimiter.length();
        }

        /** Whatever is glued to the digits goes with them: {@code 1e-5}, {@code 0xFF}, {@code 3.14}, {@code 555_0142}. */
        private int numberEnd(int start) {
            boolean hex = at(start + 1) == 'x' || at(start + 1) == 'X';
            int i = start;
            while (true) {
                char c = at(i);
                boolean exponentSign = (c == '-' || c == '+') && !hex
                        && (at(i - 1) == 'e' || at(i - 1) == 'E') && Character.isDigit(at(i + 1));
                if (!isWordPart(c) && c != '.' && !exponentSign) {
                    return i;
                }
                i++;
            }
        }

        private int word(int start) {
            int end = start;
            while (isWordPart(at(end))) {
                end++;
            }
            if ((at(end) == '\'' || at(end) == '"') && isStringPrefix(sql.substring(start, end))) {
                return string(start, end);
            }
            return mark(start, end, bareValue(start) ? DATA : CODE);
        }

        /** Match whole tokens only. Names such as is_true or nullable stay visible. */
        private boolean bareValue(int start) {
            return matchesWord(start, "TRUE") || matchesWord(start, "FALSE") || matchesWord(start, "NULL");
        }

        private boolean matchesWord(int start, String value) {
            return sql.regionMatches(true, start, value, 0, value.length())
                    && !isWordPart(at(start + value.length()));
        }

        private int lineComment(int from, boolean couldBeCode) {
            int newline = sql.indexOf('\n', from);
            int end = newline < 0 ? sql.length() : newline;
            if (SqlRedactor.this == ANY && newline >= 0) {
                // A PostgreSQL operator like #>> or MySQL subtraction like --1
                // may precede a literal or comment spanning the next line. Once
                // its opener is hidden we cannot safely resume scanning as code.
                for (int i = from; i < end; i++) {
                    char c = sql.charAt(i);
                    if (c == '\r' && i + 1 < end) {
                        couldBeCode = true; // servers disagree on a bare CR as a line ending
                    }
                    if (couldBeCode && ("'\"`$".indexOf(c) >= 0 || sql.startsWith("/*", i))) {
                        return mark(from, sql.length(), DATA);
                    }
                }
            }
            return couldBeCode ? mark(from, end, DATA) : end;
        }

        private int mark(int from, int to, byte kind) {
            Arrays.fill(kinds, from, to, kind);
            return to;
        }

        /** The character there, or a space outside the statement. */
        private char at(int i) {
            return i >= 0 && i < sql.length() ? sql.charAt(i) : ' ';
        }
    }

    /** {@code x'..'}, {@code b'..'}, {@code n'..'}, {@code e'..'} and a character set, {@code _utf8'..'}. */
    private static boolean isStringPrefix(String word) {
        return word.charAt(0) == '_' || word.length() == 1 && "xXbBnNeE".contains(word);
    }

    private static boolean isWordPart(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }
}

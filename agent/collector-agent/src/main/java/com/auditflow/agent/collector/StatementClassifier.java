package com.auditflow.agent.collector;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.sql.SqlRedactor;

import java.text.Normalizer;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * What a statement is to an auditor: a type, a verb and its text without the
 * data in it. Or nothing, when it is the session chatter every driver sends.
 *
 * <p>It is judged by its redacted text. So no data can end up in the answer,
 * and neither a string nor a comment can pass for code: writing
 * {@code general_log} in a comment does not hide a statement, and does not
 * make it look like an attack either.
 *
 * <p>Where a statement can be read in more than one way, the most serious
 * reading counts. Being called worse than it is costs somebody a look. Being
 * called better is how a statement hides.
 */
final class StatementClassifier {

    /** Somebody changed or stopped the auditing itself. */
    static final String AUDIT_CONFIG_CHANGE = "AUDIT_CONFIG_CHANGE";

    /** The action of a statement that starts with none of the {@link #VERBS}. */
    static final String OTHER = "OTHER";

    /**
     * @param query   the statement without its data
     * @param silence whether it can take a session out of the log. A value is data, and a statement that fails is
     *                logged like any other, so this says neither which value it set nor whether it did
     * @param lasting whether it leaves something behind that can do so later, unseen and also after a restart
     * @param defines whether it can define a routine, trigger or event. Only known of a whole statement
     */
    record Finding(EventType type, String action, String query, boolean silence, boolean lasting, boolean defines) {
    }

    /** From harmless to serious. */
    private enum Kind {
        ORDINARY(EventType.DATABASE_QUERY),
        EXPORT(EventType.DATA_EXPORT),
        PERMISSION(EventType.PERMISSION_CHANGE),
        AUDITING(EventType.PERMISSION_CHANGE);

        private final EventType type;

        Kind(EventType type) {
            this.type = type;
        }
    }

    private record Judgement(Kind kind, String verb) {

        Judgement or(Judgement other) {
            return other.kind.compareTo(kind) > 0 ? other : this;
        }
    }

    private static final Set<String> VERBS = Set.of((
            "ALTER ANALYZE BEGIN BINLOG CACHE CALL CHANGE CHECK CHECKSUM CLONE COMMIT CREATE DEALLOCATE DELETE DESC "
            + "DESCRIBE DO DROP EXECUTE EXPLAIN FLUSH GET GRANT HANDLER HELP IMPORT INSERT INSTALL KILL LOAD LOCK "
            + "OPTIMIZE PREPARE PURGE RELEASE RENAME REPAIR REPLACE RESET RESIGNAL RESTART REVOKE ROLLBACK SAVEPOINT "
            + "SELECT SET SHOW SHUTDOWN SIGNAL START STOP TABLE TRUNCATE UNINSTALL UNLOCK UPDATE USE VALUES WITH XA")
            .split(" "));

    private static final String NAME = "(?:[\\p{L}\\p{N}_$]+|`[^`]+`|\\?)";
    private static final String VARIABLE = "@@(?:(?:GLOBAL|SESSION|LOCAL)\\.)?\\w+(?: AS " + NAME + ")?";
    private static final String BY_NAME = "`?VARIABLE_NAME`? ?(?:= ?\\?|LIKE \\?|IN ?\\(\\?(?: ?, ?\\?)*+\\))";

    /**
     * All there is to drop, matched from the first character to the last:
     * most of these can also carry a subselect, a second assignment or an
     * {@code INTO OUTFILE}, and are not chatter then. The repetitions are
     * possessive ({@code *+}) because the others recurse, and a list of 500
     * variables must not overflow the stack.
     */
    private static final Pattern CHATTER = Pattern.compile(String.join("|",
            "SET (?:SESSION |LOCAL |@@(?:(?:SESSION|LOCAL)\\.)?)?AUTOCOMMIT ?:?= ?(?:\\?|ON|OFF|TRUE|FALSE|DEFAULT)",
            "SET NAMES " + NAME + "(?: COLLATE " + NAME + ")?",
            "SET (?:SESSION |LOCAL )?TRANSACTION [A-Z ,]+",
            "SELECT " + VARIABLE + "(?: ?, ?" + VARIABLE + ")*+(?: LIMIT \\?)?",
            "SHOW WARNINGS",
            "SHOW (?:GLOBAL |SESSION |LOCAL )?VARIABLES(?: LIKE \\?| WHERE " + BY_NAME + "(?: OR " + BY_NAME + ")*+)?",
            "USE " + NAME), Pattern.CASE_INSENSITIVE);

    /** What decides whether statements are logged, and where. */
    private static final String LOGGING = "(?:" + named("general_log", "") + "(?:_file)?|" + named("log_output", "") + "|"
            + named("sql_log_off", "") + "|" + named("log_raw", "") + ")\\b";
    /** In a session with another character set, a letter with an accent is not UTF-8. Nobody can say which one it was. */
    private static final String UNREADABLE = "|(?=\ufffd)[\ufffd\\d]{1,6}";
    private static final Pattern SILENCE = Pattern.compile(named("sql_log_off", UNREADABLE), Pattern.CASE_INSENSITIVE);
    /** From its middle, because long binary data is full of letters that nobody can read. */
    private static final Pattern TIME_ZONE = Pattern.compile("_(?<=" + named("time_", UNREADABLE) + ")"
            + named("zone", UNREADABLE) + "(?![\\w$])", Pattern.CASE_INSENSITIVE);
    private static final Pattern SET = Pattern.compile("SET(?![\\w$])", Pattern.CASE_INSENSITIVE);
    private static final Pattern DEFINES = Pattern.compile("(?:CREATE|ALTER)\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern ROUTINE = Pattern.compile("(?:PROCEDURE|FUNCTION|TRIGGER|EVENT|LIBRARY)\\b", Pattern.CASE_INSENSITIVE);
    /** {@code user} can be the name of a definer, so a kind counts only where the grammar has it. */
    private static final String DEFINER = "DEFINER ?= ?(?:`|\\?|[\\w$]+)(?: ?@ ?(?:`|\\?|[\\w$.]+))?(?: ?\\( ?\\))?(?: |(?<=[`?)]))";
    private static final Pattern CANNOT_ACT_LATER = Pattern.compile("^[ (]*(?:CREATE|ALTER) (?:OR REPLACE |TEMPORARY |IGNORE "
            + "|UNIQUE |FULLTEXT |SPATIAL |UNDO |ALGORITHM ?= ?\\w+ |SQL SECURITY \\w+ |JSON |RELATIONAL |DUALITY |MATERIALIZED |" + DEFINER + ")*+(?:TABLE|INDEX|VIEW"
            + "|USER|ROLE|DATABASE|SCHEMA|SERVER|TABLESPACE|LOGFILE|INSTANCE|RESOURCE|REFERENCE)\\b", Pattern.CASE_INSENSITIVE);
    /**
     * These can carry data and read a setting, but they neither run the one nor change the other. A trigger or function
     * cannot run it either. A procedure can, so CALL is not here.
     */
    private static final Set<String> CANNOT_SILENCE = Set.of((
            "ANALYZE BEGIN CHECK CHECKSUM COMMIT DELETE DESC DESCRIBE DO DROP EXPLAIN FLUSH GRANT HANDLER HELP INSERT KILL "
            + "LOAD LOCK OPTIMIZE RELEASE RENAME REPAIR REPLACE REVOKE ROLLBACK SAVEPOINT SELECT SHOW START TABLE TRUNCATE "
            + "UNLOCK UPDATE USE VALUES WITH").split(" "));
    /** What an application stores a picture with. */
    private static final Set<String> STORES = Set.of("INSERT", "REPLACE", "UPDATE");
    /**
     * What ends in another place for the server than for {@link SqlRedactor}. In some character sets a space is not
     * ASCII, and a quote or backslash can be the second half of the character before it.
     */
    private static final Pattern OTHER_BOUNDARY = Pattern.compile("--[^\\x00-\\x7f]|[^\\x00-\\x7f](?:`|\\\\+['\"])");
    private static final Pattern ANOTHER_STATEMENT = Pattern.compile(";[\\s;]*+\\S");
    /** A digit in front is the version in an executable comment. */
    private static final String WORD = "(?<![A-Za-z_$])";
    private static final Pattern LOGGING_WORD = Pattern.compile(WORD + LOGGING, Pattern.CASE_INSENSITIVE);
    /** Not {@code app.general_log}, a table of the customer's own, nor {@code @log_output}, a variable of the session's. */
    private static final Pattern LOGGING_NAME =
            Pattern.compile("(?<![\\w$.@])(?:mysql\\.|@@(?:\\w+\\.)?)?" + LOGGING, Pattern.CASE_INSENSITIVE);
    /** With CREATE, because a routine or an event can do it later, and what a routine does is not in the log. */
    private static final Set<String> CHANGES_LOGGING =
            Set.of("SET", "RESET", "TRUNCATE", "DELETE", "DROP", "RENAME", "ALTER", "REVOKE", "CREATE");

    /** GRANT and REVOKE are reserved words: wherever they stand, also inside a routine, they are the statement. */
    private static final Pattern PERMISSION = Pattern.compile(
            "^[ (]*(?:(?:CREATE|ALTER|DROP|RENAME) USER|(?:CREATE|DROP) ROLE|SET (?:PASSWORD|ROLE|DEFAULT ROLE))\\b"
            + "|\\b(?:GRANT|REVOKE)\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern PERMISSION_WORD = Pattern.compile(WORD + "(?:GRANT|REVOKE)\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern CHANGES = Pattern.compile(WORD + "(?:CREATE|ALTER|DROP|RENAME|SET)\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern ACCOUNT = Pattern.compile(WORD + "(?:USER|ROLE|PASSWORD)\\b", Pattern.CASE_INSENSITIVE);

    private static final Pattern EXPORT = Pattern.compile("\\bINTO (?:OUT|DUMP)FILE\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern EXPORT_WORD = Pattern.compile(WORD + "(?:OUT|DUMP)FILE\\b", Pattern.CASE_INSENSITIVE);
    private static final Set<String> CANNOT_EXPORT = Set.of("INSERT", "REPLACE", "UPDATE", "DELETE", "LOAD");

    private static final Pattern FIRST_WORD = Pattern.compile("^[ (]*(\\w+)");
    /** The text ended before the verb did, or in a comment before it. */
    private static final Pattern NO_VERB = Pattern.compile("^[ (]*(?:\\w*$|[^ (\\w])");
    private static final Pattern WORD_OR_BRACKET = Pattern.compile("\\w+|[()]");
    private static final Set<String> AFTER_WITH = Set.of("SELECT", "INSERT", "UPDATE", "DELETE");

    private StatementClassifier() {
    }

    /**
     * @param cut whether the statement went on after this. What is missing can be anything, so such a statement
     *            is always worth recording, and whether it can leave the log is up to those who saw all of it
     * @return empty when the statement did nothing worth recording
     */
    static Optional<Finding> classify(String statement, LogRow.Cut cut) {
        var redaction = SqlRedactor.MYSQL.inspect(statement);
        String query = redaction.query();
        boolean executable = redaction.executableComment();
        boolean bounded = isBounded(redaction, statement);
        // Whether a backslash can end a string is up to the session. The
        // redactor cannot know, and a "?" it leaves may then stand for code.
        boolean certain = bounded && statement.indexOf('\\') < 0;
        boolean whole = cut == LogRow.Cut.NO;
        if (whole && (bounded && query.isEmpty() || certain && CHATTER.matcher(query).matches())) {
            return Optional.empty();
        }
        Judgement worst = judge(query, certain);
        // log_raw puts everything a client sends at once into one row
        for (String part : query.split(";")) {
            worst = worst.or(judge(part, certain));
        }
        if (!bounded || query.length() > SqlRedactor.MAX_LENGTH) {
            boolean open = executable || !bounded && !onlyFirst(statement, worst.verb);
            worst = worst.or(judgeUnseen(statement, worst.verb, open));
        } else if (statement.indexOf('"') >= 0) {
            // with ANSI_QUOTES, which any session can set, "general_log" is a name and not a string
            worst = worst.or(judge(SqlRedactor.MYSQL.redact(statement.replace('"', '`')), certain));
        }
        boolean lasting = cut == LogRow.Cut.LASTING;
        boolean silence = !whole && cut != LogRow.Cut.HARMLESS;
        if (cut == LogRow.Cut.UNKNOWN) {
            // What such a comment says can be no part of the statement, and hide what is
            lasting = executable || SqlRedactor.MYSQL.anyStatement(statement, StatementClassifier::canActLater);
        }
        boolean names = whole && SILENCE.matcher(statement).find();
        boolean defines = whole && inOrder(statement, DEFINES, ROUTINE);
        if ((names || defines) && !provenHarmless(statement, bounded, executable)) {
            silence = names;
            lasting = names && defines;
            worst = names ? worst.or(new Judgement(Kind.AUDITING, worst.verb)) : worst;
        } else {
            defines = false;
        }
        return Optional.of(new Finding(worst.kind.type, worst.kind == Kind.AUDITING ? AUDIT_CONFIG_CHANGE : worst.verb,
                query.isEmpty() ? null : query, silence, lasting, defines));
    }

    /** Whether it is certain where the strings and comments of a statement end. */
    private static boolean isBounded(SqlRedactor.Redaction redaction, String statement) {
        return !redaction.ambiguousQuote() && !redaction.executableComment() && !OTHER_BOUNDARY.matcher(statement).find();
    }

    /** Whether a whole statement can set a time zone. Drivers ask for it, and the time zone tables have longer names. */
    static boolean canSetTimeZone(String statement) {
        return TIME_ZONE.matcher(statement).find() && SET.matcher(statement).find();
    }

    /** MySQL finds a variable whatever accents its letters have. */
    private static String named(String variable, String orElse) {
        return variable.chars().mapToObj(letter -> letter == '_' ? "_"
                : IntStream.rangeClosed(0x80, 0x1eff).filter(other -> isAccented(other, letter)).mapToObj(Character::toString)
                .collect(Collectors.joining("", "(?:[" + (char) letter, "]" + orElse + ")"))).collect(Collectors.joining());
    }

    private static boolean isAccented(int other, int letter) {
        return other == '\u00df' && letter == 's' || other == '\u0131' && letter == 'i' || Character.isLetter(other)
                && Normalizer.normalize(Character.toString(other), Normalizer.Form.NFKD).toLowerCase(Locale.ROOT).charAt(0) == letter;
    }

    /**
     * Whether this can neither take a session out of the log nor leave something behind that does, whatever its data
     * says. Data can be what somebody typed into an application.
     *
     * @param bounded whether it is certain where its strings and comments end. If not, the verb of the first statement
     *                still is, because nothing before it can be a string
     */
    private static boolean provenHarmless(String statement, boolean bounded, boolean executable) {
        return !executable && (bounded || !ANOTHER_STATEMENT.matcher(statement).find() && statement.indexOf('@') < 0)
                && !SqlRedactor.MYSQL.anyStatement(statement, part -> !part.query().isEmpty() && canSilence(part, bounded));
    }

    /**
     * Whether what is visible of a long statement shows no sign of leaving the log or of setting a time zone. MySQL
     * cannot search one in another character set for a name with accents. Most of those store a picture, which can have
     * any character in it. So where a string ends matters to them only if a name is visible.
     */
    static boolean startsHarmless(String visible) {
        var redaction = SqlRedactor.MYSQL.inspect(visible);
        if (redaction.executableComment() || SqlRedactor.MYSQL.anyStatement(visible, part -> canSilence(part, false))) {
            return false;
        }
        return isBounded(redaction, visible) || STORES.contains(verb(redaction.query(), false))
                && (!SILENCE.matcher(visible).find() && !TIME_ZONE.matcher(visible).find() || provenHarmless(visible, false, false));
    }

    /** A user variable can keep a text that a procedure runs later. */
    private static boolean canSilence(SqlRedactor.Part part, boolean bounded) {
        String code = part.query().replaceAll("`[^`]*`", "`");
        return CANNOT_SILENCE.contains(verb(code, false)) ? part.userVariable()
                : !bounded || !CANNOT_ACT_LATER.matcher(code).find();
    }

    /** Whether a verb that is certain to be the first rules out everything else, because no other statement follows. */
    private static boolean onlyFirst(String statement, String verb) {
        return CANNOT_SILENCE.contains(verb) && !ANOTHER_STATEMENT.matcher(statement).find();
    }

    /** Whether a statement that nobody has the end of can turn out to define a routine, trigger or event. */
    private static boolean canActLater(SqlRedactor.Part part) {
        String code = part.query().replaceAll("`[^`]*`", "`");
        String verb = verb(code, false);
        if (verb.equals("CREATE") || verb.equals("ALTER")) {
            return !CANNOT_ACT_LATER.matcher(code).find();
        }
        return verb.equals(OTHER) && NO_VERB.matcher(code).find();
    }

    private static boolean inOrder(String statement, Pattern first, Pattern then) {
        Matcher found = first.matcher(statement);
        return found.find() && then.matcher(statement).find(found.end());
    }

    private static Judgement judge(String redacted, boolean certain) {
        String code = redacted.replaceAll("`[^`]*`", "`");
        String verb = verb(code, certain);
        String names = redacted.replace("`", "").replaceAll(" ?\\. ?", ".");
        if (CHANGES_LOGGING.contains(verb) && LOGGING_NAME.matcher(names).find()) {
            return new Judgement(Kind.AUDITING, verb);
        }
        if (PERMISSION.matcher(code).find()) {
            return new Judgement(Kind.PERMISSION, verb);
        }
        return new Judgement(EXPORT.matcher(code).find() ? Kind.EXPORT : Kind.ORDINARY, verb);
    }

    /**
     * Padding beyond {@link SqlRedactor#MAX_LENGTH} or an ambiguous quote
     * can hide the part that matters. Search the original, including strings
     * and comments, but return only a classification and the known verb.
     *
     * @param open whether the verb rules nothing out, as with an executable comment
     */
    private static Judgement judgeUnseen(String statement, String verb, boolean open) {
        if (couldContain(statement, LOGGING_WORD, open || CHANGES_LOGGING.contains(verb))) {
            return new Judgement(Kind.AUDITING, verb);
        }
        if (open && (PERMISSION_WORD.matcher(statement).find() || inOrder(statement, CHANGES, ACCOUNT))) {
            return new Judgement(Kind.PERMISSION, verb);
        }
        boolean export = couldContain(statement, EXPORT_WORD, open || !CANNOT_EXPORT.contains(verb));
        return new Judgement(export ? Kind.EXPORT : Kind.ORDINARY, verb);
    }

    private static boolean couldContain(String statement, Pattern word, boolean possibleInFirstStatement) {
        // A semicolon in an uncertain suffix may start a different statement.
        // The first verb cannot rule out anything beyond that point.
        int start = possibleInFirstStatement ? 0 : statement.indexOf(';');
        return start >= 0 && word.matcher(statement).find(start);
    }

    private static String verb(String code, boolean certain) {
        Matcher first = FIRST_WORD.matcher(code);
        String word = first.find() ? first.group(1).toUpperCase(Locale.ROOT) : "";
        if (word.equals("WITH") && certain) {
            return verbAfterWith(code);
        }
        return VERBS.contains(word) ? word : OTHER;
    }

    /** Outside of brackets there are only names between WITH and the statement it belongs to. */
    private static String verbAfterWith(String code) {
        int depth = 0;
        Matcher token = WORD_OR_BRACKET.matcher(code);
        while (token.find()) {
            String word = token.group().toUpperCase(Locale.ROOT);
            if (word.equals("(")) {
                depth++;
            } else if (word.equals(")")) {
                depth--;
            } else if (depth == 0 && AFTER_WITH.contains(word)) {
                return word;
            }
        }
        return "WITH";
    }
}

package com.auditflow.agent.collector;

import java.util.stream.Collectors;
import java.util.stream.Stream;

/** What {@link MySqlGeneralLogCollector} asks a server about its log. {@link LogSettings} has the rest. */
final class GeneralLogSql {

    private GeneralLogSql() {
    }

    static final String INSTANCE = "SELECT @@global.server_uuid";
    static final String FIXTURE = """
            SELECT @@global.server_uuid, customer_id, mysql_instance
            FROM auditflow_fixture.synthetic_source LIMIT 2""";

    /** In bytes. The log itself cuts what is longer. */
    static final long LONGEST_STATEMENT = (1 << 24) - 1;
    /** All of a statement. As latin1 any bytes are text, and case does not matter. */
    private static final String WHOLE = "CONVERT(argument USING latin1)";
    private static final String NAMES = names("sql|_log|_off");
    /**
     * Whether it can define a routine. {@code created_at} is no CREATE, so what can follow the word is spelled out. A
     * regular expression would be shorter, but MySQL gives up on one in a long text, and the page could never be read.
     */
    private static final String DEFINES = contains("PROCEDURE", "FUNCTION", "TRIGGER", "EVENT", "LIBRARY") + " AND "
            + contains(Stream.concat(ended("CREATE", ""), ended("ALTER", "")).toArray(String[]::new));
    /** Whether it can set a time zone. The first condition spares a long statement the others. */
    private static final String ZONED = "(" + names("time|_zone") + " AND "
            + contains(ended("SET", "@`\"").toArray(String[]::new)) + ")";
    /** In another character set, or with a picture in it. Then MySQL cannot search it for a name with accents. */
    private static final String UNREADABLE = "(CONVERT(argument USING utf8mb4) IS NULL)";
    /** See {@link LogRow.Cut}. MySQL stops at the first case that applies, so only a long statement is searched. */
    private static final String ROWS = """
            SELECT event_time, UNIX_TIMESTAMP(event_time) AS written, user_host, thread_id, @@global.server_uuid AS instance_id,
                   thread_id = CONNECTION_ID() AS ours, USER() AS reader, command_type, LEFT(argument, ?) AS argument,
                   CASE WHEN LENGTH(argument) < ? THEN 'NO'
                        WHEN LENGTH(argument) < """ + LONGEST_STATEMENT + " AND NOT " + NAMES + " THEN 'HARMLESS'"
            + " WHEN " + DEFINES + " THEN 'LASTING' WHEN LENGTH(argument) < " + LONGEST_STATEMENT
            + " THEN 'SILENCING' ELSE 'UNKNOWN' END AS cut, " + ZONED + " AS zoned, " + UNREADABLE + " AS unreadable, ("
            + ZONED + " OR " + UNREADABLE + ") AND " + DEFINES + " AS defines FROM mysql.general_log";
    static final String READ = ROWS + " LIMIT ?, ?";
    /** The rows that can be about leaving the log or about a time zone. {@link StatementClassifier} knows better. */
    static final String SILENCING = ROWS + " WHERE command_type IN ('Query', 'Execute') AND (LENGTH(argument) >= "
            + LONGEST_STATEMENT + " OR " + NAMES + " OR " + ZONED + " OR " + UNREADABLE + ")";
    static final String COUNT = "SELECT COUNT(*) FROM mysql.general_log";
    static final String TIMES =
            "SELECT event_time, UNIX_TIMESTAMP(event_time) AS written FROM mysql.general_log";

    private static String contains(String... words) {
        return Stream.of(words).map(word -> WHOLE + " LIKE '%" + word + "%' ESCAPE '|'")
                .collect(Collectors.joining(" OR ", "(", ")"));
    }

    /** MySQL finds a variable whatever accents its letters have. */
    private static String names(String variable) {
        return "(" + contains(variable) + " OR COALESCE(CONVERT(argument USING utf8mb4) COLLATE utf8mb4_general_ci LIKE '%"
                + variable + "%' ESCAPE '|', FALSE))";
    }

    /** The word with each character that can end it in SQL. The last two are spaces in some character sets. */
    private static Stream<String> ended(String word, String others) {
        return (" \t\n\u000b\f\r/*#-\u00a0\u00ff" + others).chars().mapToObj(next -> word + (char) next);
    }
}

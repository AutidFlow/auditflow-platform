package com.auditflow.gateway.data;

import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.PreparedStatementCreator;
import org.springframework.jdbc.core.RowMapper;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * A SELECT whose conditions depend on what was asked for. Each condition
 * brings its values along, so the two cannot get out of step, and a value
 * never becomes part of the SQL.
 */
final class Query {

    private final StringBuilder sql;
    private final List<Object> args = new ArrayList<>();

    Query(String select, Object... args) {
        this.sql = new StringBuilder(select);
        bind(args);
    }

    /** Adds the condition if there is a value for its placeholder; without one the caller did not ask. */
    Query and(String condition, Object value) {
        return value == null ? this : add(" AND " + condition, value);
    }

    Query andOneOf(String column, Collection<?> values) {
        return add(" AND " + column + " IN (" + "?, ".repeat(values.size() - 1) + "?)", values.toArray());
    }

    Query add(String more, Object... values) {
        sql.append(more);
        bind(values);
        return this;
    }

    /**
     * Only what comes after a given row, for lists that show the newest
     * first. Rows of the same instant are in the order of their id, so a
     * page boundary between two of them loses neither.
     *
     * @param to where the period of the list ends, or null
     */
    Query olderThan(String timeColumn, Instant time, String idColumn, Object id, Instant to) {
        // The index is read from one of the two bounds on, so it gets the one that leaves less to read
        return to != null && !time.isBefore(to) ? and(timeColumn + " < ?", to)
                : add(" AND (%s, %s) < (?, ?)".formatted(timeColumn, idColumn), time, id);
    }

    <T> List<T> list(JdbcOperations jdbc, RowMapper<T> mapper) {
        return jdbc.query(sql.toString(), mapper, args.toArray());
    }

    /**
     * A page of a list that an index has in its order. Where the database expects
     * only few rows in a period or at one time, it prefers to read and sort all of them.
     */
    <T> List<T> page(JdbcOperations jdbc, RowMapper<T> mapper) {
        jdbc.execute("SET LOCAL enable_sort = off; SET LOCAL enable_incremental_sort = off");
        return list(jdbc, mapper);
    }

    /** For results too large to hold. */
    PreparedStatementCreator cursor() {
        return TenantJdbc.cursor(sql.toString(), args.toArray());
    }

    private void bind(Object... values) {
        for (Object value : values) {
            args.add(value instanceof Instant instant ? Timestamp.from(EventCounts.windowBound(instant)) : value);
        }
    }
}

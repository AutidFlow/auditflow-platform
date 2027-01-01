package com.auditflow.gateway.data;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;

import java.lang.reflect.Proxy;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The SQL a list turns into; the queries themselves run in RepositoriesIntegrationTest. */
class QueryTest {

    @Test
    void whatWasNotAskedForAddsNothing() {
        assertThat(sent(new Query("SELECT 1 WHERE customer_id = ?", "acme").and("a = ?", null).and("b = ?", 7)))
                .containsExactly("SELECT 1 WHERE customer_id = ? AND b = ?", "acme", 7);
    }

    @Test
    void valuesAreParametersNeverPartOfTheSql() {
        Instant at = Instant.parse("2026-09-01T00:00:00Z");
        assertThat(sent(new Query("SELECT 1 WHERE a = ?", "' OR 1=1 --")
                .andOneOf("b", List.of("x", "y", "z"))
                .olderThan("at", at, "id", "evt-1", at.plusSeconds(1))
                .add(" LIMIT ?", 10)))
                .containsExactly("SELECT 1 WHERE a = ? AND b IN (?, ?, ?) AND (at, id) < (?, ?) LIMIT ?",
                        "' OR 1=1 --", "x", "y", "z", Timestamp.from(at), "evt-1", 10);
    }

    @Test
    void aPeriodThatEndsBeforeTheRowIsTheOnlyBound() {
        Instant at = Instant.parse("2026-09-01T00:00:00Z");
        assertThat(sent(new Query("SELECT 1 WHERE true").olderThan("at", at, "id", "evt-1", at)))
                .containsExactly("SELECT 1 WHERE true AND at < ?", Timestamp.from(at));
    }

    @Test
    void aSearchTextsWildcardsMatchThemselves() {
        assertThat(AuditLogRepository.containing("50%_off\\")).isEqualTo("%50\\%\\_off\\\\%");
    }

    /** The statement and its arguments, as they would go to the database. */
    private static List<Object> sent(Query query) {
        Object[] call = new Object[1];
        JdbcOperations recorder = (JdbcOperations) Proxy.newProxyInstance(QueryTest.class.getClassLoader(),
                new Class<?>[]{JdbcOperations.class}, (proxy, method, args) -> {
                    call[0] = args;
                    return List.of();
                });
        query.list(recorder, (RowMapper<Object>) (rs, i) -> null);
        Object[] arguments = (Object[]) call[0];
        List<Object> all = new ArrayList<>(List.of(arguments[0]));
        all.addAll(Arrays.asList((Object[]) arguments[2]));
        return all;
    }
}

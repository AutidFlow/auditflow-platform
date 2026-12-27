package com.auditflow.gateway.data;

import com.auditflow.gateway.DatabaseTest;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Separate authenticated sessions. SET ROLE from an owner is not a runtime-login test. */
abstract class RuntimeLoginTest extends DatabaseTest {

    static void scoped(JdbcTemplate db, String customer, Runnable work) {
        new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource())).executeWithoutResult(tx -> {
            db.queryForObject("SELECT set_config('auditflow.customer_id', ?, true)", String.class, customer);
            work.run();
        });
    }

    /** As a pool hands it out: a customer setting that ended leaves an empty string, not null. */
    static JdbcTemplate onOneConnection(JdbcTemplate db) {
        return new JdbcTemplate(new SingleConnectionDataSource(db.execute((ConnectionCallback<String>) c ->
                c.getMetaData().getURL()), ((DriverManagerDataSource) db.getDataSource()).getUsername(), "runtime", true));
    }

    static void denied(JdbcTemplate db, String sql) {
        assertThatThrownBy(() -> db.execute(sql)).as(sql)
                .isInstanceOf(DataAccessException.class).rootCause()
                .hasMessageMatching("(?is).*(permission denied|must be owner|must be able to set role).*");
    }

    JdbcTemplate login(String workload) {
        String username = "runtime_" + workload;
        if (!Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = ?)", Boolean.class, username))) {
            jdbc.execute("CREATE ROLE " + username + " LOGIN PASSWORD 'runtime' IN ROLE auditflow_" + workload);
        }
        String url = jdbc.execute((ConnectionCallback<String>) c -> c.getMetaData().getURL());
        return new JdbcTemplate(new DriverManagerDataSource(url, username, "runtime"));
    }
}

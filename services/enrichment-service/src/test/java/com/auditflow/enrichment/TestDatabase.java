package com.auditflow.enrichment;

import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;

/** A Postgres with the platform's schema in it, for tests that need the tables and not the whole service. */
public final class TestDatabase {

    private TestDatabase() {
    }

    public static PostgreSQLContainer container() {
        return new PostgreSQLContainer("postgres:16-alpine");
    }

    public static DataSource migrated(PostgreSQLContainer postgres) {
        DataSource dataSource = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").load().migrate();
        new JdbcTemplate(dataSource).execute(
                "CREATE ROLE writer LOGIN PASSWORD 'local-fixture' IN ROLE auditflow_enrichment");
        return dataSource;
    }

    public static DataSource writer(PostgreSQLContainer postgres) {
        return new DriverManagerDataSource(postgres.getJdbcUrl(), "writer", "local-fixture");
    }
}

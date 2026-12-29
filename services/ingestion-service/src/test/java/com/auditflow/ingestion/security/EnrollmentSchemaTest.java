package com.auditflow.ingestion.security;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.DriverManager;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers(disabledWithoutDocker = true)
class EnrollmentSchemaTest {
    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    @Test
    void anAvailableSourceLookupAloneCannotOpenThePrivatePool() throws SQLException {
        String url = POSTGRES.getJdbcUrl();
        String owner = POSTGRES.getUsername();
        String password = POSTGRES.getPassword();
        Flyway.configure().dataSource(url, owner, password).target("12").load().migrate();
        try (var connection = DriverManager.getConnection(url, owner, password);
             var admin = connection.createStatement()) {
            admin.execute("CREATE ROLE reader LOGIN PASSWORD 'synthetic' IN ROLE auditflow_ingestion");
        }
        assertThatThrownBy(() -> new EnrollmentRegistry(url, "reader", "synthetic").close())
                .rootCause().hasMessageContaining("auditflow_require_schema");
        Flyway.configure().dataSource(url, owner, password).load().migrate();
        try (var registry = new EnrollmentRegistry(url, "reader", "synthetic")) {
            registry.checkAvailable();
        }
    }
}

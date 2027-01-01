package com.auditflow.common.schema;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** A client that stands still, with a connection that is set up like those of every service. */
@Testcontainers(disabledWithoutDocker = true)
class StandstillTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");
    private static JdbcTemplate owner;

    @BeforeAll
    static void migrate() {
        var dataSource = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").load().migrate();
        owner = new JdbcTemplate(dataSource);
        owner.execute("CREATE ROLE intake LOGIN PASSWORD 'local-fixture' IN ROLE auditflow_ingestion");
        owner.execute("CREATE TABLE shared (id int PRIMARY KEY); INSERT INTO shared VALUES (1), (2); GRANT SELECT, UPDATE ON shared TO intake");
    }

    /** The answer to the second one is much larger than what the network holds for a client that does not read it. */
    @ParameterizedTest
    @CsvSource({"1, ClientRead, SELECT pg_sleep(2)", "2, ClientWrite, 'SELECT pg_sleep(2), repeat(md5(random()::text), 3000000)'"})
    void whatItHasLockedIsFreeAfterTenSeconds(int row, String waitsFor, String last) throws Exception {
        String session = """
                export PGPASSWORD=local-fixture PGAPPNAME=still-%1$d
                psql -h 127.0.0.1 -U intake -d "$1" -c "%2$s" -c "BEGIN" \\
                  -c "SELECT * FROM shared WHERE id = %1$d FOR UPDATE" -c "%3$s" -c "SELECT pg_sleep(1)" > /dev/null 2>&1 &
                sleep 1
                kill -STOP $!
                """.formatted(row, RuntimeGuard.INGESTION_CHECK, last);
        POSTGRES.execInContainer("sh", "-c", session, "sh", POSTGRES.getDatabaseName());
        for (int tries = 0; !owner.queryForList("SELECT wait_event FROM pg_stat_activity WHERE application_name = ? AND xact_start IS NOT NULL",
                String.class, "still-" + row).contains(waitsFor); tries++) {
            assertThat(tries).as("seconds until it waits").isLessThan(20);
            Thread.sleep(1_000);
        }
        Instant start = Instant.now();
        owner.execute("SET statement_timeout = '30s'; UPDATE shared SET id = id WHERE id = " + row);
        assertThat(Duration.between(start, Instant.now())).isLessThan(Duration.ofSeconds(waitsFor.equals("ClientRead") ? 12 : 22));
    }
}

package com.auditflow.gateway;

import com.auditflow.common.json.AuditJson;
import com.auditflow.gateway.security.CurrentCustomer;
import com.auditflow.gateway.security.Roles;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.SqlParameterValue;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * The gateway as it runs - its filter chain, its SQL, a port of its own -
 * on a real Postgres. Classes that extend this share one container and one
 * application context, so another class costs next to nothing; every test
 * starts from empty tables.
 *
 * <p>Every test calls from the same address, so the request limit is out
 * of reach here. {@code RateLimitConfigTest} is about the limit.
 */
@Testcontainers(disabledWithoutDocker = true)
@ActiveProfiles("local")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"audit.auth.enabled=false", "audit.rate-limit.burst=1000000", "spring.datasource.username=gateway"})
@AutoConfigureMockMvc
public abstract class DatabaseTest {

    /** Started by whoever asks first, and stopped with the JVM. */
    private static final class Postgres {
        private static final PostgreSQLContainer CONTAINER = new PostgreSQLContainer("postgres:16-alpine")
                .withDatabaseName("auditflow").withInitScript("db/owner.sql");

        private static final JdbcTemplate OWNER;

        static {
            CONTAINER.start();
            var migration = new DriverManagerDataSource(CONTAINER.getJdbcUrl(), "service", "service");
            Flyway.configure().dataSource(migration).load().migrate();
            OWNER = new JdbcTemplate(migration);
            OWNER.update("INSERT INTO synthetic_gateway(profile) VALUES ('local'), ('guest')");
            OWNER.execute("CREATE ROLE gateway LOGIN PASSWORD 'restricted' IN ROLE auditflow_gateway");
            OWNER.execute("CREATE ROLE outage LOGIN PASSWORD 'restricted' IN ROLE auditflow_gateway");
            OWNER.execute("CREATE ROLE guest_viewer LOGIN PASSWORD 'restricted' IN ROLE auditflow_guest");
        }
    }

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> Postgres.CONTAINER.getJdbcUrl());
        registry.add("spring.datasource.password", () -> "restricted");
    }

    /** For what only the administrator of the server may break. */
    protected static JdbcTemplate administrator() {
        return new JdbcTemplate(new DriverManagerDataSource(Postgres.CONTAINER.getJdbcUrl(),
                Postgres.CONTAINER.getUsername(), Postgres.CONTAINER.getPassword()));
    }

    @Autowired
    protected MockMvc mockMvc;
    /** Only fixtures and schema assertions use the provisioning login. */
    protected final JdbcTemplate jdbc = Postgres.OWNER;
    @Autowired
    protected JdbcTemplate serviceJdbc;
    @LocalServerPort
    protected int port;

    @BeforeEach
    void emptyTables() {
        // alerts refer to rules; deleting events also takes their counts away
        for (String table : List.of("alert_history", "alert_rules", "audit_events", "customers", "access_log")) {
            jdbc.update("DELETE FROM " + table);
        }
        // enrollments refuse to be deleted
        jdbc.execute("TRUNCATE ingestion_sources, ingestion_credentials, source_coverage, accepted_batches, ledger_starts, retired_events, "
                + "event_conflicts, set_aside_events, "
                + "processing_progress, processing_confirmed, processing_interruptions, retention_horizon");
    }

    /** The request as this customer sends it when nobody has to sign in, as in local development. */
    protected static MockHttpServletRequestBuilder as(String customer, MockHttpServletRequestBuilder request) {
        return request.header(CurrentCustomer.DEV_HEADER, customer);
    }

    protected static MockHttpServletRequestBuilder as(String customer, String roles, MockHttpServletRequestBuilder request) {
        return as(customer, request).header(Roles.DEV_ROLES_HEADER, roles);
    }

    /** {@code insert("alert_rules", "rule_id", "r-1", "customer_id", "acme", ...)}; a Map becomes JSON. */
    protected void insert(String table, Object... columnsAndValues) {
        List<String> columns = new ArrayList<>();
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < columnsAndValues.length; i += 2) {
            Object value = columnsAndValues[i + 1];
            columns.add((String) columnsAndValues[i]);
            values.add(value instanceof Instant instant ? Timestamp.from(instant)
                    : value instanceof Map<?, ?> json ? new SqlParameterValue(Types.OTHER, AuditJson.mapper().writeValueAsString(json))
                    : value);
        }
        jdbc.update("INSERT INTO " + table + " (" + String.join(", ", columns) + ") VALUES (?"
                + ", ?".repeat(columns.size() - 1) + ")", values.toArray());
    }

    /** An event with nothing but what every event has, plus {@code more} columns and values. */
    protected void event(String id, String customer, Instant at, Object... more) {
        List<Object> all = new ArrayList<>(List.of("event_id", id, "customer_id", customer, "occurred_at", at));
        all.addAll(Arrays.asList(more));
        if (!all.contains("event_type")) {
            all.addAll(List.of("event_type", "AUTH_EVENT"));
        }
        insert("audit_events", all.toArray());
    }

    /** What intake wrote down when it accepted events, {@code offsets} being their places in the raw topic: {@code "{4,5}"}. */
    protected void accepted(String customer, String offsets, Instant earliest, Instant latest, boolean lost) {
        jdbc.update("""
                INSERT INTO accepted_batches (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, lost)
                VALUES ('audit-events', repeat('a', 22), 0, ?::bigint[], ?, 'any', ?, ?, ?)""",
                offsets, customer, Timestamp.from(earliest), Timestamp.from(latest), lost);
    }
}

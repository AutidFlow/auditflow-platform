package com.auditflow.enrichment.retention;

import com.auditflow.enrichment.TestDatabase;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The purge SQL against a real Postgres: old rows go, recent rows stay. */
@Testcontainers(disabledWithoutDocker = true)
@Timeout(60)
class RetentionPurgeJobIntegrationTest {

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    private static JdbcTemplate jdbc;
    private static TransactionTemplate transaction;
    private static DataSource runtime;

    @BeforeAll
    static void migrate() {
        DataSource dataSource = TestDatabase.migrated(POSTGRES);
        runtime = TestDatabase.writer(POSTGRES);
        jdbc = new JdbcTemplate(dataSource);
        transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    @BeforeEach
    void empty() {
        jdbc.update("DELETE FROM audit_events");
    }

    @Test
    void purgesOnlyRowsPastTheWindowAcrossSeveralBatches() {
        Instant now = Instant.now();
        insert("old-1", now.minus(Duration.ofDays(31)));
        insert("old-2", now.minus(Duration.ofDays(60)));
        insert("old-3", now.minus(Duration.ofDays(90)));
        insert("recent-1", now.minus(Duration.ofDays(29)));
        insert("recent-2", now);

        long deleted = job(true).purge();

        assertThat(deleted).isEqualTo(3);
        assertThat(jdbc.queryForList("SELECT event_id FROM audit_events ORDER BY event_id", String.class))
                .containsExactly("recent-1", "recent-2");
    }

    @Test
    void anOldRowDoesNotDragAnotherCustomersRecentRowWithIt() {
        // Two customers can hold the same event id. Matching the delete on
        // event_id alone would have taken both rows, silently deleting a
        // second customer's in-window evidence.
        Instant now = Instant.now();
        insert("shared", "cust-1", now.minus(Duration.ofDays(90)));
        insert("shared", "cust-2", now);

        long deleted = job(true).purge();

        assertThat(deleted).isEqualTo(1);
        assertThat(jdbc.queryForList(
                "SELECT customer_id FROM audit_events WHERE event_id = 'shared'", String.class))
                .containsExactly("cust-2");
    }

    /** A report that reaches further back than this must say so, even where nobody had an event to delete. */
    @Test
    void thePurgeRecordsHowFarItReached() {
        jdbc.update("DELETE FROM retention_horizon");
        job(false).scheduledPurge();
        assertThat(jdbc.queryForList("SELECT * FROM retention_horizon")).isEmpty();

        insert("kept", Instant.now().minus(Duration.ofDays(20)));
        job(true).purge();
        Instant reached = horizon();
        assertThat(reached).isBetween(Instant.now().minus(Duration.ofDays(30)).minusSeconds(60),
                Instant.now().minus(Duration.ofDays(30)));

        var writer = new JdbcTemplate(runtime);
        writer.queryForObject("SELECT purge_expired_events(now() - interval '60 days', 10)", Integer.class);
        assertThat(horizon()).as("what is gone stays gone").isEqualTo(reached);
        assertThatThrownBy(() -> writer.update("UPDATE retention_horizon SET purged_before = now()"))
                .rootCause().hasMessageContaining("permission denied");
    }

    private static Instant horizon() {
        return jdbc.queryForObject("SELECT purged_before FROM retention_horizon", Timestamp.class).toInstant();
    }

    @Test
    void whileOneInstancePurgesAnotherStopsInsteadOfWaiting() {
        for (int day = 40; day < 45; day++) {
            insert("old-" + day, Instant.now().minus(Duration.ofDays(day)));
        }

        // Somebody reads the oldest row and keeps it locked, which holds the
        // first instance in the middle of its batch.
        CompletableFuture<Long> first = transaction.execute(reader -> {
            jdbc.queryForList("SELECT 1 FROM audit_events WHERE event_id = 'old-44' FOR UPDATE");
            CompletableFuture<Long> purge = CompletableFuture.supplyAsync(job(true)::purge);
            waitUntilSomebodyIsBlocked();

            assertThat(job(true).purge()).isZero();
            assertThat(purge).isNotDone();
            return purge;
        });

        assertThat(first.join()).isEqualTo(5);
    }

    @Test
    void aDisabledPurgeDeletesNothing() {
        insert("old-1", Instant.now().minus(Duration.ofDays(31)));

        job(false).scheduledPurge();

        assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isEqualTo(1);
    }

    @Test
    void retentionShorterThanADayIsRejectedAtStartup() {
        assertThatThrownBy(() -> new RetentionProperties(true, 0, 1000, ""))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("audit.retention.days");
    }

    private static RetentionPurgeJob job(boolean enabled) {
        return new RetentionPurgeJob(new JdbcTemplate(runtime),
                new TransactionTemplate(new DataSourceTransactionManager(runtime)),
                new RetentionProperties(enabled, 30, 2, ""));
    }

    private static void waitUntilSomebodyIsBlocked() {
        while (jdbc.queryForObject("SELECT count(*) FROM pg_locks WHERE NOT granted", Integer.class) == 0) {
            Thread.onSpinWait();
        }
    }

    private void insert(String id, Instant occurredAt) {
        insert(id, "cust-1", occurredAt);
    }

    private void insert(String id, String customerId, Instant occurredAt) {
        jdbc.update("INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type) VALUES (?, ?, ?, ?)",
                id, customerId, Timestamp.from(occurredAt), "AUTH_EVENT");
    }
}

package com.auditflow.ingestion.security;

import org.flywaydb.core.Flyway;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What the enrollment functions promise to the restricted ingestion login. */
@Testcontainers(disabledWithoutDocker = true)
class EnrollmentSchemaTest {
    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    /** Coverage starts here, two hours ago, at the precision Postgres keeps. */
    private static final Instant T = Instant.now().minus(2, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MICROS);

    @BeforeAll
    static void migrate() throws SQLException {
        Flyway.configure().dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()).load().migrate();
        owner("CREATE ROLE reader LOGIN PASSWORD 'synthetic' IN ROLE auditflow_ingestion");
    }

    @Test
    void anAvailableSourceLookupAloneCannotOpenThePrivatePool() throws SQLException {
        owner("CREATE DATABASE partial_upgrade");
        String url = POSTGRES.getJdbcUrl().replace("/" + POSTGRES.getDatabaseName(), "/partial_upgrade");
        String owner = POSTGRES.getUsername();
        String password = POSTGRES.getPassword();
        Flyway.configure().dataSource(url, owner, password).target("19").load().migrate();
        assertThatThrownBy(() -> new EnrollmentRegistry(url, "reader", "synthetic").close())
                .rootCause().hasMessageContaining("auditflow_require_schema_21");
        Flyway.configure().dataSource(url, owner, password).target("20").load().migrate();
        assertThatThrownBy(() -> new EnrollmentRegistry(url, "reader", "synthetic").close())
                .rootCause().hasMessageContaining("auditflow_require_schema_21");
        Flyway.configure().dataSource(url, owner, password).load().migrate();
        try (var registry = new EnrollmentRegistry(url, "reader", "synthetic")) {
            registry.checkAvailable();
        }
    }

    @Test
    void coverageBelongsToTheProvenSourceAndOnlyGrows() throws SQLException {
        byte[] credential = mysqlSource("grows", "acme");
        assertThat(state(credential)).as("nothing recorded is a first enrollment").isNull();

        assertThat(record(credential, T, T.plusSeconds(60), "FIRST_ENROLLMENT")).isEqualTo(T.plusSeconds(60));
        assertThat(record(credential, T.plusSeconds(60), T.plusSeconds(120), null)).isEqualTo(T.plusSeconds(120));
        assertThat(record(credential, T.plusSeconds(10), T.plusSeconds(20), null))
                .as("a repeated page takes nothing back").isEqualTo(T.plusSeconds(120));

        assertThat(state(credential)).isEqualTo(T.plusSeconds(120));
        assertThat(spans("grows")).containsExactly("acme 0-120 FIRST_ENROLLMENT");
    }

    @Test
    void everyBreakIsVisibleWithItsReason() throws SQLException {
        byte[] credential = mysqlSource("breaks", "acme");
        record(credential, T, T.plusSeconds(10), "FIRST_ENROLLMENT");
        record(credential, T.plusSeconds(20), T.plusSeconds(30), null);
        record(credential, T.plusSeconds(40), T.plusSeconds(50), "LOG_REPLACED");
        record(credential, T.plusSeconds(60), T.plusSeconds(70), "FIRST_ENROLLMENT");
        record(credential, T.plusSeconds(65), T.plusSeconds(80), "EVENTS_REFUSED");

        assertThat(spans("breaks")).containsExactly("acme 0-10 FIRST_ENROLLMENT",
                "acme 20-30 LEDGER_BEHIND", "acme 40-50 LOG_REPLACED",
                "acme 60-70 CHECKPOINT_LOST", "acme 70-80 EVENTS_REFUSED");
    }

    /** The collector repeats a page whose checkpoint it could not save. That is not a second break. */
    @Test
    void repeatingAClaimOpensNothing() throws SQLException {
        byte[] credential = mysqlSource("repeats", "acme");
        for (int attempt = 0; attempt < 2; attempt++) {
            record(credential, T, T.plusSeconds(10), "FIRST_ENROLLMENT");
        }
        for (int attempt = 0; attempt < 2; attempt++) {
            record(credential, T.plusSeconds(20), T.plusSeconds(30), "FIRST_ENROLLMENT");
        }
        for (int attempt = 0; attempt < 2; attempt++) {
            record(credential, T.plusSeconds(25), T.plusSeconds(40), "RECORDING_OFF");
        }
        assertThat(spans("repeats")).containsExactly("acme 0-10 FIRST_ENROLLMENT",
                "acme 20-30 CHECKPOINT_LOST", "acme 30-40 RECORDING_OFF");
    }

    /** A refused event can be dated long before the last claim. The period it belongs to must not look whole. */
    @Test
    void aBreakInsideAnEarlierSpanKeepsItsOwnDate() throws SQLException {
        byte[] credential = mysqlSource("backdated", "acme");
        record(credential, T, T.plusSeconds(60), "FIRST_ENROLLMENT");
        record(credential, T.plusSeconds(20), T.plusSeconds(70), "EVENTS_REFUSED");
        record(credential, T.plusSeconds(80), T.plusSeconds(90), null);

        assertThat(spans("backdated")).as("spans still never overlap").containsExactly("acme 0-60 FIRST_ENROLLMENT",
                "acme 60-70 EVENTS_REFUSED", "acme 80-90 LEDGER_BEHIND");
        assertThat(gaps("backdated")).containsExactly("20-60 EVENTS_REFUSED", "70-80 LEDGER_BEHIND");
    }

    /** Several refusals can share a page, and a page can be repeated. Gaps that touch are one gap. */
    @Test
    void touchingBreaksWithOneReasonAreOne() throws SQLException {
        byte[] credential = mysqlSource("refuses-often", "acme");
        record(credential, T, T.plusSeconds(60), "FIRST_ENROLLMENT");
        for (int attempt = 0; attempt < 2; attempt++) {
            record(credential, T.plusSeconds(20), T.plusSeconds(20), "EVENTS_REFUSED");
            record(credential, T.plusSeconds(40), T.plusSeconds(75), "EVENTS_REFUSED");
        }
        assertThat(spans("refuses-often")).containsExactly("acme 0-60 FIRST_ENROLLMENT", "acme 60-75 EVENTS_REFUSED");
        assertThat(gaps("refuses-often")).containsExactly("20-60 EVENTS_REFUSED");

        for (int attempt = 0; attempt < 2; attempt++) {
            record(credential, T.plusSeconds(50), T.plusSeconds(50), "EVENTS_REFUSED");
            record(credential, T.plusSeconds(70), T.plusSeconds(90), "EVENTS_REFUSED");
        }
        assertThat(gaps("refuses-often")).as("a third one between these two can be in what was covered")
                .containsExactly("20-75 EVENTS_REFUSED");
        assertThat(spans("refuses-often")).containsExactly("acme 0-60 FIRST_ENROLLMENT", "acme 75-90 EVENTS_REFUSED");

        record(credential, T.plusSeconds(95), T.plusSeconds(99), "EVENTS_REFUSED");
        assertThat(gaps("refuses-often")).as("something was proven in between")
                .containsExactly("20-75 EVENTS_REFUSED", "90-95 EVENTS_REFUSED");
    }

    /** The log is found off, stays off for a while and comes back. Coverage goes on only then. */
    @Test
    void aBreakThatIsStillOpenGrowsInPlace() throws SQLException {
        byte[] credential = mysqlSource("silent", "acme");
        record(credential, T, T.plusSeconds(10), "FIRST_ENROLLMENT");
        record(credential, T.plusSeconds(10), T.plusSeconds(10), "RECORDING_OFF");
        assertThat(gaps("silent")).as("known at once").containsExactly("10-10 RECORDING_OFF");
        record(credential, T.plusSeconds(30), T.plusSeconds(40), "RECORDING_OFF");
        record(credential, T.plusSeconds(40), T.plusSeconds(50), null);
        assertThat(gaps("silent")).containsExactly("10-30 RECORDING_OFF");
        assertThat(spans("silent")).containsExactly("acme 0-10 FIRST_ENROLLMENT", "acme 30-50 RECORDING_OFF");
    }

    @Test
    void manyClaimsOfOneBreakDoNotFillTheTable() throws SQLException {
        byte[] credential = mysqlSource("floods", "acme");
        record(credential, T, T.plusSeconds(1), "FIRST_ENROLLMENT");
        for (int i = 2; i < 60; i++) {
            record(credential, T.plusSeconds(i), T.plusSeconds(i), "EVENTS_REFUSED");
        }
        assertThat(spans("floods")).containsExactly("acme 0-1 FIRST_ENROLLMENT", "acme 59-59 EVENTS_REFUSED");
        assertThat(gaps("floods")).containsExactly("1-59 EVENTS_REFUSED");
    }

    /** One page can break for two reasons, and so can the next. Nothing is proven until one breaks for none. */
    @Test
    void breaksThatTakeTurnsDoNotFillTheTableEither() throws SQLException {
        byte[] credential = mysqlSource("takes-turns", "acme");
        record(credential, T, T.plusSeconds(10), "FIRST_ENROLLMENT");
        for (int i = 20; i <= 50; i += 10) {
            for (int attempt = 0; attempt < 2; attempt++) {
                record(credential, T.plusSeconds(i), T.plusSeconds(i), "TIMES_UNCERTAIN");
                record(credential, T.plusSeconds(i - 15), T.plusSeconds(i), "EVENTS_REFUSED");
            }
        }
        assertThat(gaps("takes-turns")).containsExactly("10-50 TIMES_UNCERTAIN", "5-50 EVENTS_REFUSED");
        record(credential, T.plusSeconds(50), T.plusSeconds(60), null);
        record(credential, T.plusSeconds(70), T.plusSeconds(70), "TIMES_UNCERTAIN");
        assertThat(gaps("takes-turns")).as("something was proven in between")
                .containsExactly("10-50 TIMES_UNCERTAIN", "5-50 EVENTS_REFUSED", "60-70 TIMES_UNCERTAIN");
        assertThat(spans("takes-turns")).containsExactly("acme 0-10 FIRST_ENROLLMENT", "acme 50-50 TIMES_UNCERTAIN",
                "acme 50-60 EVENTS_REFUSED", "acme 70-70 TIMES_UNCERTAIN");
    }

    /** One break per page of an idle collector is 240 an hour. Beyond that nothing is dropped, only told less exactly. */
    @Test
    void aSourceThatBreaksAllTheTimeAddsOnlySoManySpansInAnHour() throws SQLException {
        byte[] credential = mysqlSource("breaks-always", "acme");
        byte[] calm = mysqlSource("calm", "acme");
        record(credential, T, T.plusSeconds(1), "FIRST_ENROLLMENT");
        for (int i = 1; i < 240; i++) {
            record(credential, T.plusSeconds(10 * i), T.plusSeconds(10 * i + 1), "EVENTS_REFUSED");
        }
        assertThat(spans("breaks-always")).hasSize(240).last().isEqualTo("acme 2390-2391 EVENTS_REFUSED");

        record(credential, T.plusSeconds(2391), T.plusSeconds(2399), null);
        for (int attempt = 0; attempt < 2; attempt++) {
            record(credential, T.plusSeconds(2400), T.plusSeconds(2401), "EVENTS_REFUSED");
        }
        assertThat(spans("breaks-always")).as("the latest gap takes in what was proven since").hasSize(240)
                .last().isEqualTo("acme 2400-2401 EVENTS_REFUSED");
        assertThat(gaps("breaks-always")).endsWith("2371-2380 EVENTS_REFUSED", "2381-2400 EVENTS_REFUSED");

        for (int i = 241; i < 260; i++) {
            record(credential, T.plusSeconds(10 * i), T.plusSeconds(10 * i + 1), i % 2 == 0 ? "EVENTS_REFUSED" : "RECORDING_OFF");
        }
        assertThat(gaps("breaks-always")).as("each reason stays, once").hasSize(240)
                .endsWith("2371-2380 EVENTS_REFUSED", "2381-2580 EVENTS_REFUSED", "2401-2590 RECORDING_OFF");
        assertThat(record(credential, T.plusSeconds(2591), T.plusSeconds(2600), null)).isEqualTo(T.plusSeconds(2600));
        assertThat(spans("breaks-always")).as("what follows is proven as before").last().isEqualTo("acme 2590-2600 RECORDING_OFF");

        record(calm, T, T.plusSeconds(1), "FIRST_ENROLLMENT");
        record(calm, T.plusSeconds(10), T.plusSeconds(11), "RECORDING_OFF");
        assertThat(spans("calm")).as("another source has its own allowance").hasSize(2);

        owner("UPDATE source_coverage SET opened_at = opened_at - interval '1 hour' WHERE source_id = 'breaks-always'");
        record(credential, T.plusSeconds(2700), T.plusSeconds(2701), "RECORDING_OFF");
        assertThat(gaps("breaks-always")).as("an hour later").endsWith("2401-2590 RECORDING_OFF", "2600-2700 RECORDING_OFF");
    }

    @Test
    void onlyTheFirstSpanCanBeAFirstEnrollment() throws SQLException {
        byte[] credential = mysqlSource("mislabelled", "acme");
        record(credential, T, T.plusSeconds(10), "EVENTS_REFUSED");
        record(credential, T, T.plusSeconds(20), "FIRST_ENROLLMENT");
        assertThat(spans("mislabelled")).containsExactly("acme 0-10 EVENTS_REFUSED", "acme 10-20 CHECKPOINT_LOST");
    }

    @Test
    void aBreakOnTheFirstClaimKeepsItsReason() throws SQLException {
        byte[] credential = mysqlSource("refused-first", "acme");
        record(credential, T, T.plusSeconds(10), "EVENTS_REFUSED");
        assertThat(spans("refused-first")).containsExactly("acme 0-10 EVENTS_REFUSED");
    }

    /** It says that it continues, so a registry without history has lost it. After an older backup, for one. */
    @Test
    void aFirstClaimThatContinuesSomethingIsNotAFirstEnrollment() throws SQLException {
        byte[] credential = mysqlSource("forgotten", "acme");
        for (int attempt = 0; attempt < 2; attempt++) {
            record(credential, T, T.plusSeconds(10), null);
        }
        assertThat(spans("forgotten")).containsExactly("acme 0-10 LEDGER_BEHIND");
        record(credential, T, T.plusSeconds(20), "FIRST_ENROLLMENT");
        assertThat(spans("forgotten")).containsExactly("acme 0-10 LEDGER_BEHIND", "acme 10-20 CHECKPOINT_LOST");
    }

    /** The recovery runbook records a refusal again that only the collector's quarantine still knows. */
    @Test
    void theOwnerCanRecordARefusalThatARestoreForgot() throws SQLException {
        byte[] credential = mysqlSource("refusal-again", "acme");
        record(credential, T, T.plusSeconds(60), "FIRST_ENROLLMENT");
        for (int attempt = 0; attempt < 2; attempt++) {
            owner("""
                    DO $$ BEGIN PERFORM record_source_coverage(
                        (SELECT verifier FROM ingestion_credentials WHERE source_id = 'refusal-again'
                            AND revoked_at IS NULL AND expires_at > now() ORDER BY issued_at DESC LIMIT 1),
                        '%1$s', '%1$s', 'EVENTS_REFUSED'); END $$""".formatted(T.minusSeconds(20)));
        }
        record(credential, T.plusSeconds(80), T.plusSeconds(90), null);
        assertThat(gaps("refusal-again")).containsExactly("-20-60 EVENTS_REFUSED", "60-80 LEDGER_BEHIND");
    }

    /** Each fails alike. In particular none looks like a source with no history yet. */
    @Test
    void onlyAnActiveDatabaseSourceHasCoverage() throws SQLException {
        byte[] retired = mysqlSource("retired", "acme");
        owner("UPDATE ingestion_sources SET retired_at = now() WHERE source_id = 'retired'");
        byte[] revoked = mysqlSource("revoked", "acme");
        owner("UPDATE ingestion_credentials SET revoked_at = now() WHERE source_id = 'revoked'");
        byte[] expired = mysqlSource("expired", "acme");
        owner("UPDATE ingestion_credentials SET expires_at = now() - interval '1 second' WHERE source_id = 'expired'");
        owner("INSERT INTO ingestion_sources(source_id, customer_id, kind, approval_ref) VALUES ('pushed', 'acme', 'api', 'A')");
        byte[] pushed = issue("pushed");

        for (byte[] credential : new byte[][]{retired, revoked, expired, pushed, new byte[32], null}) {
            assertThatThrownBy(() -> state(credential)).isInstanceOf(SQLException.class)
                    .hasMessageContaining("source cannot confirm coverage").extracting("SQLState").isEqualTo("42501");
            assertThatThrownBy(() -> record(credential, T, T.plusSeconds(1), null)).isInstanceOf(SQLException.class)
                    .hasMessageContaining("source cannot confirm coverage").extracting("SQLState").isEqualTo("42501");
        }
        for (String source : List.of("retired", "revoked", "expired", "pushed")) {
            assertThat(spans(source)).isEmpty();
        }
    }

    @Test
    void anImpossibleClaimRecordsNothing() throws SQLException {
        byte[] credential = mysqlSource("bounds", "acme");
        Instant now = Instant.now();
        assertInvalid(credential, T.plusSeconds(1), T, null);
        assertInvalid(credential, T, now.plusSeconds(6 * 60), null);
        assertInvalid(credential, null, T, null);
        assertInvalid(credential, T, null, null);
        assertInvalid(credential, T, T.plusSeconds(1), "OPERATOR_SAID_SO");
        try (var reader = reader(); var query = reader.prepareStatement(
                "SELECT record_source_coverage(?, '-infinity', now(), NULL)")) {
            query.setBytes(1, credential);
            assertThatThrownBy(query::executeQuery).hasMessageContaining("invalid coverage claim");
        }
        assertThat(spans("bounds")).isEmpty();

        Instant ahead = now.plusSeconds(4 * 60).truncatedTo(ChronoUnit.MICROS);
        assertThat(record(credential, T, ahead, null)).as("a source clock may run a little ahead").isEqualTo(ahead);
    }

    private static void assertInvalid(byte[] credential, @Nullable Instant from, @Nullable Instant to, @Nullable String reason) {
        assertThatThrownBy(() -> record(credential, from, to, reason)).isInstanceOf(SQLException.class)
                .hasMessageContaining("invalid coverage claim").extracting("SQLState").isEqualTo("22023");
    }

    @Test
    void simultaneousClaimsForOneSourceTakeTurns() throws Exception {
        byte[] credential = mysqlSource("races", "acme");
        assertThat(afterWaitingFor(first -> record(first, credential, T, T.plusSeconds(10), "FIRST_ENROLLMENT"),
                () -> record(credential, T.plusSeconds(5), T.plusSeconds(20), "FIRST_ENROLLMENT")))
                .succeedsWithin(Duration.ofSeconds(10)).isEqualTo(T.plusSeconds(20));
        assertThat(afterWaitingFor(first -> record(first, credential, T.plusSeconds(20), T.plusSeconds(30), null),
                () -> record(credential, T.plusSeconds(30), T.plusSeconds(40), null)))
                .succeedsWithin(Duration.ofSeconds(10)).isEqualTo(T.plusSeconds(40));

        assertThat(spans("races")).containsExactly("acme 0-10 FIRST_ENROLLMENT", "acme 10-40 CHECKPOINT_LOST");
    }

    @Test
    void aSourceRetiredWhileItsClaimWaitsRecordsNothing() throws Exception {
        byte[] credential = mysqlSource("retiring", "acme");
        assertThat(afterWaitingFor(owner -> {
            try (var statement = owner.createStatement()) {
                statement.execute("UPDATE ingestion_sources SET retired_at = now() WHERE source_id = 'retiring'");
            }
        }, () -> record(credential, T, T.plusSeconds(10), null)))
                .failsWithin(Duration.ofSeconds(10)).withThrowableThat().withMessageContaining("source cannot confirm coverage");
        assertThat(spans("retiring")).isEmpty();
    }

    @Test
    void aCredentialWithdrawnWhileItsClaimWaitsRecordsNothing() throws Exception {
        byte[] credential = mysqlSource("rotating", "acme");
        assertThat(afterWaitingFor(owner -> {
            try (var statement = owner.createStatement()) {
                statement.execute("SELECT issue_ingestion_credential('rotating', 0)");
            }
        }, () -> record(credential, T, T.plusSeconds(10), null)))
                .failsWithin(Duration.ofSeconds(10)).withThrowableThat().withMessageContaining("source cannot confirm coverage");
        assertThat(spans("rotating")).isEmpty();
    }

    /** Start the second while the first is uncommitted and blocks it, then commit the first. */
    private static CompletableFuture<Instant> afterWaitingFor(Change first, Callable<Instant> second) throws Exception {
        try (var holder = owner(); var watcher = owner(); var locks = watcher.createStatement()) {
            holder.setAutoCommit(false);
            first.on(holder);
            CompletableFuture<Instant> waiting = CompletableFuture.supplyAsync(() -> {
                try {
                    return second.call();
                } catch (Exception e) {
                    throw new CompletionException(e);
                }
            });
            boolean blocked = false;
            while (!blocked && !waiting.isDone()) {
                try (var row = locks.executeQuery("SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)")) {
                    row.next();
                    blocked = row.getBoolean(1);
                }
            }
            holder.commit();
            return waiting;
        }
    }

    private interface Change {
        void on(Connection connection) throws SQLException;
    }

    /** One line per span: the customer, its seconds after T and why it was opened. */
    private static List<String> spans(String source) throws SQLException {
        List<String> found = new ArrayList<>();
        try (var owner = owner(); var query = owner.prepareStatement("""
                SELECT customer_id, covered_from, covered_to, opened_because FROM source_coverage
                WHERE source_id = ? ORDER BY span""")) {
            query.setString(1, source);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    found.add(rows.getString(1) + " " + seconds(rows.getObject(2, OffsetDateTime.class)) + "-"
                            + seconds(rows.getObject(3, OffsetDateTime.class)) + " " + rows.getString(4));
                }
            }
        }
        return found;
    }

    /** What a report discloses between spans, worked out as the contract tells it to. */
    private static List<String> gaps(String source) throws SQLException {
        List<String> found = new ArrayList<>();
        try (var owner = owner(); var query = owner.prepareStatement("""
                SELECT * FROM (SELECT least(claimed_from, lag(covered_to) OVER (ORDER BY span)), covered_from, opened_because, span
                               FROM source_coverage WHERE source_id = ?) s WHERE span > 1 ORDER BY span""")) {
            query.setString(1, source);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    found.add(seconds(rows.getObject(1, OffsetDateTime.class)) + "-"
                            + seconds(rows.getObject(2, OffsetDateTime.class)) + " " + rows.getString(3));
                }
            }
        }
        return found;
    }

    private static long seconds(OffsetDateTime at) {
        return ChronoUnit.SECONDS.between(T, at.toInstant());
    }

    private static @Nullable Instant state(byte @Nullable [] credential) throws SQLException {
        try (var reader = reader(); var query = reader.prepareStatement("SELECT source_coverage_state(?)")) {
            query.setBytes(1, credential);
            return only(query);
        }
    }

    private static Instant record(byte @Nullable [] credential, @Nullable Instant from, @Nullable Instant to,
                                  @Nullable String reason) throws SQLException {
        try (var reader = reader()) {
            return record(reader, credential, from, to, reason);
        }
    }

    private static Instant record(Connection reader, byte @Nullable [] credential, @Nullable Instant from, @Nullable Instant to,
                                  @Nullable String reason) throws SQLException {
        try (var query = reader.prepareStatement("SELECT record_source_coverage(?, ?, ?, ?)")) {
            query.setBytes(1, credential);
            query.setObject(2, from == null ? null : from.atOffset(ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE);
            query.setObject(3, to == null ? null : to.atOffset(ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE);
            query.setString(4, reason);
            return only(query);
        }
    }

    private static @Nullable Instant only(PreparedStatement query) throws SQLException {
        try (var row = query.executeQuery()) {
            assertThat(row.next()).isTrue();
            OffsetDateTime at = row.getObject(1, OffsetDateTime.class);
            return at == null ? null : at.toInstant();
        }
    }

    /** @return the digest that ingestion derives from the source's token */
    private static byte[] mysqlSource(String id, String customer) throws SQLException {
        owner("INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)"
                + " VALUES ('" + id + "', '" + customer + "', 'mysql', '" + UUID.randomUUID() + "', true, 'A')");
        return issue(id);
    }

    private static byte[] issue(String source) throws SQLException {
        try (var owner = owner(); var query = owner.prepareStatement("SELECT token FROM issue_ingestion_credential(?)")) {
            query.setString(1, source);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                return TenantTokens.digest(row.getString(1));
            }
        }
    }

    private static Connection reader() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), "reader", "synthetic");
    }

    private static Connection owner() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static void owner(String sql) throws SQLException {
        try (var owner = owner(); var statement = owner.createStatement()) {
            statement.execute(sql);
        }
    }
}

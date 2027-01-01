package com.auditflow.ingestion.security;

import com.auditflow.common.model.Identifiers;
import com.auditflow.common.schema.ConnectionBudget;
import com.auditflow.common.schema.RuntimeGuard;
import com.auditflow.ingestion.intake.AcceptedBatch;
import com.auditflow.ingestion.intake.SharedLimits;
import com.auditflow.ingestion.intake.Source;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.Nullable;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Check the writable primary on each request. No credential or positive-result cache. */
final class EnrollmentRegistry implements SourceAuthority {

    private static final Pattern TOKEN = Pattern.compile("af1_[a-f0-9]{64}");
    private static final long MAX_WAIT_MILLIS = 2_000;
    private static final int REGISTRY_CONNECTIONS = 8;
    private static final int COVERAGE_CONNECTIONS = 2;
    private final HikariDataSource registry;
    /** A claim can wait for its source. Every request of every customer needs the other pool. */
    private final HikariDataSource coverage;
    /** One of the two at a time for all sources of a customer, or its claims keep those of the others waiting. */
    private final Map<String, Semaphore> turns = new ConcurrentHashMap<>();

    EnrollmentRegistry(String url, String user, String password) {
        if (!url.startsWith("jdbc:postgresql:") || user.isBlank() || password.isBlank()) {
            throw new IllegalStateException("PostgreSQL source enrollment requires SPRING_DATASOURCE_URL, "
                    + "SPRING_DATASOURCE_USERNAME and SPRING_DATASOURCE_PASSWORD");
        }
        registry = new HikariDataSource(pool(url, user, password, REGISTRY_CONNECTIONS));
        try {
            checkAvailable();
            try (var connection = registry.getConnection()) {
                ConnectionBudget.require(connection, RuntimeGuard.Workload.INGESTION, REGISTRY_CONNECTIONS + COVERAGE_CONNECTIONS);
            }
        } catch (SQLException unavailable) {
            registry.close();
            throw new IllegalStateException("Cannot verify the source enrollment registry");
        } catch (IllegalStateException tooMany) {
            registry.close();
            throw tooMany;
        }
        HikariConfig claims = pool(url, user, password, COVERAGE_CONNECTIONS);
        // It connects with the first claim
        claims.setMinimumIdle(0);
        claims.setInitializationFailTimeout(-1);
        coverage = new HikariDataSource(claims);
    }

    private static HikariConfig pool(String url, String user, String password, int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(user);
        config.setPassword(password);
        config.setConnectionTimeout(MAX_WAIT_MILLIS);
        config.setValidationTimeout(1_000);
        config.setMaximumPoolSize(size);
        // A claim that waited for a withdrawal has to see it
        config.setAutoCommit(true);
        config.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
        config.setMinimumIdle(1);
        config.addDataSourceProperty("socketTimeout", "3");
        config.addDataSourceProperty("connectTimeout", "3");
        config.setConnectionInitSql(RuntimeGuard.INGESTION_CHECK);
        return config;
    }

    @Override
    public Optional<Source> resolve(@Nullable String presented) throws SQLException {
        if (presented == null || !TOKEN.matcher(presented).matches()) {
            return Optional.empty();
        }
        return lookup(TenantTokens.digest(presented));
    }

    @Override
    public void checkAvailable() throws SQLException {
        lookup(new byte[32]);
    }

    private Optional<Source> lookup(byte[] digest) throws SQLException {
        try (var conn = registry.getConnection();
             var query = conn.prepareStatement("""
                     SELECT pg_is_in_recovery(), current_setting('transaction_read_only'),
                            s.customer_id, s.source_id, s.mysql_instance
                     FROM (VALUES (1)) probe LEFT JOIN public.resolve_ingestion_source(?) s ON true
                     """)) {
            query.setBytes(1, digest);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getBoolean(1) || !"off".equals(rows.getString(2))) {
                    throw new SQLException("Primary unavailable");
                }
                String tenant = rows.getString(3);
                String id = rows.getString(4);
                String instance = rows.getString(5);
                if (rows.next() || !Identifiers.isValid(tenant) || !Identifiers.isValid(id)) {
                    return Optional.empty();
                }
                return Optional.of(new Source(tenant, id, instance));
            }
        }
    }

    @Override
    public @Nullable Instant confirmedThrough(Source source, String credential) throws SQLException {
        return inTurn(source, () -> {
            try (var conn = coverage.getConnection();
                 var query = conn.prepareStatement("SELECT public.source_coverage_state(?)")) {
                query.setBytes(1, TenantTokens.digest(credential));
                return time(query);
            }
        });
    }

    @Override
    public Instant recordCoverage(Source source, String credential, Instant from, Instant to,
                                  @Nullable String reason) throws SQLException {
        Instant through = inTurn(source, () -> {
            try (var conn = coverage.getConnection();
                 var query = conn.prepareStatement("SELECT public.record_source_coverage(?, ?, ?, ?)")) {
                query.setBytes(1, TenantTokens.digest(credential));
                query.setObject(2, from.atOffset(ZoneOffset.UTC));
                query.setObject(3, to.atOffset(ZoneOffset.UTC));
                query.setString(4, reason);
                return time(query);
            }
        });
        if (through == null) {
            throw new SQLException("No coverage recorded");
        }
        return through;
    }

    private interface Query {
        @Nullable Instant run() throws SQLException;
    }

    private @Nullable Instant inTurn(Source source, Query query) throws SQLException {
        Semaphore turn = turns.computeIfAbsent(source.tenant(), customer -> new Semaphore(1, true));
        try {
            if (!turn.tryAcquire(MAX_WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
                throw new SQLException("Other claims of this customer take too long");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted");
        }
        try {
            return query.run();
        } finally {
            turn.release();
        }
    }

    @Override
    public void recordAccepted(String credential, String topic, String topicId, AcceptedBatch batch) throws SQLException {
        try (var conn = registry.getConnection();
             var query = conn.prepareStatement("SELECT public.record_accepted_batch(?, ?, ?, ?, ?, ?, ?)")) {
            query.setBytes(1, TenantTokens.digest(credential));
            query.setString(2, topic);
            query.setString(3, topicId);
            query.setInt(4, batch.partition());
            query.setArray(5, conn.createArrayOf("bigint", batch.offsets().toArray()));
            query.setObject(6, batch.earliest().atOffset(ZoneOffset.UTC));
            query.setObject(7, batch.latest().atOffset(ZoneOffset.UTC));
            query.execute();
        }
    }

    @Override
    public OffsetDateTime time() throws SQLException {
        try (var conn = registry.getConnection();
             var query = conn.prepareStatement("SELECT clock_timestamp()");
             var row = query.executeQuery()) {
            row.next();
            return row.getObject(1, OffsetDateTime.class);
        }
    }

    @Override
    public SharedLimits.Answer claim(SharedLimits.Request request) throws SQLException {
        try (var conn = registry.getConnection();
             var query = conn.prepareStatement("SELECT * FROM public.claim_intake(?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            query.setObject(1, request.id());
            query.setString(2, request.customer());
            query.setInt(3, Math.toIntExact(request.events()));
            query.setDouble(4, request.eventsPerSecond());
            query.setDouble(5, request.burst());
            query.setObject(6, request.partition(), Types.INTEGER);
            query.setLong(7, request.free());
            query.setObject(8, request.readAt(), Types.TIMESTAMP_WITH_TIMEZONE);
            query.setBoolean(9, request.mayWait());
            try (var row = query.executeQuery()) {
                if (!row.next()) {
                    throw new SQLException("No answer");
                }
                return new SharedLimits.Answer(row.getString(1), row.getDouble(2));
            }
        }
    }

    @Override
    public void renewClaims(Set<UUID> finished, Set<UUID> sending) throws SQLException {
        try (var conn = registry.getConnection();
             var query = conn.prepareStatement("SELECT public.renew_intake_claims(?, ?)")) {
            query.setArray(1, conn.createArrayOf("uuid", finished.toArray()));
            query.setArray(2, conn.createArrayOf("uuid", sending.toArray()));
            query.execute();
        }
    }

    private static @Nullable Instant time(PreparedStatement query) throws SQLException {
        try (var row = query.executeQuery()) {
            if (!row.next()) {
                throw new SQLException("No answer");
            }
            OffsetDateTime at = row.getObject(1, OffsetDateTime.class);
            return at == null ? null : at.toInstant();
        }
    }

    @Override
    public void close() {
        coverage.close();
        registry.close();
    }
}

package com.auditflow.ingestion.security;

import com.auditflow.common.model.Identifiers;
import com.auditflow.common.schema.RuntimeGuard;
import com.auditflow.ingestion.intake.Source;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.Nullable;

import java.sql.SQLException;
import java.util.Optional;
import java.util.regex.Pattern;

/** Check the writable primary on each request. No credential or positive-result cache. */
final class EnrollmentRegistry implements SourceAuthority {

    private static final Pattern TOKEN = Pattern.compile("af1_[a-f0-9]{64}");
    private final HikariDataSource registry;

    EnrollmentRegistry(String url, String user, String password) {
        if (!url.startsWith("jdbc:postgresql:") || user.isBlank() || password.isBlank()) {
            throw new IllegalStateException("PostgreSQL source enrollment requires SPRING_DATASOURCE_URL, "
                    + "SPRING_DATASOURCE_USERNAME and SPRING_DATASOURCE_PASSWORD");
        }
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(user);
        config.setPassword(password);
        config.setConnectionTimeout(2_000);
        config.setValidationTimeout(1_000);
        config.setMaximumPoolSize(8);
        config.setMinimumIdle(1);
        config.addDataSourceProperty("socketTimeout", "3");
        config.addDataSourceProperty("connectTimeout", "3");
        config.setConnectionInitSql(RuntimeGuard.INGESTION_CHECK);
        registry = new HikariDataSource(config);
        try {
            checkAvailable();
        } catch (SQLException unavailable) {
            registry.close();
            throw new IllegalStateException("Cannot verify the source enrollment registry");
        }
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
    public void close() {
        registry.close();
    }
}

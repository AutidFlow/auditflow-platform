package com.auditflow.common.schema;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.actuate.endpoint.Show;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.health.autoconfigure.actuate.endpoint.HealthEndpointProperties;
import org.springframework.boot.health.autoconfigure.actuate.endpoint.HealthProperties;
import org.springframework.core.env.Environment;

import javax.sql.DataSource;
import java.sql.SQLException;

/**
 * Install the service's fixed capability after configuration binding and before
 * the pool can lend a connection. Every new physical connection must pass it.
 */
public final class RuntimeGuard implements BeanPostProcessor, SmartInitializingSingleton {

    public enum Workload {
        GATEWAY(2, 10), ENRICHMENT(2, 10), ALERTING(2, 10), INGESTION(3, 10);

        /** How many of them are supported at the same time, and the connections that each opens by default at most. */
        final int copies;
        final int connections;

        Workload(int copies, int connections) {
            this.copies = copies;
            this.connections = connections;
        }
    }

    /** Also used by the private source registry pool outside Spring's DataSource lifecycle. */
    public static final String INGESTION_CHECK = runtimeCheck("auditflow_ingestion");

    private final Workload service;
    private final ObjectProvider<DataSource> dataSources;
    private final String connectionCheck;

    public RuntimeGuard(Workload service, Environment environment, ObjectProvider<DataSource> dataSources) {
        this.service = service;
        this.dataSources = dataSources;
        Binder binder = Binder.get(environment);
        HealthEndpointProperties health = binder.bindOrCreate("management.endpoint.health", HealthEndpointProperties.class);
        requirePrivate(health);
        health.getGroup().values().forEach(RuntimeGuard::requirePrivate);
        // EnrollmentRegistry owns a private pool. Reject incompatible deployment
        // settings there too, even though Boot never binds them to that pool.
        if (binder.bind("spring.datasource.hikari.connection-init-sql", String.class).isBound()
                || binder.bind("spring.datasource.hikari.connection-test-query", String.class).isBound()
                || !binder.bind("spring.datasource.hikari.auto-commit", Boolean.class).orElse(true)) {
            throw new IllegalStateException("Unsafe database pool configuration");
        }
        connectionCheck = switch (service) {
            case GATEWAY -> gatewayCheck(environment);
            case ENRICHMENT -> runtimeCheck("auditflow_enrichment");
            case ALERTING -> runtimeCheck("auditflow_alerting");
            case INGESTION -> INGESTION_CHECK;
        };
    }

    /**
     * A copy that stands still keeps its connections, and with them what a transaction has locked. PostgreSQL ends
     * such a session after ten seconds without the next statement, or in which the copy takes nothing of an answer.
     * Work that needs longer says so in its own transaction. Neither limit covers a copy that stands still while
     * it sends a statement. Where that matters, {@link StalledSessions} does.
     */
    private static String runtimeCheck(String role) {
        return "SELECT public.auditflow_require_runtime('" + role + "'), public.auditflow_require_schema_22(current_schema)"
                + ", set_config('idle_in_transaction_session_timeout', '10s', false), set_config('tcp_user_timeout', '10s', false)";
    }

    private static String gatewayCheck(Environment environment) {
        if (environment.matchesProfiles("guest")) {
            return runtimeCheck("auditflow_guest") + ", public.require_synthetic_gateway('guest')";
        }
        String check = runtimeCheck("auditflow_gateway");
        return "false".equalsIgnoreCase(environment.getProperty("audit.auth.enabled"))
                ? check + ", public.require_synthetic_gateway('local')" : check;
    }

    private static void requirePrivate(HealthProperties health) {
        if ((health.getShowDetails() != null && health.getShowDetails() != Show.NEVER)
                || (health.getShowComponents() != null && health.getShowComponents() != Show.NEVER)) {
            throw new IllegalStateException("Public health must hide details and components");
        }
    }

    @Override
    public Object postProcessBeforeInitialization(Object bean, String name) {
        if (bean instanceof DataSource) {
            if (!(bean instanceof HikariDataSource pool) || !pool.isAutoCommit()
                    || pool.getConnectionInitSql() != null || pool.getConnectionTestQuery() != null) {
                throw new IllegalStateException("Unsafe database pool configuration");
            }
            pool.setConnectionInitSql(connectionCheck);
        }
        return bean;
    }

    @Override
    public void afterSingletonsInstantiated() {
        // The private ingestion registry already probes the primary on startup.
        if (service == Workload.INGESTION) {
            return;
        }
        // Force the first check even with lazy initialization and pool overrides.
        DataSource pool = dataSources.getObject();
        try (var connection = pool.getConnection()) {
            if (!connection.getAutoCommit()) {
                throw new IllegalStateException("Unsafe database pool configuration");
            }
            ConnectionBudget.require(connection, service, pool.unwrap(HikariDataSource.class).getMaximumPoolSize());
        } catch (SQLException failure) {
            throw new IllegalStateException("Database runtime verification failed", failure);
        }
    }
}

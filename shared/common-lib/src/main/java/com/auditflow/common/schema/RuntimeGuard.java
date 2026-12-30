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

    public enum Workload { GATEWAY, ENRICHMENT, ALERTING, INGESTION }

    /** Also used by the private source registry pool outside Spring's DataSource lifecycle. */
    public static final String INGESTION_CHECK = runtimeCheck("auditflow_ingestion")
            + ", public.auditflow_require_schema_21(current_schema)";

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

    private static String runtimeCheck(String role) {
        return "SELECT public.auditflow_require_runtime('" + role + "'), public.auditflow_require_schema_19(current_schema)";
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
        try (var connection = dataSources.getObject().getConnection()) {
            if (!connection.getAutoCommit()) {
                throw new IllegalStateException("Unsafe database pool configuration");
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Database runtime verification failed", failure);
        }
    }
}

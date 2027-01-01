package com.auditflow.gateway.security;

import com.auditflow.gateway.ApiGatewayServiceApplication;
import com.auditflow.gateway.DatabaseTest;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Start the real gateway configuration with a higher-priority property source. */
class RuntimeStartupTest extends DatabaseTest {

    @Autowired
    private Environment environment;

    private WebApplicationContextRunner local() {
        return new WebApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withInitializer(ctx -> ctx.getBeanFactory().setConversionService(new ApplicationConversionService()))
                .withUserConfiguration(ApiGatewayServiceApplication.class)
                .withPropertyValues("spring.profiles.active=local", "audit.auth.enabled=false",
                        "spring.datasource.url=" + environment.getRequiredProperty("spring.datasource.url"),
                        "spring.datasource.username=gateway", "spring.datasource.password=restricted");
    }

    @ParameterizedTest
    @ValueSource(strings = {"connection-init-sql=SELECT 1", "connection-test-query=SELECT 1", "auto-commit=false"})
    void cannotReplaceRuntimeCheckOrRollBackReceipts(String override) {
        local().withPropertyValues("spring.datasource.hikari." + override).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasStackTraceContaining("Unsafe database pool configuration");
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"show-details", "show-components", "group.readiness.show-details", "group.custom.show-components"})
    void publicHealthCannotExposeDetailsEvenInAnAdditionalGroup(String override) {
        local().withPropertyValues("management.endpoint.health." + override + "=always").run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasStackTraceContaining("Public health must hide details and components");
        });
    }

    @Test
    void signedGatewayRequiresCompleteMigrationsInItsActiveSchema() {
        jdbc.execute("CREATE DATABASE partial_upgrade");
        String url = environment.getRequiredProperty("spring.datasource.url").replace("/auditflow", "/partial_upgrade");
        var owner = new DriverManagerDataSource(url, "service", "service");
        var signed = local().withPropertyValues("spring.profiles.active=test", "audit.auth.enabled=true",
                "audit.auth.issuer-uri=" + TestJwks.ISSUER, "audit.auth.client-id=" + TestJwks.CLIENT_ID,
                "audit.auth.jwk-set-uri=" + TestJwks.JWKS_URI, "audit.auth.hosted-ui-domain=https://fixture.invalid",
                "spring.datasource.url=" + url);
        for (String version : new String[]{"12", "13", "14", "15", "16", "17", "18"}) {
            Flyway.configure().dataSource(owner).target(version).load().migrate();
            signed.run(context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure()).hasStackTraceContaining("auditflow_require_schema");
            });
        }
        Flyway.configure().dataSource(owner).load().migrate();
        signed.run(context -> assertThat(context).hasNotFailed());
        var database = new JdbcTemplate(owner);
        database.execute("CREATE SCHEMA shadow");
        database.execute("GRANT USAGE ON SCHEMA shadow TO gateway");
        signed.withPropertyValues("spring.datasource.url=" + url + (url.contains("?") ? "&" : "?")
                + "currentSchema=shadow,public").run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasStackTraceContaining("incompatible application schema");
        });
        database.execute("DELETE FROM flyway_schema_history WHERE version='14'");
        signed.run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasStackTraceContaining("incomplete application migrations");
        });
    }

    /** The other services would find no connection left. The database here has the limit that PostgreSQL sets by default. */
    @Test
    void aPoolThatDoesNotFitIntoTheLimitOfTheDatabaseIsRefused() {
        local().withPropertyValues("spring.datasource.hikari.maximum-pool-size=11", "spring.datasource.hikari.minimum-idle=1").run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasStackTraceContaining(
                    "With 11 connections for each copy of this service, all services together can need 99, and the database accepts 97");
        });
    }

    @Test
    void anOrdinaryMigratedDatabaseCannotServeSyntheticIdentities() {
        jdbc.execute("CREATE DATABASE unmarked");
        String url = environment.getRequiredProperty("spring.datasource.url").replace("/auditflow", "/unmarked");
        Flyway.configure().dataSource(url, "service", "service").load().migrate();
        for (String mode : new String[]{"local", "guest"}) {
            String login = mode.equals("guest") ? "guest_viewer" : "gateway";
            local().withPropertyValues("spring.profiles.active=" + mode, "spring.datasource.url=" + url,
                    "spring.datasource.username=" + login).run(context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure()).hasStackTraceContaining("synthetic gateway requires a matching fixture");
            });
        }
    }

    @Test
    void aRestrictedLoginIsRequiredEvenWhenUsingTheOwnerWouldWork() {
        local().run(context -> assertThat(context).hasNotFailed());
        local().withPropertyValues("spring.datasource.username=service", "spring.datasource.password=service")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("invalid database runtime privileges");
                });
    }
}

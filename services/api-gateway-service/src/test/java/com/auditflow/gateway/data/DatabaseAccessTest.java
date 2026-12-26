package com.auditflow.gateway.data;

import com.auditflow.gateway.ApiGatewayServiceApplication;
import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.security.IdentityGrants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcOperations;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Who may reach the database without going through a customer's scope.
 * The service role can check identities, aggregate platform data and record
 * support views. Only TenantJdbc may switch to the row-filtered tenant role.
 */
class DatabaseAccessTest extends DatabaseTest {

    private static final List<Class<?>> UNSCOPED =
            List.of(DataSource.class, JdbcOperations.class, NamedParameterJdbcOperations.class, JdbcClient.class);

    @Test
    void onlyTheseClassesCanUseTheRuntimeConnectionDirectly() {
        ClassPathScanningCandidateComponentProvider components = new ClassPathScanningCandidateComponentProvider(false);
        components.addIncludeFilter(new AnnotationTypeFilter(Component.class));

        List<Class<?>> all = components.findCandidateComponents(ApiGatewayServiceApplication.class.getPackageName()).stream()
                .<Class<?>>map(bean -> ClassUtils.resolveClassName(bean.getBeanClassName(), null)).toList();
        assertThat(all).as("the scan works").hasSizeGreaterThan(15).contains(AuditLogRepository.class);
        assertThat(all).filteredOn(DatabaseAccessTest::isGivenTheDatabase)
                .containsExactlyInAnyOrder(TenantJdbc.class, OperatorRepository.class, AccessLog.class, IdentityGrants.class);
    }

    /** A new table is closed until somebody adds it here, and none of them may be open without a row policy. */
    @ParameterizedTest
    @ValueSource(strings = {"auditflow_tenant", "auditflow_guest"})
    void everyTableACustomerCanReadIsFilteredByRow(String role) {
        assertThat(jdbc.queryForList("""
                SELECT c.relname || CASE WHEN c.relrowsecurity THEN '' ELSE ' without row policies' END
                FROM pg_class c WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'v', 'm')
                  AND has_any_column_privilege(?, c.oid, 'SELECT')""", String.class, role))
                .containsExactlyInAnyOrder("customers", "audit_events", "audit_event_counts", "alert_rules", "alert_history",
                        "access_log", "ingestion_sources", "source_coverage", "set_aside_events", "retired_events",
                        "processing_confirmed", "processing_interruptions", "retention_horizon");
    }

    /** These run as the owner of every table. */
    @Test
    void aFunctionThatBypassesRowPoliciesNamesItsCallersAndItsSchema() {
        assertThat(jdbc.queryForList("""
                SELECT p.oid::regprocedure::text FROM pg_proc p
                WHERE p.pronamespace = 'public'::regnamespace AND p.prosecdef
                  AND (EXISTS (SELECT FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a WHERE a.grantee = 0)
                       OR NOT coalesce(array_to_string(p.proconfig, ' ') ~ '^search_path=pg_catalog, .*pg_temp$', false))""",
                String.class)).isEmpty();
        assertThat(jdbc.queryForList("""
                SELECT proname FROM pg_proc WHERE pronamespace = 'public'::regnamespace
                GROUP BY proname HAVING count(*) > 1""", String.class)).as("an overload could take a call").isEmpty();
    }

    /** A method that takes JdbcOperations is fine: that is what a scope hands out. Keeping them is not. */
    private static boolean isGivenTheDatabase(Class<?> bean) {
        Stream<Class<?>> given = Stream.concat(
                Arrays.stream(bean.getDeclaredConstructors()).map(Constructor::getParameterTypes).flatMap(Arrays::stream),
                Arrays.stream(bean.getDeclaredFields()).map(Field::getType));
        return given.anyMatch(type -> UNSCOPED.stream().anyMatch(unscoped -> unscoped.isAssignableFrom(type)));
    }
}

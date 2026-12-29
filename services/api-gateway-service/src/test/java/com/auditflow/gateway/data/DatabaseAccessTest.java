package com.auditflow.gateway.data;

import com.auditflow.gateway.ApiGatewayServiceApplication;
import com.auditflow.gateway.security.IdentityGrants;
import org.junit.jupiter.api.Test;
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
class DatabaseAccessTest {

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

    /** A method that takes JdbcOperations is fine: that is what a scope hands out. Keeping them is not. */
    private static boolean isGivenTheDatabase(Class<?> bean) {
        Stream<Class<?>> given = Stream.concat(
                Arrays.stream(bean.getDeclaredConstructors()).map(Constructor::getParameterTypes).flatMap(Arrays::stream),
                Arrays.stream(bean.getDeclaredFields()).map(Field::getType));
        return given.anyMatch(type -> UNSCOPED.stream().anyMatch(unscoped -> unscoped.isAssignableFrom(type)));
    }
}

package com.auditflow.gateway.config;

import com.auditflow.common.health.PolledHealth;
import org.springframework.boot.jdbc.health.DataSourceHealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;

/** Takes the place of Boot's own {@code db} indicator, which takes a connection of the pool for each request. */
@Configuration
class HealthConfig {

    @Bean
    PolledHealth dbHealthIndicator(DataSource database) {
        return new PolledHealth(new DataSourceHealthIndicator(database));
    }
}

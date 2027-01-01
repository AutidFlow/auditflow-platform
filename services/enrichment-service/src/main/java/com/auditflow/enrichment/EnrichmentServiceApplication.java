package com.auditflow.enrichment;

import com.auditflow.common.schema.RuntimeGuard;
import com.auditflow.common.schema.StalledSessions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

@SpringBootApplication
public class EnrichmentServiceApplication {

    @Bean
    static RuntimeGuard runtimeGuard(Environment environment, ObjectProvider<DataSource> dataSources) {
        return new RuntimeGuard(RuntimeGuard.Workload.ENRICHMENT, environment, dataSources);
    }

    @Bean
    StalledSessions stalledSessions(JdbcTemplate jdbc) {
        return new StalledSessions(jdbc);
    }

    public static void main(String[] args) {
        SpringApplication.run(EnrichmentServiceApplication.class, args);
    }
}

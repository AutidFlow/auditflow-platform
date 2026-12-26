package com.auditflow.ingestion;

import com.auditflow.common.schema.RuntimeGuard;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

import javax.sql.DataSource;

@SpringBootApplication
public class IngestionServiceApplication {

    @Bean
    static RuntimeGuard runtimeGuard(Environment environment, ObjectProvider<DataSource> dataSources) {
        return new RuntimeGuard(RuntimeGuard.Workload.INGESTION, environment, dataSources);
    }

    public static void main(String[] args) {
        SpringApplication.run(IngestionServiceApplication.class, args);
    }
}

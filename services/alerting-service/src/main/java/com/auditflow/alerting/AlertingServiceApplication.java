package com.auditflow.alerting;

import com.auditflow.common.schema.RuntimeGuard;
import com.auditflow.common.schema.StalledSessions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

import javax.sql.DataSource;

/**
 * Matches enriched events against the customers' rules and tells people, in
 * three parts that share nothing but the table between them:
 *
 * <pre>
 *   matching   which rules does this event trip?      memory, no I/O
 *   recording  one alert per rule and event           Kafka and Postgres
 *   delivery   tell the customer, and keep trying     Postgres, Slack, SES
 * </pre>
 *
 * <p>The line that matters is the one between recording and delivery. The
 * first must keep up with Kafka, the second waits for other people's
 * servers.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class AlertingServiceApplication {

    @Bean
    static RuntimeGuard runtimeGuard(Environment environment, ObjectProvider<DataSource> dataSources) {
        return new RuntimeGuard(RuntimeGuard.Workload.ALERTING, environment, dataSources);
    }

    @Bean
    StalledSessions stalledSessions(JdbcTemplate jdbc) {
        return new StalledSessions(jdbc);
    }

    public static void main(String[] args) {
        SpringApplication.run(AlertingServiceApplication.class, args);
    }
}

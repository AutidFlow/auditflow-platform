package com.auditflow.common.schema;

import org.flywaydb.core.Flyway;

/** A one-shot job. No Spring application, HTTP listener or event workers. */
public final class Migrate {
    private Migrate() {
    }

    public static void main(String[] args) {
        if (args.length != 0) {
            throw new IllegalArgumentException("Migration settings must come from the job environment");
        }
        var flyway = Flyway.configure()
                .dataSource(required("MIGRATION_JDBC_URL"), required("MIGRATION_USERNAME"),
                        required("MIGRATION_PASSWORD"))
                .locations("classpath:db/migration")
                .baselineOnMigrate(false)
                .cleanDisabled(true)
                .load();
        flyway.migrate();
        flyway.validate();
    }

    private static String required(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing " + key);
        }
        return value;
    }
}

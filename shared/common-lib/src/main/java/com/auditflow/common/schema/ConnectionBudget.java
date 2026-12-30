package com.auditflow.common.schema;

import com.auditflow.common.schema.RuntimeGuard.Workload;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.stream.Stream;

/**
 * All services share the connections of one PostgreSQL server. If they could
 * open more than it accepts, the last ones to ask would be refused, whoever
 * they are. So every pool has a limit, and the pools of all supported copies
 * together with what people need fit into the server's limit. A service whose
 * settings break that does not start.
 *
 * <p>Health checks take a connection of the service's own pool.
 */
public final class ConnectionBudget {

    /** One applies the migrations and one keeps their history. */
    static final int SCHEMA_JOB = 2;

    /** Sessions of operators, monitoring and backups. */
    static final int OPERATORS = 5;

    private ConnectionBudget() {
    }

    /** What everything together opens at most if each copy of this service has a pool of that size. */
    static int needed(Workload service, int pool) {
        return SCHEMA_JOB + OPERATORS + Stream.of(Workload.values())
                .mapToInt(each -> each.copies * (each == service ? pool : each.connections)).sum();
    }

    /** @param pool how many connections one copy of the service opens at most */
    public static void require(Connection connection, Workload service, int pool) throws SQLException {
        try (var statement = connection.createStatement();
             var row = statement.executeQuery("""
                     SELECT current_setting('max_connections')::integer
                            - current_setting('superuser_reserved_connections')::integer
                            - coalesce(current_setting('reserved_connections', true)::integer, 0)""")) {
            row.next();
            int accepted = row.getInt(1);
            int needed = needed(service, pool);
            if (needed > accepted) {
                throw new IllegalStateException(("With %d connections for each copy of this service, all services together can need %d, "
                        + "and the database accepts %d. Raise max_connections or lower this pool").formatted(pool, needed, accepted));
            }
        }
    }
}

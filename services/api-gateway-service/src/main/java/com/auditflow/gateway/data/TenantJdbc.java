package com.auditflow.gateway.data;

import com.auditflow.gateway.data.HeavyWork.Place;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.ArgumentPreparedStatementSetter;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementCreator;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Function;

/**
 * The way to one customer's rows. Work handed to {@link #read} or
 * {@link #write} runs in a transaction in which Postgres itself shows that
 * customer's rows and no others: a query that forgets
 * {@code WHERE customer_id = ?} returns the same rows as one that
 * remembers, and a write to someone else's row fails.
 *
 * <p>How: the transaction switches to the {@code auditflow_tenant} role,
 * which the row-level policies in {@code V4__tenant_isolation.sql} apply
 * to, and names the customer in a setting those policies compare against.
 * The guest login can enter only its own read-only, single-customer role.
 * Both are local to the transaction, so the pooled connection goes back
 * the way it came, whatever happened in between. The operations handed to
 * the work are tied to that connection: kept and used later they fail,
 * rather than run without the policies.
 *
 * <p>The queries here still say {@code customer_id = ?}. It is what lets
 * them use the indexes, and it means either layer can be wrong without a
 * customer noticing.
 *
 * <p>Everything a {@code read} does sees one snapshot, so the totals on a
 * page agree with the rows below them while events keep arriving.
 *
 * <p>Every statement also gets a time limit, and so does sitting idle
 * between two of them. The pool is shared by all customers, and one of
 * them asking for something expensive, or reading the answer very slowly,
 * must not be able to hold it.
 *
 * <p>Nothing else in the gateway may take a {@link JdbcTemplate}, except
 * {@link OperatorRepository} and {@link AccessLog}, whose job is to work
 * across customers; {@code DatabaseAccessTest} holds that line.
 */
@Component
public class TenantJdbc {

    private static final String ENTER = """
            SELECT set_config('role', CASE WHEN pg_has_role(session_user, 'auditflow_guest', 'MEMBER')
                                           THEN 'auditflow_guest' ELSE 'auditflow_tenant' END, true),
                   set_config('auditflow.customer_id', ?, true),
                   set_config('statement_timeout', ?, true),
                   set_config('idle_in_transaction_session_timeout', ?, true)""";

    /** Alerting waits for a rule that is being changed, so a gateway that stands still must not keep it for long. */
    private static final Duration IDLE_WRITE = Duration.ofSeconds(10);

    private final JdbcTemplate service;
    private final TransactionTemplate reading;
    private final TransactionTemplate writing;
    private final TransactionTemplate writingApart;
    private final String statementTimeoutMs;
    private final String idleTimeoutMs;
    private final String idleWriteTimeoutMs;

    public TenantJdbc(JdbcTemplate service, PlatformTransactionManager transactions,
                      @Value("${audit.database.statement-timeout:10s}") Duration statementTimeout,
                      @Value("${audit.database.idle-timeout:30s}") Duration idleTimeout) {
        this.service = service;
        this.reading = new TransactionTemplate(transactions);
        this.reading.setReadOnly(true);
        this.reading.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.writing = new TransactionTemplate(transactions);
        this.writingApart = new TransactionTemplate(transactions);
        this.writingApart.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.statementTimeoutMs = Long.toString(statementTimeout.toMillis());
        this.idleTimeoutMs = Long.toString(idleTimeout.toMillis());
        this.idleWriteTimeoutMs = Long.toString(Math.min(idleTimeout.toMillis(), IDLE_WRITE.toMillis()));
    }

    /** Runs {@code work} against this customer's rows, read-only and all of it on one snapshot. */
    public <T> T read(String customerId, Function<JdbcOperations, T> work) {
        requireNoTransaction();
        return within(reading, customerId, null, work);
    }

    /** The same for large work, once it has its place among that of all gateways. */
    public <T> T read(String customerId, Place place, Function<JdbcOperations, T> work) {
        requireNoTransaction();
        return within(reading, customerId, Objects.requireNonNull(place, "place"), work);
    }

    /** Runs {@code work} against this customer's rows: all of it happens, or none of it. */
    public <T> T write(String customerId, Function<JdbcOperations, T> work) {
        requireNoTransaction();
        return within(writing, customerId, null, work);
    }

    /**
     * What has to be on record before a {@link #read} goes on. It has a connection and a transaction
     * of its own and is stored when this returns, whatever becomes of the read around it.
     */
    <T> T writeApart(String customerId, Function<JdbcOperations, T> work) {
        return within(writingApart, customerId, null, work);
    }

    /**
     * For a list that an index has in its order, until the end of the transaction. Where the database
     * expects only few rows, it prefers to read and sort all of them before it returns the first.
     * What still has to be sorted then looks so expensive that it would be compiled, which takes longer.
     */
    public static void inOrderOfTheIndex(JdbcOperations jdbc) {
        jdbc.execute("SET LOCAL enable_sort = off; SET LOCAL enable_incremental_sort = off; SET LOCAL jit = off");
    }

    /** A query whose result is too large to hold: rows arrive a thousand at a time as they are read. */
    public static PreparedStatementCreator cursor(String sql, Object... args) {
        return connection -> {
            PreparedStatement statement = connection.prepareStatement(sql);
            statement.setFetchSize(1_000);
            new ArgumentPreparedStatementSetter(args).setValues(statement);
            return statement;
        };
    }

    private static void requireNoTransaction() {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            // Joining it would leave whatever runs after this, in the
            // transaction around it, with this customer's rows.
            throw new IllegalStateException("a customer's scope cannot be opened inside another transaction");
        }
    }

    private <T> T within(TransactionTemplate transaction, String customerId, Place place, Function<JdbcOperations, T> work) {
        Objects.requireNonNull(customerId, "customerId");
        return transaction.execute(status -> service.execute((ConnectionCallback<T>) connection -> {
            if (place != null) {
                place.whenTimeIsUp(() -> drop(service.getDataSource(), connection));
            }
            JdbcTemplate tenant = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            tenant.queryForObject(ENTER, (rs, i) -> true, customerId, statementTimeoutMs,
                    transaction.isReadOnly() ? idleTimeoutMs : idleWriteTimeoutMs);
            if (place != null) {
                place.claim(tenant);
            }
            return work.apply(tenant);
        }));
    }

    /** The pool can open another one at once, although a thread still has this one. Whatever that thread does with it fails. */
    private static void drop(DataSource pool, Connection connection) {
        Connection pooled = DataSourceUtils.getTargetConnection(connection);
        try {
            if (pool.isWrapperFor(HikariDataSource.class)) {
                pool.unwrap(HikariDataSource.class).evictConnection(pooled);
            } else {
                pooled.abort(Runnable::run);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("A connection could not be dropped", e);
        }
    }
}

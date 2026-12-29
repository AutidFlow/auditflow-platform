package com.auditflow.gateway.data;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.ArgumentPreparedStatementSetter;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementCreator;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.PreparedStatement;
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

    private final JdbcTemplate service;
    private final TransactionTemplate reading;
    private final TransactionTemplate writing;
    private final String statementTimeoutMs;
    private final String idleTimeoutMs;

    public TenantJdbc(JdbcTemplate service, PlatformTransactionManager transactions,
                      @Value("${audit.database.statement-timeout:10s}") Duration statementTimeout,
                      @Value("${audit.database.idle-timeout:30s}") Duration idleTimeout) {
        this.service = service;
        this.reading = new TransactionTemplate(transactions);
        this.reading.setReadOnly(true);
        this.reading.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.writing = new TransactionTemplate(transactions);
        this.statementTimeoutMs = Long.toString(statementTimeout.toMillis());
        this.idleTimeoutMs = Long.toString(idleTimeout.toMillis());
    }

    /** Runs {@code work} against this customer's rows, read-only and all of it on one snapshot. */
    public <T> T read(String customerId, Function<JdbcOperations, T> work) {
        return within(reading, customerId, work);
    }

    /** Runs {@code work} against this customer's rows: all of it happens, or none of it. */
    public <T> T write(String customerId, Function<JdbcOperations, T> work) {
        return within(writing, customerId, work);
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

    private <T> T within(TransactionTemplate transaction, String customerId, Function<JdbcOperations, T> work) {
        Objects.requireNonNull(customerId, "customerId");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            // Joining it would leave whatever runs after this, in the
            // transaction around it, with this customer's rows.
            throw new IllegalStateException("a customer's scope cannot be opened inside another transaction");
        }
        return transaction.execute(status -> service.execute((ConnectionCallback<T>) connection -> {
            JdbcTemplate tenant = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            tenant.queryForObject(ENTER, (rs, i) -> true, customerId, statementTimeoutMs, idleTimeoutMs);
            return work.apply(tenant);
        }));
    }
}

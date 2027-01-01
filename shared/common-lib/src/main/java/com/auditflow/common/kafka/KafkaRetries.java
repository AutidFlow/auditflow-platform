package com.auditflow.common.kafka;

import org.slf4j.Logger;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CancellationException;

/**
 * Shared retry timing and diagnostics. Each consumer owns its recovery policy
 * and metrics, but neither gives up on a record because of an outage.
 */
public final class KafkaRetries {

    /**
     * What Postgres says when the trouble is its own or the connection's: 08 connection,
     * 25 read-only after a failover, 28 login, 40 rollback, 53 resources, 55 locks, 57 shutdown,
     * 58 system. Not 54: a value can be too large for an index.
     */
    private static final Set<String> OUTAGES = Set.of("08", "25", "28", "40", "53", "55", "57", "58");

    private KafkaRetries() {
    }

    /** Processing cannot go on here, and no record is to blame. The offset stays where it is. */
    public static final class Held extends RuntimeException {
        public Held(String message) {
            super(message);
        }

        public Held(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public static DefaultErrorHandler handler(Logger log, Duration initialInterval, double multiplier,
                                             Duration maxInterval, int maxRetries, ConsumerRecordRecoverer recover) {
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialInterval.toMillis());
        backOff.setMultiplier(multiplier);
        backOff.setMaxInterval(maxInterval.toMillis());
        DefaultErrorHandler handler = new DefaultErrorHandler((record, exception) -> {
            if (mustHold(exception)) {
                log.error("Holding {}-{}@{}, nothing after it is processed: {}",
                        record.topic(), record.partition(), record.offset(), cause(exception));
                // The handler starts over with this record. It would set aside the whole backlog otherwise.
                throw new Held("Not set aside during an outage");
            }
            recover.accept(record, exception);
        }, backOff);
        handler.setRetryListeners((record, exception, attempt) ->
                log.warn("Attempt {} at {}-{}@{} failed: {}", attempt,
                        record.topic(), record.partition(), record.offset(), cause(exception)));
        // The container would repeat every attempt at ERROR, stack trace included.
        handler.setLogLevel(KafkaException.Level.DEBUG);
        return handler;
    }

    /** Whether every other record would fail the same way now, and this one may succeed later. */
    public static boolean mustHold(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof Held || cause instanceof SQLTransientException || cause instanceof SQLRecoverableException
                    // A write that was given up on after its deadline
                    || cause instanceof CancellationException
                    || cause instanceof SQLException sql && sql.getSQLState() != null && sql.getSQLState().length() == 5
                       && OUTAGES.contains(sql.getSQLState().substring(0, 2))) {
                return true;
            }
        }
        return false;
    }

    /** Even the first line of a nested exception can contain sensitive fields. */
    public static String cause(Exception exception) {
        return NestedExceptionUtils.getMostSpecificCause(exception).getClass().getSimpleName();
    }
}

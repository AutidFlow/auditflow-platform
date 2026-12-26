package com.auditflow.common.kafka;

import org.slf4j.Logger;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.time.Duration;

/** Shared retry timing and diagnostics. Each consumer owns its recovery policy and metrics. */
public final class KafkaRetries {

    private KafkaRetries() {
    }

    public static DefaultErrorHandler handler(Logger log, Duration initialInterval, double multiplier,
                                             Duration maxInterval, int maxRetries, ConsumerRecordRecoverer recover) {
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialInterval.toMillis());
        backOff.setMultiplier(multiplier);
        backOff.setMaxInterval(maxInterval.toMillis());
        DefaultErrorHandler handler = new DefaultErrorHandler(recover, backOff);
        handler.setRetryListeners((record, exception, attempt) ->
                log.warn("Attempt {} at {}-{}@{} failed: {}", attempt,
                        record.topic(), record.partition(), record.offset(), cause(exception)));
        // The container would repeat every attempt at ERROR, stack trace included.
        handler.setLogLevel(KafkaException.Level.DEBUG);
        return handler;
    }

    /** Even the first line of a nested exception can contain sensitive fields. */
    public static String cause(Exception exception) {
        return NestedExceptionUtils.getMostSpecificCause(exception).getClass().getSimpleName();
    }
}

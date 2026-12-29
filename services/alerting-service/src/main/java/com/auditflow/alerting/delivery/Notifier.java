package com.auditflow.alerting.delivery;

import java.time.Duration;

/** One way to reach people. {@link NotifierConfig} says which channel each one is. */
interface Notifier {

    Duration CONNECT_TIMEOUT = Duration.ofSeconds(2);
    /** Bounds each outbound call while the alert row is locked. */
    Duration TIMEOUT = Duration.ofSeconds(5);

    /** Tries once. Whether and when to try again is up to the {@link AlertDispatcher}. */
    Outcome send(String customerId, AlertMessage message);
}

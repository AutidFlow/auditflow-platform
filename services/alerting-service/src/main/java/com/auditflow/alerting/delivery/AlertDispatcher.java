package com.auditflow.alerting.delivery;

import com.auditflow.alerting.recording.Alert;
import com.auditflow.alerting.recording.AlertOutbox;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Tells people about the alerts in the {@link AlertOutbox}. One thread
 * claims what is due, as much as there are idle workers for, and a worker
 * sends each alert to the channels it still owes and settles it.
 *
 * <p>A customer has one alert on its way at a time. Slack takes about one
 * message a second per webhook anyway, and a customer with a thousand
 * alerts, or a Slack that takes five seconds to say nothing, then occupies
 * one worker and leaves the others to everybody else.
 */
@Component
class AlertDispatcher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AlertDispatcher.class);

    /** Notifications by {@code channel} and {@code result}: {@code sent}, or {@code failed} once given up on. */
    static final String NOTIFICATIONS = "auditflow.alerting.notifications";
    /** Alerts that are waiting to be sent, or to be tried again. */
    static final String PENDING = "auditflow.alerting.pending";

    /** At shutdown, for what is on its way: longer than the slowest answers, well within the 30 seconds ECS gives. */
    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private static final int REFUSALS_REMEMBERED = 10_000;

    private final AlertOutbox outbox;
    private final Map<String, Notifier> notifiers;
    private final DeliverySettings settings;
    private final boolean logOnly;
    private final URI consoleOrigin;
    private final MeterRegistry registry;

    /** Customers not to claim for: an alert of theirs is on its way, or Slack has asked us to wait. */
    private final Set<String> busy = ConcurrentHashMap.newKeySet();
    private final Semaphore idleWorkers;
    /** A permit is a reason to look for alerts right away. */
    private final Semaphore wake = new Semaphore(0);

    /**
     * Which channel refused which alert. The outbox only keeps who was told,
     * so without this a retry for one channel would ask the other again.
     */
    private final Set<String> refusals = Collections.newSetFromMap(Collections.synchronizedMap(new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > REFUSALS_REMEMBERED;
        }
    }));
    private final Set<String> warnedAbout = ConcurrentHashMap.newKeySet();

    private volatile boolean running;
    private volatile ExecutorService workers;

    AlertDispatcher(AlertOutbox outbox, Map<String, Notifier> notifiers, DeliverySettings settings,
                    @Value("${audit.alerting.log-only:false}") boolean logOnly,
                    URI consoleOrigin,
                    MeterRegistry registry) {
        this.outbox = outbox;
        this.notifiers = notifiers;
        this.settings = settings;
        this.logOnly = logOnly;
        this.consoleOrigin = consoleOrigin;
        this.registry = registry;
        this.idleWorkers = new Semaphore(settings.workers());
        outbox.whenRecorded(wake::release);
        Gauge.builder(PENDING, outbox, AlertOutbox::pending)
                .description("Alerts waiting to be sent, or to be tried again")
                .register(registry);
    }

    @Override
    public void start() {
        running = true;
        workers = Executors.newFixedThreadPool(settings.workers(), new CustomizableThreadFactory("alert-sender-"));
        new Thread(this::claimUntilStopped, "alert-dispatcher").start();
    }

    /** Claims nothing more and lets what is on its way arrive. */
    @Override
    public void stop() {
        running = false;
        wake.release();
        try {
            workers.awaitTermination(PATIENCE.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void claimUntilStopped() {
        while (running) {
            // Before looking, not after: an alert recorded while we look is
            // a reason to look again.
            wake.drainPermits();
            try {
                outbox.claim(idleWorkers.availablePermits(), settings.lease(), busy).forEach(this::handOver);
            } catch (RuntimeException e) {
                log.warn("Could not look for alerts to send, trying again in {}: {}", settings.pollInterval(), cause(e));
            }
            try {
                wake.tryAcquire(settings.pollInterval().toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                running = false;
            }
        }
        workers.shutdown();
    }

    private void handOver(Alert alert) {
        busy.add(alert.customerId());
        // never waits: no more are claimed than there are idle workers
        idleWorkers.acquireUninterruptibly();
        workers.execute(() -> {
            Duration pause = Duration.ZERO;
            try {
                pause = deliver(alert);
            } catch (RuntimeException e) {
                // How it went could not be written down. When the lease ends
                // the alert is sent again: twice is better than never.
                log.warn("Could not settle alert {}: {}", alert.alertId(), cause(e));
            } finally {
                idleWorkers.release();
                nextAlertOf(alert.customerId(), pause);
            }
        });
    }

    private void nextAlertOf(String customerId, Duration pause) {
        if (pause.isZero()) {
            busy.remove(customerId);
        } else {
            CompletableFuture.delayedExecutor(pause.toMillis(), TimeUnit.MILLISECONDS)
                    .execute(() -> nextAlertOf(customerId, Duration.ZERO));
        }
        wake.release();
    }

    /** @return how long the customer's other alerts have to wait */
    private Duration deliver(Alert alert) {
        List<String> owed = alert.owed();
        List<String> notified = new ArrayList<>();
        Duration retryIn = null;
        Duration pause = Duration.ZERO;
        for (String channel : owed) {
            String refusal = alert.alertId() + " " + channel;
            if (refusals.contains(refusal)) {
                continue;
            }
            var attempt = outbox.whileClaimed(alert, () -> {
                Outcome result = send(alert, channel);
                if (result.result() == Outcome.Result.SENT) {
                    notified.add(channel);
                    // Commit success now. Renew from completion if another channel is outstanding.
                    if (!outbox.settle(alert, notified, settings.lease())) {
                        throw new IllegalStateException("Could not record channel delivery");
                    }
                }
                return result;
            });
            if (attempt.isEmpty()) {
                return pause;
            }
            Outcome outcome = attempt.get();
            pause = longer(pause, outcome.notBefore());
            if (outcome.result() == Outcome.Result.SENT) {
                log.info("Alert {}: {} of customer {} told", alert.alertId(), channel, alert.customerId());
                count(channel, "sent");
            } else if (outcome.result() == Outcome.Result.RETRY && alert.attempt() < settings.maxAttempts()) {
                retryIn = longer(settings.backOff(alert.attempt()), pause);
                log.warn("Alert {}: {} of customer {} not told at attempt {}, next one in {}: {}",
                        alert.alertId(), channel, alert.customerId(), alert.attempt(), retryIn, outcome.reason());
            } else {
                refusals.add(refusal);
                count(channel, "failed");
                giveUp(alert, channel, outcome);
            }
        }
        // A complete set was settled in the last successful channel transaction.
        if (notified.isEmpty() || notified.size() < owed.size()) {
            outbox.settle(alert, notified, retryIn);
        }
        return pause;
    }

    private Outcome send(Alert alert, String channel) {
        try {
            if (logOnly || !consoleOrigin.isAbsolute()) {
                return Outcome.NO_DESTINATION;
            }
            AlertMessage message = AlertMessage.about(alert, consoleOrigin);
            Notifier notifier = notifiers.get(channel);
            return notifier == null ? Outcome.NO_DESTINATION : notifier.send(alert.customerId(), message);
        } catch (RuntimeException e) {
            // a defect in one channel is no reason to keep it from the others
            return Outcome.retry(e.getClass().getSimpleName());
        }
    }

    private void giveUp(Alert alert, String channel, Outcome outcome) {
        if (outcome.result() != Outcome.Result.NO_DESTINATION) {
            log.error("Alert {}: gave up on telling {} of customer {}: {}",
                    alert.alertId(), channel, alert.customerId(), outcome.reason());
        } else if (warnedAbout.add(alert.customerId() + " " + channel)) {
            log.warn("Rules of customer {} notify {}, and nobody has configured where that goes; "
                    + "these alerts are recorded as not delivered", alert.customerId(), channel);
        }
    }

    private void count(String channel, String result) {
        // a channel that does not exist is whatever somebody typed into a rule
        registry.counter(NOTIFICATIONS, "channel", notifiers.containsKey(channel) ? channel : "unknown",
                "result", result).increment();
    }

    /** Without the wrapper, which quotes the whole statement. */
    private static String cause(RuntimeException e) {
        return NestedExceptionUtils.getMostSpecificCause(e).getClass().getSimpleName();
    }

    private static Duration longer(Duration one, Duration other) {
        return one.compareTo(other) > 0 ? one : other;
    }
}

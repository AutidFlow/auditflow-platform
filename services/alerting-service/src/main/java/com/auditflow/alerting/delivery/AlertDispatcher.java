package com.auditflow.alerting.delivery;

import com.auditflow.alerting.recording.Alert;
import com.auditflow.alerting.recording.AlertOutbox;
import com.auditflow.alerting.recording.AlertOutbox.Attempt;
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
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tells people about the alerts in the {@link AlertOutbox}. One thread
 * claims what is due, as much as there are idle workers for, and a worker
 * sends each alert to the channels it still owes and settles it.
 *
 * <p>A customer has one alert on its way at a time, whichever replica sends
 * it. Slack takes about one message a second per webhook anyway, and a
 * customer with a thousand alerts then occupies one worker.
 *
 * <p>A receiver that hangs occupies its worker for five seconds. After that its
 * customer counts as slow, and all slow customers together get at most
 * {@linkplain DeliverySettings#slowWorkers half} of the workers. A single worker
 * gives them half of its time: after each of their attempts it is free for the
 * others for as long as that took. The first quick answer ends that. Only the
 * time matters: a receiver that refuses at once is in nobody's way. A late answer
 * counts as slow too, but those customers take turns with all that hang.
 */
@Component
class AlertDispatcher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AlertDispatcher.class);

    /** Notifications by {@code channel} and {@code result}: {@code sent}, or {@code failed} once given up on. */
    static final String NOTIFICATIONS = "auditflow.alerting.notifications";
    /** Alerts that are waiting to be sent, or to be tried again. */
    static final String PENDING = "auditflow.alerting.pending";
    /** The age of the oldest of them, without those whose next attempt is planned for later. */
    static final String OLDEST = "auditflow.alerting.oldest";

    /** At shutdown, for what is on its way: longer than the slowest answers, well within the 30 seconds ECS gives. */
    private static final Duration PATIENCE = Duration.ofSeconds(20);

    /** An attempt that takes longer than this makes its customer a slow one. Slack usually needs a fraction of it. */
    private static final Duration SLOW = Duration.ofSeconds(1);

    private static final int REFUSALS_REMEMBERED = 10_000;

    private final AlertOutbox outbox;
    private final Map<String, Notifier> notifiers;
    private final DeliverySettings settings;
    private final boolean logOnly;
    private final URI consoleOrigin;
    private final MeterRegistry registry;

    private final Semaphore idleWorkers;
    /** Those of the workers that customers with a slow receiver may use. */
    private final Semaphore idleSlowWorkers;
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
        this.idleSlowWorkers = new Semaphore(settings.slowWorkers());
        outbox.whenRecorded(wake::release);
        Gauge.builder(PENDING, outbox, AlertOutbox::pending)
                .description("Alerts waiting to be sent, or to be tried again")
                .register(registry);
        Gauge.builder(OLDEST, outbox, AlertOutbox::oldest)
                .description("Age of the oldest alert that waits, without those whose next attempt is planned for later")
                .baseUnit("seconds")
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
                int idle = idleWorkers.availablePermits();
                if (idle > 0) {
                    outbox.claim(idle, idleSlowWorkers.availablePermits(), settings.lease()).forEach(this::handOver);
                }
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
        // never waits: no more are claimed than there are idle workers
        idleWorkers.acquireUninterruptibly();
        if (alert.slow()) {
            idleSlowWorkers.acquireUninterruptibly();
        }
        workers.execute(() -> {
            long began = System.nanoTime();
            Duration pause = Duration.ZERO;
            try {
                pause = deliver(alert);
            } catch (RuntimeException e) {
                // How it went could not be written down. When the lease ends
                // the alert is sent again: twice is better than never.
                log.warn("Could not settle alert {}: {}", alert.alertId(), cause(e));
            } finally {
                if (alert.slow() && settings.workers() == 1) {
                    after(Duration.ofNanos(System.nanoTime() - began), () -> {
                        idleSlowWorkers.release();
                        wake.release();
                    });
                } else if (alert.slow()) {
                    idleSlowWorkers.release();
                }
                idleWorkers.release();
                wake.release();
                if (!pause.isZero()) {
                    // The database keeps the pause. Without this we would only look at the next poll.
                    after(pause, wake::release);
                }
            }
        });
    }

    private static void after(Duration wait, Runnable action) {
        CompletableFuture.delayedExecutor(wait.toMillis(), TimeUnit.MILLISECONDS).execute(action);
    }

    /** @return how long the customer's other alerts have to wait */
    private Duration deliver(Alert alert) {
        List<String> owed = alert.owed();
        List<String> notified = new ArrayList<>();
        Duration retryIn = null;
        Duration pause = Duration.ZERO;
        String failure = null;
        AtomicLong waited = new AtomicLong();
        boolean hanging = false;
        for (String channel : owed) {
            String refusal = alert.alertId() + " " + channel;
            if (refusals.contains(refusal)) {
                continue;
            }
            long waitedBefore = waited.get();
            var attempt = outbox.whileClaimed(alert, () -> {
                long began = System.nanoTime();
                Outcome result = send(alert, channel);
                waited.addAndGet(System.nanoTime() - began);
                if (result.result() == Outcome.Result.SENT) {
                    notified.add(channel);
                    // Commit success now. Renew from completion if another channel is outstanding.
                    if (notified.size() < owed.size()) {
                        outbox.checkpoint(alert, notified, settings.lease());
                    } else if (!outbox.settle(alert, notified, null, new Attempt(null, Duration.ZERO, slow(waited.get()), false))) {
                        throw new IllegalStateException("Could not record channel delivery");
                    }
                } else if (!result.notBefore().isZero()) {
                    outbox.pause(alert, result.notBefore());
                }
                return result;
            });
            if (attempt.isEmpty()) {
                return pause;
            }
            Outcome outcome = attempt.get();
            hanging |= !outcome.answered() && slow(waited.get() - waitedBefore);
            pause = longer(pause, outcome.notBefore());
            if (outcome.result() == Outcome.Result.SENT) {
                log.info("Alert {}: {} of customer {} told", alert.alertId(), channel, alert.customerId());
                count(channel, "sent");
                continue;
            }
            String reason = channel + ": " + outcome.reason();
            failure = failure == null ? reason : failure + ", " + reason;
            if (outcome.result() == Outcome.Result.RETRY && alert.attempt() < settings.maxAttempts()) {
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
            outbox.settle(alert, notified, retryIn, new Attempt(failure, pause, slow(waited.get()), hanging));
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

    private static boolean slow(long nanoseconds) {
        return nanoseconds > SLOW.toNanos();
    }

    /** Without the wrapper, which quotes the whole statement. */
    private static String cause(RuntimeException e) {
        return NestedExceptionUtils.getMostSpecificCause(e).getClass().getSimpleName();
    }

    private static Duration longer(Duration one, Duration other) {
        return one.compareTo(other) > 0 ? one : other;
    }
}

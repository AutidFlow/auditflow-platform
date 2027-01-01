package com.auditflow.ingestion.intake;

import com.auditflow.ingestion.intake.RefusedException.Limit;
import jakarta.annotation.PreDestroy;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Counts for all copies of intake together, in the database that every request
 * needs anyway. If it cannot answer, nothing gets in.
 *
 * <p>How many records wait in a partition is read from Kafka and is the same
 * for every copy. What is missing in a reading is what the copies were sending
 * meanwhile. So each request claims its room in the database first, and the
 * claim counts until a reading that began after the events were sent.
 *
 * <p>A copy renews the claims of what it is still sending. Those of a copy
 * that is gone end three seconds after the last time, and its waiting requests
 * lose their place after one.
 */
@Component
@Profile("!local")
public final class SharedLimits implements IntakeLimits {

    /** The database side of it. */
    public interface Registry {
        /** The clock that all copies share. */
        OffsetDateTime time() throws SQLException;

        Answer claim(Request request) throws SQLException;

        void renewClaims(Set<UUID> finished, Set<UUID> sending) throws SQLException;
    }

    /**
     * @param partition null when only the rate of the customer counts
     * @param free      how much room the last reading left there
     * @param readAt    when that reading began
     * @param mayWait   whether to keep a place for it when there is no room now
     */
    public record Request(UUID id, String customer, long events, double eventsPerSecond, long burst,
                          @Nullable Integer partition, long free, @Nullable OffsetDateTime readAt, boolean mayWait) {
    }

    /** @param missing how many events the customer sent too many, if that is the outcome */
    public record Answer(String outcome, double missing) {
    }

    private record Reading(long[] waiting, OffsetDateTime began) {
    }

    private static final Logger log = LoggerFactory.getLogger(SharedLimits.class);
    private static final long WAIT = TimeUnit.SECONDS.toNanos(2);
    /** A place ends a second after it was last asked for. */
    private static final long ASK_AGAIN = TimeUnit.MILLISECONDS.toNanos(250);
    private static final long RENEW_MILLIS = 500;

    private final Registry registry;
    private final double eventsPerSecond;
    private final long burst;
    private final boolean limitsRoom;
    private final long room;
    private final WaitingRequests waiting;
    private @Nullable OffsetDateTime reading;
    private @Nullable Reading latest;

    private final Object claims = new Object();
    private final Set<UUID> sending = new HashSet<>();
    private final Set<UUID> finished = new HashSet<>();
    private final Thread renewal = new Thread(this::renew, "intake-claims");
    private boolean closed;

    SharedLimits(Registry registry,
                 @Value("${audit.ingestion.tenant-rate-limit.events-per-second:2000}") double eventsPerSecond,
                 @Value("${audit.ingestion.tenant-rate-limit.burst:20000}") long burst,
                 @Value("${audit.ingestion.backlog.enabled:false}") boolean limitsRoom,
                 @Value("${audit.ingestion.backlog.max-per-partition:8000}") long room,
                 @Value("${audit.ingestion.max-in-flight:150}") int inFlight) {
        if (!(eventsPerSecond > 0) || burst < 1) {
            throw new IllegalArgumentException("audit.ingestion.tenant-rate-limit needs events-per-second above 0 and burst of at least 1");
        }
        this.registry = registry;
        this.eventsPerSecond = eventsPerSecond;
        this.burst = burst;
        this.limitsRoom = limitsRoom;
        this.room = room;
        this.waiting = new WaitingRequests(inFlight);
        if (limitsRoom) {
            renewal.setDaemon(true);
            renewal.start();
        }
    }

    @Override
    public Claim admit(Map<String, Long> sizes, int permits, int submitted) {
        if (sizes.isEmpty()) {
            return () -> { };
        }
        if (sizes.size() > 1) {
            throw new IllegalStateException("A credential proves one customer");
        }
        var request = sizes.entrySet().iterator().next();
        UUID id = UUID.randomUUID();
        if (limitsRoom) {
            synchronized (claims) {
                sending.add(id);
            }
        }
        boolean admitted = false;
        try {
            admit(id, request.getKey(), request.getValue(), permits, submitted);
            admitted = true;
            return () -> finished(id);
        } catch (SQLException e) {
            log.warn("Refused {} event(s) of {}: the limits that all copies share cannot be checked. SQL state {}",
                    submitted, request.getKey(), e.getSQLState());
            throw RefusedException.notStored(Limit.NO_COORDINATION, submitted, "the events could not be stored; send the request again");
        } finally {
            // The database may have counted it although its answer was lost
            if (!admitted) finished(id);
        }
    }

    private void admit(UUID id, String customer, long events, int permits, int submitted) throws SQLException {
        long deadline = System.nanoTime() + WAIT;
        Integer place = null;
        try {
            while (true) {
                Reading now = limitsRoom ? latest() : null;
                if (limitsRoom && now == null) {
                    throw refused(Limit.NO_MEASUREMENT, customer, submitted, 1);
                }
                Integer partition = now == null ? null : PartitionBudget.partition(customer, now.waiting.length);
                boolean inTime = System.nanoTime() - deadline < 0;
                boolean mayWait = inTime && partition != null && partition.equals(place);
                Answer answer = registry.claim(new Request(id, customer, events, eventsPerSecond, burst, partition,
                        now == null ? 0 : room - now.waiting[partition], now == null ? null : now.began, mayWait));
                switch (answer.outcome()) {
                    case "admitted" -> {
                        return;
                    }
                    case "wait" -> awaitReadingAfter(now, deadline);
                    case "customer-rate" -> throw refused(Limit.CUSTOMER_RATE, customer, submitted,
                            Math.max(1, (long) Math.ceil(answer.missing() / eventsPerSecond)));
                    case "partition-room" -> {
                        // Only now does it need a place here. Most batches never do
                        if (!inTime || place != null || !waiting.enter(partition, customer, permits)) {
                            throw refused(Limit.PARTITION_ROOM, customer, submitted, 1);
                        }
                        place = partition;
                    }
                    case "no-measurement" -> throw refused(Limit.NO_MEASUREMENT, customer, submitted, 1);
                    default -> throw new SQLException("Unknown outcome of a claim");
                }
            }
        } finally {
            if (place != null) {
                waiting.leave(place, customer, permits);
            }
        }
    }

    /** The source hears the same for each of them. Only this line and the metric say which it was. */
    private static RefusedException refused(Limit limit, String customer, int submitted, long retryAfterSeconds) {
        log.info("Refused {} event(s) of {}: {}", submitted, customer, switch (limit) {
            case CUSTOMER_RATE -> "it is over its event rate";
            case PARTITION_ROOM -> "no room in its partition";
            default -> "nobody knows how much waits in its partition";
        });
        return RefusedException.tooMany(limit, submitted, retryAfterSeconds);
    }

    private synchronized @Nullable Reading latest() {
        return latest;
    }

    private synchronized void awaitReadingAfter(Reading known, long deadline) throws SQLException {
        long until = Math.min(deadline, System.nanoTime() + ASK_AGAIN);
        try {
            for (long left; latest == known && (left = until - System.nanoTime()) > 0; ) {
                TimeUnit.NANOSECONDS.timedWait(this, left);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted");
        }
    }

    @Override
    public void beginReading() throws SQLException {
        reading = registry.time();
    }

    @Override
    public synchronized void read(long[] waiting) {
        latest = new Reading(waiting, reading);
        notifyAll();
    }

    private void finished(UUID id) {
        if (!limitsRoom) return;
        synchronized (claims) {
            sending.remove(id);
            finished.add(id);
            claims.notifyAll();
        }
    }

    /** One call at a time for all requests of this copy, however many there are. */
    private void renew() {
        boolean failed = false;
        while (true) {
            Set<UUID> done;
            Set<UUID> alive;
            synchronized (claims) {
                try {
                    if (!closed && (finished.isEmpty() || failed)) claims.wait(RENEW_MILLIS);
                } catch (InterruptedException e) {
                    return;
                }
                if (closed && (finished.isEmpty() || failed)) return;
                done = Set.copyOf(finished);
                alive = Set.copyOf(sending);
            }
            if (done.isEmpty() && alive.isEmpty()) continue;
            try {
                registry.renewClaims(done, alive);
                synchronized (claims) {
                    finished.removeAll(done);
                }
                failed = false;
            } catch (SQLException | RuntimeException e) {
                if (!failed) log.warn("Cannot renew what this copy claimed of the shared room: {}", e.toString());
                failed = true;
            }
        }
    }

    @PreDestroy
    void close() throws InterruptedException {
        synchronized (claims) {
            closed = true;
            claims.notifyAll();
        }
        renewal.join(Duration.ofSeconds(5).toMillis());
    }

    /**
     * What may wait here. Waiting requests keep a thread and their body's part of
     * {@code InFlight}, so this protects the memory of one copy and stays its own.
     * As in the shared queue, a customer has one place. More batches of it cannot take those of others.
     */
    private static final class WaitingRequests {
        private final int most;
        /** By partition and customer, the permits of its batch. */
        private final Map<Integer, Map<String, Integer>> held = new HashMap<>();
        private int requests;
        private int permits;

        WaitingRequests(int inFlight) {
            this.most = PartitionBudget.waitingPermits(inFlight);
        }

        synchronized boolean enter(int partition, String customer, int size) {
            Map<String, Integer> here = held.computeIfAbsent(partition, p -> new HashMap<>());
            if (here.containsKey(customer)
                    || requests >= PartitionBudget.MAX_WAITERS || here.size() >= PartitionBudget.MAX_PER_PARTITION
                    || size > most - permits
                    || size > most / 2 - here.values().stream().mapToInt(Integer::intValue).sum()) {
                return false;
            }
            requests++;
            permits += size;
            here.put(customer, size);
            return true;
        }

        synchronized void leave(int partition, String customer, int size) {
            requests--;
            permits -= size;
            held.get(partition).remove(customer);
        }
    }
}

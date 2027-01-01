package com.auditflow.gateway.data;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Room for the requests that can cost far more than the rest. Each keeps a
 * database connection for as long as it takes, and the pool is shared by
 * every customer. So a customer gets only a few at a time, and all long work and
 * look-ups together always leave connections for everything else. Whoever does not
 * fit is told to come back (429), which the console does by itself. The answer
 * does not say which limit that was, because one of them is about the load of
 * the others. That is for the operator, in a metric.
 *
 * <p>Long work, a report or a dry run, is one of a kind per customer.
 * Look-ups, a report's summary, the statistics or a search that no index
 * serves, are normally short, so a customer gets two. They have room of their own: a download does not keep
 * anyone from a summary, nor the other way round. Long work has three places by default, because one
 * customer can take two of them.
 *
 * <p>These limits hold for all gateways together. Each of them first counts its own requests,
 * so that a flood of them costs no connection. Then the transaction that does the work claims
 * its {@link Place} in the database, as advisory locks that end with it. Nobody waits for
 * one, and nobody has to tidy up: if a gateway dies, so do its transactions. If the
 * claim fails, the work does not begin.
 *
 * <p>A change of a rule is short too, but it can wait for alerting, which
 * holds the rules of a whole batch. A customer waits with one connection
 * at most, and all changes on this gateway with half of those for look-ups. So the other
 * half and the rest of the pool stay free for reads. This protects only the pool,
 * and each gateway counts for itself.
 */
@Component
public class HeavyWork {

    private static final Logger log = LoggerFactory.getLogger(HeavyWork.class);

    private static final int LOOK_UPS_PER_CUSTOMER = 2;

    /** So long a change of a rule waits for its turn. It does so without a connection. */
    private static final long TURN = TimeUnit.SECONDS.toNanos(1);

    /**
     * One of the customer's own places and then one of those for everybody. A session
     * whose gateway is gone ends within a second even in the middle of a statement. If the
     * whole machine is gone, nobody closes the connection, and only time ends it.
     *
     * <p>The work gets one process. Otherwise the database would now and then have three of them
     * read the events of everybody.
     */
    private static final String CLAIM = """
            SELECT set_config('client_connection_check_interval', '1s', true), set_config('tcp_user_timeout', '30s', true),
                   set_config('max_parallel_workers_per_gather', '0', true),
                   CASE WHEN NOT EXISTS (SELECT FROM generate_series(1, ?) place WHERE pg_try_advisory_xact_lock(
                                hashtextextended('auditflow/work/own/' || ? || '/' || place, 0))) THEN 'customer'
                        WHEN NOT EXISTS (SELECT FROM generate_series(1, ?) place WHERE pg_try_advisory_xact_lock(
                                hashtextextended('auditflow/work/all/' || ? || '/' || place, 0))) THEN 'shared'
                        ELSE 'claimed' END AS outcome""";

    private record Room(String name, int places) {
    }

    private final Room heavy;
    private final Room lookUps;
    private final Room ruleChanges;
    private final Map<String, Integer> underWay = new HashMap<>();
    private final Counter ownLimit;
    private final Counter sharedLimit;
    private final Counter uncounted;
    private final ScheduledThreadPoolExecutor clock = new ScheduledThreadPoolExecutor(1, task -> {
        Thread thread = new Thread(task, "time-limits");
        thread.setDaemon(true);
        return thread;
    });

    public HeavyWork(@Value("${audit.database.heavy-requests:3}") int atOnce,
                     @Value("${audit.database.look-ups:4}") int lookUpsAtOnce,
                     @Value("${spring.datasource.hikari.maximum-pool-size:10}") int connections,
                     MeterRegistry registry) {
        if (atOnce < 1 || lookUpsAtOnce < 1) {
            throw new IllegalArgumentException("audit.database.heavy-requests and look-ups must be at least 1");
        }
        if (atOnce + lookUpsAtOnce >= connections) {
            throw new IllegalArgumentException(
                    "audit.database.heavy-requests and look-ups together must leave a connection of the pool for everything else");
        }
        this.heavy = new Room("heavy", atOnce);
        this.lookUps = new Room("look-ups", lookUpsAtOnce);
        this.ruleChanges = new Room("rule changes", Math.max(1, lookUpsAtOnce / 2));
        this.ownLimit = refused("customer", registry);
        this.sharedLimit = refused("shared", registry);
        this.uncounted = refused("unavailable", registry);
        clock.setRemoveOnCancelPolicy(true);
    }

    private static Counter refused(String limit, MeterRegistry registry) {
        return Counter.builder("auditflow.gateway.refused")
                .description("Large requests told to come back, by the limit that they met")
                .tag("limit", limit)
                .register(registry);
    }

    /** @param what as in "a dry run" */
    public <T> T run(String customerId, String what, Function<Place, T> work) {
        return within(new Place(new Room(what + '/' + customerId, 1), heavy), work);
    }

    /**
     * For work that depends on how fast the customer reads. After {@code longest} it has
     * lost its connection and its place, also if it is still writing to somebody who hardly reads.
     *
     * @throws QueryTimeoutException when that happened
     */
    public <T> T run(String customerId, String what, Duration longest, Function<Place, T> work) {
        Place place = new Place(new Room(what + '/' + customerId, 1), heavy);
        return within(place, claimed -> {
            ScheduledFuture<?> end = clock.schedule(claimed::timeIsUp, longest.toMillis(), TimeUnit.MILLISECONDS);
            try {
                T result = work.apply(claimed);
                claimed.leave();
                claimed.requireTime();
                return result;
            } catch (RuntimeException e) {
                if (claimed.isOver()) {
                    log.warn("Ended {} of {} after {}", what, customerId, longest);
                    throw new QueryTimeoutException(what + " took too long", e);
                }
                throw e;
            } finally {
                end.cancel(false);
            }
        });
    }

    /** For what is short unless the customer has a lot of data. */
    public <T> T lookUp(String customerId, Function<Place, T> work) {
        return within(new Place(new Room("a look-up/" + customerId, LOOK_UPS_PER_CUSTOMER), lookUps), work);
    }

    /** For what can wait for a lock on one of the customer's rules. */
    public <T> T changeRule(String customerId, Supplier<T> work) {
        Room own = new Room("a rule change/" + customerId, 1);
        List<Room> shared = List.of(ruleChanges, lookUps);
        enter(own, shared, TURN);
        try {
            return work.get();
        } finally {
            leave(own, shared);
        }
    }

    private <T> T within(Place place, Function<Place, T> work) {
        enter(place.own, List.of(place.shared), 0);
        try {
            return work.apply(place);
        } finally {
            place.leave();
        }
    }

    private synchronized void enter(Room own, List<Room> shared, long wait) {
        long deadline = System.nanoTime() + wait;
        for (Counter full; (full = full(own) ? ownLimit : shared.stream().anyMatch(this::full) ? sharedLimit : null) != null; ) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                throw comeBack(full);
            }
            try {
                TimeUnit.NANOSECONDS.timedWait(this, left);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw comeBack(full);
            }
        }
        underWay.merge(own.name, 1, Integer::sum);
        shared.forEach(room -> underWay.merge(room.name, 1, Integer::sum));
    }

    private boolean full(Room room) {
        return underWay.getOrDefault(room.name, 0) >= room.places;
    }

    private synchronized void leave(Room own, List<Room> shared) {
        leave(own);
        shared.forEach(this::leave);
        notifyAll();
    }

    private void leave(Room room) {
        underWay.computeIfPresent(room.name, (name, running) -> running == 1 ? null : running - 1);
    }

    private static ResponseStatusException comeBack(Counter limit) {
        limit.increment();
        return new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "too many large requests are running; try again in a moment");
    }

    @PreDestroy
    void close() {
        clock.shutdownNow();
    }

    /** What one large request holds. {@link TenantJdbc} claims it for all gateways, in the transaction that does the work. */
    public final class Place {

        private final Room own;
        private final Room shared;
        private Runnable end = () -> { };
        private boolean left;
        private boolean over;

        private Place(Room own, Room shared) {
            this.own = own;
            this.shared = shared;
        }

        /** @param end what else to free when the time is up, from another thread and at once */
        synchronized void whenTimeIsUp(Runnable end) {
            requireTime();
            this.end = end;
        }

        void claim(JdbcOperations transaction) {
            String outcome;
            try {
                outcome = transaction.queryForObject(CLAIM, (rs, i) -> rs.getString("outcome"),
                        own.places, own.name, shared.places, shared.name);
            } catch (DataAccessException e) {
                uncounted.increment();
                log.error("Refused a large request: the limits that all gateways share cannot be checked: {}", e.getClass().getSimpleName());
                throw new DataAccessResourceFailureException("The shared limits cannot be checked", e);
            }
            switch (outcome) {
                case "claimed" -> { }
                case "customer" -> throw comeBack(ownLimit);
                default -> throw comeBack(sharedLimit);
            }
        }

        /** Fails once the time is up. For whoever goes on without the database. */
        public synchronized void requireTime() {
            if (over) {
                throw new QueryTimeoutException("The time is up");
            }
        }

        private synchronized boolean isOver() {
            return over;
        }

        private synchronized void timeIsUp() {
            if (!left) {
                over = true;
                end.run();
                leave();
            }
        }

        private synchronized void leave() {
            if (!left) {
                left = true;
                HeavyWork.this.leave(own, List.of(shared));
            }
        }
    }
}

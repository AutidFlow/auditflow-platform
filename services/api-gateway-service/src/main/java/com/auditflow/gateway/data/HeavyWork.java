package com.auditflow.gateway.data;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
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
 * anyone from a summary, nor the other way round.
 *
 * <p>A change of a rule is short too, but it can wait for alerting, which
 * holds the rules of a whole batch. A customer waits with one connection
 * at most. There is no limit for all of them together, so many customers who change
 * rules at the same moment can take every connection until alerting is done or the
 * statement times out.
 *
 * <p>Per instance of the gateway, like the pool it protects.
 */
@Component
public class HeavyWork {

    private static final int LOOK_UPS_PER_CUSTOMER = 2;

    private final Semaphore room;
    private final Semaphore lookUpRoom;
    private final Map<String, Integer> underWay = new HashMap<>();
    private final Counter ownLimit;
    private final Counter sharedLimit;

    public HeavyWork(@Value("${audit.database.heavy-requests:4}") int atOnce,
                     @Value("${audit.database.look-ups:4}") int lookUpsAtOnce,
                     @Value("${spring.datasource.hikari.maximum-pool-size:10}") int connections,
                     MeterRegistry registry) {
        if (atOnce + lookUpsAtOnce >= connections) {
            throw new IllegalArgumentException(
                    "audit.database.heavy-requests and look-ups together must leave a connection of the pool for everything else");
        }
        this.room = new Semaphore(atOnce);
        this.lookUpRoom = new Semaphore(lookUpsAtOnce);
        this.ownLimit = refused("customer", registry);
        this.sharedLimit = refused("shared", registry);
    }

    private static Counter refused(String limit, MeterRegistry registry) {
        return Counter.builder("auditflow.gateway.refused")
                .description("Large requests told to come back, by the limit that they met")
                .tag("limit", limit)
                .register(registry);
    }

    /** @param what as in "a dry run" */
    public <T> T run(String customerId, String what, Supplier<T> work) {
        return within(room, what + '/' + customerId, 1, work);
    }

    /** For what is short unless the customer has a lot of data. */
    public <T> T lookUp(String customerId, Supplier<T> work) {
        return within(lookUpRoom, "/" + customerId, LOOK_UPS_PER_CUSTOMER, work);
    }

    /** For what can wait for a lock on one of the customer's rules. */
    public <T> T changeRule(String customerId, Supplier<T> work) {
        return limited("a rule change/" + customerId, 1, work);
    }

    private <T> T within(Semaphore room, String mine, int limit, Supplier<T> work) {
        return limited(mine, limit, () -> {
            if (!room.tryAcquire()) {
                throw comeBack(sharedLimit);
            }
            try {
                return work.get();
            } finally {
                room.release();
            }
        });
    }

    private <T> T limited(String mine, int limit, Supplier<T> work) {
        if (!enter(mine, limit)) {
            throw comeBack(ownLimit);
        }
        try {
            return work.get();
        } finally {
            leave(mine);
        }
    }

    private synchronized boolean enter(String mine, int limit) {
        int before = underWay.getOrDefault(mine, 0);
        if (before == limit) {
            return false;
        }
        underWay.put(mine, before + 1);
        return true;
    }

    private synchronized void leave(String mine) {
        underWay.computeIfPresent(mine, (key, running) -> running == 1 ? null : running - 1);
    }

    private static ResponseStatusException comeBack(Counter limit) {
        limit.increment();
        return new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "too many large requests are running; try again in a moment");
    }
}

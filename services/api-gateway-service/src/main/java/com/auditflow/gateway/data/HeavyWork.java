package com.auditflow.gateway.data;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.function.Supplier;

/**
 * Room for the few requests that cost far more than the rest: a report, a
 * dry run. Each keeps a database connection for as long as it takes, and
 * the pool is shared by every customer. So a customer gets one of a kind
 * at a time, and all of them together never hold more than a few
 * connections. Whoever does not fit is told to come back (429), which the
 * console does by itself.
 *
 * <p>Per instance of the gateway, like the pool it protects.
 */
@Component
public class HeavyWork {

    private final Semaphore room;
    private final Set<String> underWay = ConcurrentHashMap.newKeySet();

    public HeavyWork(@Value("${audit.database.heavy-requests:4}") int atOnce) {
        this.room = new Semaphore(atOnce);
    }

    /** @param what as in "a dry run" */
    public <T> T run(String customerId, String what, Supplier<T> work) {
        String mine = what + '/' + customerId;
        if (!underWay.add(mine)) {
            throw comeBack(what + " is already running for this customer; try again in a moment");
        }
        try {
            if (!room.tryAcquire()) {
                throw comeBack("too many large requests are running; try again in a moment");
            }
            try {
                return work.get();
            } finally {
                room.release();
            }
        } finally {
            underWay.remove(mine);
        }
    }

    private static ResponseStatusException comeBack(String why) {
        return new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, why);
    }
}

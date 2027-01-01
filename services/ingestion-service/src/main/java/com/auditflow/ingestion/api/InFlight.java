package com.auditflow.ingestion.api;

import com.auditflow.ingestion.intake.RefusedException;
import com.auditflow.ingestion.intake.RefusedException.Limit;
import com.auditflow.ingestion.intake.RefusedException.Reason;
import com.auditflow.ingestion.intake.Source;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/**
 * How much this service takes on at once. A request holds one permit for
 * every 64 KB of its body, and at least one, from before the body is read
 * until its answer is known.
 *
 * <p>Every POST waits for Kafka on a thread of its own. Without a bound, a
 * broker outage collects those threads: a few hundred waiting requests are
 * all that Tomcat has, the liveness probe finds none left, and ECS kills a
 * healthy task over a problem the broker has. So a request that does not fit
 * is told to come back, at once, and the threads that remain keep answering.
 * Counting by size makes the same number bound the memory the bodies take.
 *
 * <p>One source gets three quarters at most. Otherwise the one that sends
 * slowest, or whose partition has lost its leader, ends up with every permit
 * and shuts the others out.
 *
 * <p>Each copy of intake counts for itself, because this protects its own
 * memory and threads. A further copy brings its own.
 */
@Component
class InFlight {

    static final int PERMIT_BYTES = 64 * 1024;
    static final String TOO_MANY_WAITING = "too many requests are waiting to be stored; send this one again";

    private final Semaphore permits;
    private final int perSource;
    private final Duration bodyTimeout;
    private final Map<String, Integer> heldBySource = new ConcurrentHashMap<>();

    InFlight(@Value("${audit.ingestion.max-in-flight:150}") int max,
             @Value("${server.tomcat.threads.max:200}") int threads,
             @Value("${audit.ingestion.body-timeout:20s}") Duration bodyTimeout) {
        if (max < 1 || max >= threads) {
            throw new IllegalArgumentException("audit.ingestion.max-in-flight is " + max + ": it must be at least 1 and"
                    + " below server.tomcat.threads.max (" + threads + "), which leaves threads for the health probes");
        }
        this.bodyTimeout = bodyTimeout;
        this.permits = new Semaphore(max);
        this.perSource = Math.max(1, max * 3 / 4);
    }

    /** @throws RefusedException when there is no room; it never waits for some */
    Slot enter(Source source) {
        return new Slot(source);
    }

    /** What one request holds until it is closed. */
    final class Slot implements AutoCloseable {

        private final Source source;
        private List<byte[]> parts = List.of();
        private int held;

        private Slot(Source source) {
            this.source = source;
            take();
        }

        /**
         * All of the body, or a refusal as soon as it turns out longer than
         * {@code maxBytes}. It is counted as it arrives: a Content-Length is
         * what the sender says, and a chunked body has none.
         */
        InputStream read(InputStream body, int maxBytes) {
            parts = List.of();
            List<byte[]> received = new ArrayList<>();
            int length = 0;
            BodyReader reader = new BodyReader(body, bodyTimeout);
            try {
                byte[] part;
                while ((part = reader.next(PERMIT_BYTES)).length > 0) {
                    length += part.length;
                    if (length > maxBytes) {
                        throw new RefusedException(Reason.TOO_LARGE, 1, 0,
                                "the request body is larger than " + maxBytes / 1024 + " KB");
                    }
                    if (!received.isEmpty()) {
                        take();
                    }
                    received.add(part);
                }
            } catch (SocketTimeoutException e) {
                // The events are not at fault, so the source must not give up on them
                throw RefusedException.notStored(null, 1, "the request body took too long; send it again");
            } catch (IOException e) {
                throw new RefusedException(Reason.MALFORMED, 1, 0, "the request body could not be read to its end");
            }
            parts = received;
            return replay();
        }

        InputStream replay() {
            return new SequenceInputStream(Collections.enumeration(parts.stream().map(ByteArrayInputStream::new).toList()));
        }

        void discardBody() {
            parts = List.of();
        }

        int permits() {
            return held;
        }

        private void take() {
            boolean mayHoldMore = heldBySource.merge(source.tenant(), 1, Integer::sum) <= perSource;
            if (!mayHoldMore || !permits.tryAcquire()) {
                giveBack(1);
                throw RefusedException.notStored(mayHoldMore ? Limit.IN_FLIGHT : Limit.CUSTOMER_IN_FLIGHT, 1, TOO_MANY_WAITING);
            }
            held++;
        }

        private void giveBack(int count) {
            heldBySource.computeIfPresent(source.tenant(), (s, all) -> all > count ? all - count : null);
        }

        @Override
        public void close() {
            discardBody();
            permits.release(held);
            giveBack(held);
        }
    }
}

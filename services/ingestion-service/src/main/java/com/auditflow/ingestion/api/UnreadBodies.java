package com.auditflow.ingestion.api;

import jakarta.servlet.ServletException;
import org.apache.catalina.connector.Request;
import org.apache.catalina.connector.Response;
import org.apache.catalina.valves.ValveBase;
import org.apache.coyote.ActionCode;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Reads and drops what is left of a body that was refused. A client that is
 * cut off in the middle of sending sees a broken connection instead of our
 * answer. But waiting for the rest takes a thread, and anybody can send a
 * body that never ends, also without a token.
 *
 * <p>So a tenth of the threads never waits for that. Once the others are
 * busy, and after the time that any body may take, the connection is closed.
 */
final class UnreadBodies extends ValveBase {

    private static final long MAX_BYTES = 8 * 1024 * 1024;

    private final int mostBusy;
    private final long timeout;
    private final AtomicInteger busy = new AtomicInteger();

    UnreadBodies(int threads, Duration timeout) {
        super(true);
        this.mostBusy = threads - Math.max(1, threads / 10);
        this.timeout = timeout.toNanos();
    }

    @Override
    public void invoke(Request request, Response response) throws IOException, ServletException {
        busy.incrementAndGet();
        try {
            getNext().invoke(request, response);
            if (!isRead(request) && !drop(request)) {
                request.getCoyoteRequest().action(ActionCode.DISABLE_SWALLOW_INPUT, null);
            }
        } finally {
            busy.decrementAndGet();
        }
    }

    private static boolean isRead(Request request) {
        AtomicBoolean read = new AtomicBoolean();
        request.getCoyoteRequest().action(ActionCode.REQUEST_BODY_FULLY_READ, read);
        return read.get();
    }

    /** @return whether all of it was read. If not, Tomcat must not wait for the rest either */
    private boolean drop(Request request) {
        var sent = request.getCoyoteRequest();
        // Who waits for a 100 before sending the body has got another answer, and one that failed fails again
        if (sent.hasExpectation() || sent.getErrorException() != null || busy.get() > mostBusy) {
            return false;
        }
        byte[] dropped = new byte[8 * 1024];
        long deadline = sent.getStartTimeNanos() + timeout;
        try {
            var body = request.getInputStream();
            for (long length = 0; length <= MAX_BYTES && System.nanoTime() - deadline < 0; ) {
                int read = body.read(dropped);
                if (read < 0) {
                    return true;
                }
                length += read;
            }
        } catch (IOException e) {
            // it stopped sending
        }
        return false;
    }
}

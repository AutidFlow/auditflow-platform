package com.auditflow.common.web;

import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import org.apache.catalina.connector.Request;
import org.apache.catalina.connector.Response;
import org.apache.catalina.valves.ValveBase;
import org.apache.coyote.ActionCode;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shares out the threads that answer requests. A client can keep one for as
 * long as it likes: with a body that never ends or an answer that it does
 * not read. All customers need them, so a client gets only a part of them
 * ({@link #hold}).
 *
 * <p>Refused bodies that are still arriving have a part of their own. A
 * client that is cut off in the middle of sending sees a broken connection
 * instead of our answer, so the rest is read and dropped, but anybody can
 * send such a body, also without a token.
 *
 * <p>Both parts together leave a tenth of the threads free, however many
 * clients there are. What does not fit is turned away at once.
 */
public final class RequestThreads extends ValveBase {

    /** More than the hundred small answers that one connection gets, so those never wait for a reader. */
    private static final String SEND_BUFFER = Integer.toString(256 * 1024);

    private static final String THREADS = RequestThreads.class.getName();
    private static final String CLIENT = THREADS + ".client";
    private static final long MAX_DROPPED = 8 * 1024 * 1024;

    private final int mostHeld;
    private final int mostPerClient;
    private final int mostDropping;
    private final long bodyTimeout;
    private final String withoutBody;
    private final AtomicInteger held = new AtomicInteger();
    private final AtomicInteger dropping = new AtomicInteger();
    private final Map<String, Integer> heldByClient = new ConcurrentHashMap<>();

    public RequestThreads(int threads, int mostPerClient, int mostDropping, Duration bodyTimeout) {
        this(threads, mostPerClient, mostDropping, bodyTimeout, "/actuator");
    }

    /** For a port that serves health only. Nobody there counts a thread, so no request may bring a body. */
    public static RequestThreads healthOnly(int threads) {
        return new RequestThreads(threads, threads / 4, threads / 5, Duration.ofSeconds(20), "");
    }

    private RequestThreads(int threads, int mostPerClient, int mostDropping, Duration bodyTimeout, String withoutBody) {
        super(true);
        this.mostHeld = threads - tenth(threads) - mostDropping;
        this.mostPerClient = mostPerClient;
        this.mostDropping = mostDropping;
        this.bodyTimeout = bodyTimeout.toNanos();
        this.withoutBody = withoutBody;
        if (mostPerClient < 1 || mostDropping < 1 || mostPerClient >= mostHeld) {
            throw new IllegalArgumentException("server.tomcat.threads.max is " + threads + ": that leaves no threads for"
                    + " other customers beside one client (" + mostPerClient + ") and refused bodies (" + mostDropping + ")");
        }
    }

    public void guard(TomcatServletWebServerFactory tomcat) {
        tomcat.addEngineValves(this);
        tomcat.addConnectorCustomizers(connector -> connector.setProperty("socket.txBufSize", SEND_BUFFER));
    }

    public static int tenth(int threads) {
        return Math.max(1, threads / 10);
    }

    /**
     * Counts the thread of this request as {@code client}'s until the answer has left.
     *
     * @return false when that client, or all together, have their share already
     */
    public static boolean hold(HttpServletRequest request, String client) {
        if (!(request.getAttribute(THREADS) instanceof RequestThreads threads) || request.getAttribute(CLIENT) != null) {
            return true;
        }
        // Its own share first. Requests beyond that must not count against the others, not even for a moment
        if (threads.heldByClient.merge(client, 1, Integer::sum) > threads.mostPerClient) {
            threads.giveBack(client);
            return false;
        }
        if (threads.held.incrementAndGet() > threads.mostHeld) {
            threads.held.decrementAndGet();
            threads.giveBack(client);
            return false;
        }
        request.setAttribute(CLIENT, client);
        return true;
    }

    private void giveBack(String client) {
        heldByClient.computeIfPresent(client, (name, own) -> own > 1 ? own - 1 : null);
    }

    @Override
    public void invoke(Request request, Response response) throws IOException, ServletException {
        request.setAttribute(THREADS, this);
        try {
            // Decoded and normalized, so no other spelling gets past this. Without a path Tomcat has answered 503
            // already, because it began to stop while the request arrived
            String path = request.getDecodedRequestURI();
            if (path != null && path.startsWith(withoutBody) && !isRead(request)) {
                // Actuator reads the body of every request, and nobody counts the thread of a health probe
                response.setStatus(400);
            } else {
                getNext().invoke(request, response);
            }
            if (!isRead(request) && !drop(request)) {
                // Otherwise Tomcat waits for the rest itself
                request.getCoyoteRequest().action(ActionCode.DISABLE_SWALLOW_INPUT, null);
            }
            // Tomcat would do this next, but then nobody would count the wait for a slow reader
            response.finishResponse();
        } finally {
            if (request.getAttribute(CLIENT) instanceof String client) {
                held.decrementAndGet();
                giveBack(client);
            }
        }
    }

    private static boolean isRead(Request request) {
        AtomicBoolean read = new AtomicBoolean();
        request.getCoyoteRequest().action(ActionCode.REQUEST_BODY_FULLY_READ, read);
        return read.get();
    }

    /** @return whether all of it was read */
    private boolean drop(Request request) {
        var sent = request.getCoyoteRequest();
        // Who waits for a 100 before sending the body has got another answer, and one that failed fails again
        if (sent.hasExpectation() || sent.getErrorException() != null) {
            return false;
        }
        try {
            if (dropping.incrementAndGet() > mostDropping) {
                return false;
            }
            byte[] dropped = new byte[8 * 1024];
            long deadline = sent.getStartTimeNanos() + bodyTimeout;
            var body = request.getInputStream();
            for (long length = 0; length <= MAX_DROPPED && System.nanoTime() - deadline < 0; ) {
                int read = body.read(dropped);
                if (read < 0) {
                    return true;
                }
                length += read;
            }
        } catch (IOException e) {
            // it stopped sending
        } finally {
            dropping.decrementAndGet();
        }
        return false;
    }
}

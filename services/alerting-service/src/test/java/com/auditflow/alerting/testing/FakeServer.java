package com.auditflow.alerting.testing;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Somebody else's server, on this machine: Slack's or Amazon's. It answers
 * 200 unless told otherwise, and remembers what it was sent.
 */
public final class FakeServer implements AutoCloseable {

    /** @param at when it arrived, on {@link System#nanoTime}'s clock */
    public record Request(String path, String body, long at) {
    }

    /** @param after how long to think about it first */
    public record Answer(int status, String body, Map<String, String> headers, Duration after) {

        public static Answer of(int status) {
            return of(status, "");
        }

        public static Answer of(int status, String body) {
            return new Answer(status, body, Map.of(), Duration.ZERO);
        }

        public Answer with(String header, String value) {
            return new Answer(status, body, Map.of(header, value), after);
        }

        public Answer after(Duration thinking) {
            return new Answer(status, body, headers, thinking);
        }
    }

    private final HttpServer server;
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private final Map<String, Deque<Answer>> answers = new ConcurrentHashMap<>();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private final Map<String, AtomicInteger> unanswered = new ConcurrentHashMap<>();
    private final Map<String, Integer> mostUnanswered = new ConcurrentHashMap<>();

    public FakeServer() {
        try {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.setExecutor(threads);
        server.createContext("/", this::handle);
        server.start();
    }

    /** One after the other; the last one from then on. */
    public FakeServer answer(String path, Answer... inTurn) {
        answers.put(path, new ArrayDeque<>(List.of(inTurn)));
        return this;
    }

    public String url(String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    public List<Request> requests() {
        return requests;
    }

    public List<String> bodies(String path) {
        return requests.stream().filter(request -> request.path().equals(path)).map(Request::body).toList();
    }

    /** The most requests for this path that were waiting for their answer at the same time. */
    public int mostAtOnce(String path) {
        return mostUnanswered.getOrDefault(path, 0);
    }

    private void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        AtomicInteger now = unanswered.computeIfAbsent(path, p -> new AtomicInteger());
        try (exchange) {
            mostUnanswered.merge(path, now.incrementAndGet(), Math::max);
            requests.add(new Request(path, new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8),
                    System.nanoTime()));
            Answer answer = next(path);
            Thread.sleep(answer.after().toMillis());
            answer.headers().forEach(exchange.getResponseHeaders()::add);
            byte[] body = answer.body().getBytes(StandardCharsets.UTF_8);
            // Before the answer, because the next request can follow it at once.
            now.decrementAndGet();
            exchange.sendResponseHeaders(answer.status(), body.length == 0 ? -1 : body.length);
            exchange.getResponseBody().write(body);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private Answer next(String path) {
        Deque<Answer> queue = answers.get(path);
        if (queue == null) {
            return Answer.of(200, "ok");
        }
        synchronized (queue) {
            return queue.size() > 1 ? queue.poll() : queue.peek();
        }
    }

    @Override
    public void close() {
        server.stop(0);
        threads.shutdownNow();
    }
}

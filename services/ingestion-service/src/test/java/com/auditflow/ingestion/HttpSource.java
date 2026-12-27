package com.auditflow.ingestion;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

/** An event source as it is in the field: plain HTTP over a real connection to the running server. */
final class HttpSource {

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private final int port;
    private final String token;

    /** @param token what to present, or null for nothing */
    HttpSource(int port, String token) {
        this.port = port;
        this.token = token;
    }

    String token() {
        return token;
    }

    HttpResponse<String> post(String path, String json) {
        return send(request(path).POST(BodyPublishers.ofString(json))).join();
    }

    CompletableFuture<HttpResponse<String>> postLater(String path, byte[] body) {
        // The JDK 17 byte-array publisher can eagerly copy the entire batch
        // per request. Keep all 200 requests concurrent and stream the shared
        // fixture with the same Content-Length as a normal client.
        BodyPublisher payload = body.length > 64 * 1024
                ? BodyPublishers.fromPublisher(BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(body)), body.length)
                : BodyPublishers.ofByteArray(body);
        return send(request(path).POST(payload));
    }

    /** Without a Content-Length: the server learns how long it is by reading it. */
    HttpResponse<String> postChunked(String path, byte[] body) {
        BodyPublisher unknownLength = BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(body));
        return send(request(path).POST(unknownLength)).join();
    }

    HttpResponse<String> get(String path) {
        return send(request(path).GET()).join();
    }

    HttpRequest.Builder request(String path) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json");
        return token == null ? request : request.header("X-Audit-Token", token);
    }

    CompletableFuture<HttpResponse<String>> send(HttpRequest.Builder request) {
        return HTTP.sendAsync(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    /**
     * Posts to {@code target} exactly as written, which no HTTP library
     * promises to do, and returns the status.
     */
    int statusOfRawPost(String target, String json) {
        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(10_000);
            OutputStream out = socket.getOutputStream();
            out.write(("POST " + target + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
                    + (token == null ? "" : "X-Audit-Token: " + token + "\r\n")
                    + "Content-Type: application/json\r\nContent-Length: " + json.length() + "\r\n\r\n"
                    + json).getBytes(StandardCharsets.US_ASCII));
            String answer = new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            return Integer.parseInt(answer.split(" ", 3)[1]);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

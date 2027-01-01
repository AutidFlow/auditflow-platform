package com.auditflow.alerting.delivery;

import com.auditflow.alerting.testing.FakeServer;
import com.auditflow.alerting.testing.FakeServer.Answer;
import com.auditflow.common.json.AuditJson;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

class SlackNotifierTest {

    private static final AlertMessage MESSAGE = AlertMessageTest.message("Failed login", "LOGIN_FAILURE");

    private final FakeServer slack = new FakeServer();

    @AfterEach
    void close() {
        slack.close();
    }

    private static Outcome sendTo(String webhook, AlertMessage message) {
        return new SlackNotifier(new Destinations<>("slack", "acme=" + webhook, URI::create,
                (customer, destination) -> true)).send("acme", message);
    }

    private Outcome slackAnswers(Answer answer) {
        slack.answer("/hook", answer);
        return sendTo(slack.url("/hook"), MESSAGE);
    }

    private JsonNode posted(AlertMessage message) {
        assertThat(sendTo(slack.url("/hook"), message)).isEqualTo(Outcome.SENT);
        return AuditJson.mapper().readTree(slack.requests().get(slack.requests().size() - 1).body());
    }

    @Test
    void itPostsPlainTextAndOneLinkOfOurOwn() {
        JsonNode post = posted(MESSAGE);

        assertThat(post.at("/blocks/0/text/type").asString()).isEqualTo("plain_text");
        assertThat(post.at("/blocks/0/text/text").asString()).isEqualTo("""
                [AuditFlow] Failed login (HIGH risk)
                Customer: acme
                Event: AUTH_EVENT LOGIN_FAILURE
                When: 2026-07-01 10:15:30 UTC""");
        assertThat(post.at("/blocks/1/text/text").asString())
                .isEqualTo("<https://console.example/alerts/0f8fad5b-d9cb-369f-a165-70867728950e|Open this alert in AuditFlow>");
        assertThat(post.at("/blocks")).hasSize(2);
        assertThat(post.at("/text").asString()).isEqualTo("[AuditFlow] Failed login (HIGH risk)");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "<!channel>", "<!here|here>", "<@U012AB3CD>", "<#C024BE7LR>",
            "<https://evil.example|click here>", "https://evil.example",
            "`code` ```block``` *bold* _it_ ~no~", "&lt;!channel&gt;", "\r\n<!everyone>\r\n> quote"})
    void nothingASourceOrACustomerWroteIsMarkup(String hostile) {
        JsonNode post = posted(AlertMessageTest.message(hostile, hostile));

        // The blocks show it letter by letter, except that it stays on its line.
        String shown = hostile.replaceAll("\\s+", " ").strip();
        assertThat(post.at("/blocks/0/text/type").asString()).isEqualTo("plain_text");
        assertThat(post.at("/blocks/0/text/emoji").asBoolean()).isFalse();
        assertThat(post.at("/blocks/0/text/text").asString().lines())
                .hasSize(4).contains("[AuditFlow] " + shown + " (HIGH risk)", "Event: AUTH_EVENT " + shown);
        // The one block that is markup has nothing of theirs in it.
        assertThat(post.at("/blocks/1/text/text").asString())
                .matches("<https://console\\.example/alerts/[0-9a-f-]+\\|Open this alert in AuditFlow>");
        // The fallback is markup, so what makes markup is escaped, and escaped once.
        String fallback = post.at("/text").asString();
        assertThat(fallback).doesNotContain("<", ">", "\n", "\r");
        assertThat(fallback.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&"))
                .isEqualTo("[AuditFlow] " + shown + " (HIGH risk)");
        assertThat(post.at("/mrkdwn").asBoolean(true)).isFalse();
        assertThat(post.at("/unfurl_links").asBoolean(true)).isFalse();
        assertThat(post.at("/unfurl_media").asBoolean(true)).isFalse();
        assertThat(post.has("link_names")).isFalse();
    }

    @ParameterizedTest
    @CsvSource({"200,SENT", "400,REFUSED", "403,REFUSED", "404,REFUSED", "410,REFUSED", "429,RETRY", "500,RETRY", "503,RETRY"})
    void theStatusSaysWhetherTryingAgainMakesSense(int status, Outcome.Result result) {
        assertThat(slackAnswers(Answer.of(status, "invalid_payload")).result()).isEqualTo(result);
        assertThat(slack.requests()).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource({"30,30", "0,0", "86400,600", "999999999999,0", "'Wed, 21 Oct 2026 07:28:00 GMT',0", "-5,0"})
    void tooManyRequestsSaysHowLongToWait(String retryAfter, long seconds) {
        Outcome outcome = slackAnswers(Answer.of(429).with("Retry-After", retryAfter));

        assertThat(outcome.result()).isEqualTo(Outcome.Result.RETRY);
        assertThat(outcome.notBefore()).isEqualTo(Duration.ofSeconds(seconds));
    }

    @Test
    void aRedirectIsNotFollowed() {
        Outcome outcome = slackAnswers(Answer.of(307).with("Location", slack.url("/elsewhere")));

        assertThat(outcome.result()).isEqualTo(Outcome.Result.REFUSED);
        assertThat(slack.bodies("/elsewhere")).isEmpty();
    }

    @Test
    void aSlackThatDoesNotAnswerIsNotWaitedFor() {
        Instant start = Instant.now();

        Outcome outcome = slackAnswers(Answer.of(200).after(Duration.ofSeconds(8)));

        assertThat(outcome.result()).isEqualTo(Outcome.Result.RETRY);
        assertThat(Duration.between(start, Instant.now())).isBetween(Duration.ofSeconds(4), Duration.ofSeconds(7));
    }

    @Test
    void aSlackThatCannotBeReachedIsNotWaitedForEither() throws IOException {
        // A full queue of connections nobody accepts: the next one gets no answer at all.
        List<Socket> queue = new ArrayList<>();
        try (ServerSocket full = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            try {
                while (queue.size() < 50) {
                    Socket socket = new Socket();
                    queue.add(socket);
                    socket.connect(new InetSocketAddress(full.getInetAddress(), full.getLocalPort()), 300);
                }
            } catch (SocketTimeoutException e) {
                // full
            }
            Instant start = Instant.now();

            Outcome outcome = sendTo("http://127.0.0.1:" + full.getLocalPort() + "/hook", MESSAGE);

            assertThat(outcome).isEqualTo(Outcome.noAnswer("HttpConnectTimeoutException"));
            assertThat(Duration.between(start, Instant.now())).isBetween(Duration.ofMillis(1500), Duration.ofSeconds(4));
        } finally {
            for (Socket socket : queue) {
                socket.close();
            }
        }
    }

    @Test
    void anAnswerWhoseBodyNeverEndsIsStillAnAnswer() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
            CompletableFuture<Socket> connection = CompletableFuture.supplyAsync(() -> {
                try {
                    Socket socket = server.accept();
                    socket.getOutputStream().write(
                            "HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\nok".getBytes(StandardCharsets.US_ASCII));
                    return socket;
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            });
            Instant start = Instant.now();

            assertThat(sendTo("http://127.0.0.1:" + server.getLocalPort() + "/hook", MESSAGE)).isEqualTo(Outcome.SENT);
            assertThat(Duration.between(start, Instant.now())).isLessThan(Duration.ofSeconds(3));
            connection.get().close();
        }
    }

    @Test
    void whatWentWrongIsToldWithoutTheWebhook() {
        Outcome refusedConnection = sendTo("http://127.0.0.1:1/services/SECRET", MESSAGE);

        assertThat(refusedConnection.result()).isEqualTo(Outcome.Result.RETRY);
        assertThat(refusedConnection.reason()).isEqualTo("ConnectException");
        assertThat(slackAnswers(Answer.of(404, "no_service /hook")).reason()).isEqualTo("HTTP 404");
    }

    @Test
    void aCustomerWithoutAWebhookHasNoDestination() {
        Notifier notifier = new SlackNotifier(new Destinations<>("slack", "acme=" + slack.url("/acme"), URI::create,
                (customer, destination) -> true));

        assertThat(notifier.send("globex", MESSAGE)).isEqualTo(Outcome.NO_DESTINATION);
        assertThat(slack.requests()).isEmpty();
    }
}

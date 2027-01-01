package com.auditflow.alerting.delivery;

import com.auditflow.common.json.AuditJson;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Posts alerts to a Slack incoming webhook. */
final class SlackNotifier implements Notifier {

    /** Slack asks for seconds. A header that says "tomorrow" must not hide an alert until then. */
    private static final Duration LONGEST_WAIT = Duration.ofMinutes(10);

    private final Destinations<URI> webhooks;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(CONNECT_TIMEOUT)
            // the alert is for the address that was configured, not for one it points at
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();

    SlackNotifier(Destinations<URI> webhooks) {
        this.webhooks = webhooks;
    }

    @Override
    public Outcome send(String customerId, AlertMessage message) {
        URI webhook = webhooks.of(customerId).orElse(null);
        if (webhook == null) {
            return Outcome.NO_DESTINATION;
        }
        HttpRequest request = HttpRequest.newBuilder(webhook)
                .timeout(TIMEOUT)
                .header("Content-Type", "application/json; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload(message)))
                .build();
        try {
            HttpResponse<InputStream> response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
            // The status is the whole answer. The timeout above ends with the
            // headers, so waiting for the body could take forever.
            response.body().close();
            return outcome(response);
        } catch (IOException e) {
            // not its message, which can contain the webhook
            return Outcome.noAnswer(e.getClass().getSimpleName());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Outcome.retry("interrupted");
        }
    }

    private static Outcome outcome(HttpResponse<?> response) {
        int status = response.statusCode();
        String reason = "HTTP " + status;
        if (status / 100 == 2) {
            return Outcome.SENT;
        }
        if (status == 429) {
            return Outcome.retry(reason, retryAfter(response));
        }
        // a 4xx is about the webhook or the message, and neither will change
        return status >= 500 ? Outcome.retry(reason) : Outcome.refused(reason);
    }

    private static Duration retryAfter(HttpResponse<?> response) {
        return response.headers().firstValue("Retry-After")
                .filter(seconds -> seconds.matches("\\d{1,9}"))
                .map(seconds -> Duration.ofSeconds(Long.parseLong(seconds)))
                .map(wait -> wait.compareTo(LONGEST_WAIT) < 0 ? wait : LONGEST_WAIT)
                .orElse(Duration.ZERO);
    }

    /**
     * Slack shows a {@code plain_text} block letter by letter: no mentions,
     * no links, no formatting. {@code text} is what a phone's lock screen
     * shows. That one is markup and has to be escaped. The only link is our
     * own, in a block of its own.
     */
    private static byte[] payload(AlertMessage message) {
        String everything = message.subject() + "\n" + String.join("\n", message.details());
        return AuditJson.mapper().writeValueAsBytes(Map.of(
                "text", message.subject().replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"),
                "mrkdwn", false,
                // or Slack fetches an address it finds in the text, and shows the page
                "unfurl_links", false,
                "unfurl_media", false,
                "blocks", List.of(
                        section(Map.of("type", "plain_text", "emoji", false, "text", everything)),
                        section(Map.of("type", "mrkdwn", "verbatim", true,
                                "text", "<" + message.link() + "|Open this alert in AuditFlow>")))));
    }

    private static Map<String, Object> section(Map<String, Object> text) {
        return Map.of("type", "section", "text", text);
    }
}

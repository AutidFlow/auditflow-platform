package com.auditflow.agent.publish;

import com.auditflow.agent.SourceBinding;
import com.auditflow.agent.collector.ConfirmedCoverage;
import com.auditflow.agent.collector.CoverageClaim;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.sql.SqlRedactor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URI;
import java.net.URL;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The runner can commit a page only when every event has either a receipt
 * from ingestion or a durable copy in quarantine, and the registry has the
 * period that the page covers. A lost answer means
 * replaying the page with the same event ids.
 */
@Component
public final class IngestionPublisher implements ConfirmedCoverage {

    private static final Logger log = LoggerFactory.getLogger(IngestionPublisher.class);
    private static final int MAX_EVENTS = 500;
    private static final int MAX_COVERAGE = 1024;
    private static final int MAX_RECEIPT = 1024 * 1024;

    private final URL endpoint;
    private final String token;
    private final SourceBinding binding;
    private final Quarantine quarantine;
    private Instant retryAt = Instant.MIN;
    private int failures;

    public IngestionPublisher(@Value("${agent.ingestion.url}") String url,
                              @Value("${agent.ingestion.token:}") String token,
                              @Value("${agent.ingestion.allow-insecure:false}") boolean allowInsecure,
                              @Value("${agent.checkpoint-file:}") String checkpoint,
                              SourceBinding binding) {
        this.binding = binding;
        this.endpoint = endpoint(url, binding.instance() == null);
        if (binding.instance() != null) {
            if (!token.matches("af1_[a-f0-9]{64}") || allowInsecure) {
                throw new IllegalArgumentException("A provisioned credential and secure transport are required");
            }
        }
        if (!token.isEmpty() && !token.matches("[!-~]+")) {
            throw new IllegalArgumentException("Invalid agent.ingestion.token header characters");
        }
        this.token = token;
        this.quarantine = new Quarantine(checkpoint);
    }

    private static URL endpoint(String url, boolean local) {
        URI base;
        try {
            base = URI.create(url);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid agent.ingestion.url");
        }
        String host = base.getHost();
        if (host == null || base.getUserInfo() != null || base.getQuery() != null || base.getFragment() != null
                || !Set.of("http", "https").contains(base.getScheme())) {
            throw new IllegalArgumentException("agent.ingestion.url must be an HTTP(S) base URL without credentials");
        }
        if (!local && !"https".equals(base.getScheme())) {
            throw new IllegalArgumentException("Use HTTPS for enrolled ingestion");
        }
        if (local) {
            boolean loopback = Set.of("127.0.0.1", "[::1]", "localhost").contains(host);
            boolean demo = host.equals("ingestion-service") && base.getPort() == 8081 && base.getScheme().equals("http");
            if ((!loopback && !demo) || !Set.of("", "/").contains(base.getRawPath())) {
                throw new IllegalArgumentException("Local collection requires a loopback or isolated demo intake URL");
            }
        }
        try {
            return URI.create(url.replaceAll("/+$", "") + "/api/v1/events/batch").toURL();
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid agent.ingestion.url");
        }
    }

    private HttpURLConnection connection(URL url) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) url.openConnection(Proxy.NO_PROXY);
        connection.setInstanceFollowRedirects(false);
        connection.setUseCaches(false);
        connection.setConnectTimeout(5_000);
        connection.setReadTimeout(20_000);
        if (!token.isEmpty()) {
            connection.setRequestProperty("X-Audit-Token", token);
        }
        if (binding.instance() != null) {
            connection.setRequestProperty("X-Audit-Instance", binding.instance());
            connection.setRequestProperty("X-Audit-Source", binding.source());
            connection.setRequestProperty("X-Audit-Customer", binding.customer());
        }
        return connection;
    }

    /** Obtain current approval before collection and before moving the checkpoint. */
    public boolean verifyEnrollment() {
        if (binding.instance() == null) {
            return true;
        }
        try {
            HttpURLConnection connection = connection(endpoint.toURI().resolve("../source/verify").toURL());
            try {
                int status = connection.getResponseCode();
                return status == 204 || retry(status, 0);
            } finally {
                connection.disconnect();
            }
        } catch (IOException | java.net.URISyntaxException | RuntimeException unavailable) {
            return retry(0, 0);
        }
    }

    /** The synthetic local source has no registry, so every start of it is the first. */
    @Override
    public Optional<Instant> confirmedThrough() {
        if (binding.instance() == null) {
            return Optional.empty();
        }
        try {
            HttpURLConnection connection = connection(coverageEndpoint());
            try {
                int status = connection.getResponseCode();
                if (status == 200) {
                    return through(connection);
                }
                retry(status, retryAfter(connection));
            } finally {
                connection.disconnect();
            }
        } catch (IOException | RuntimeException unreadable) {
            retry(0, 0);
        }
        throw new IllegalStateException("Cannot tell a first enrollment from a lost checkpoint");
    }

    /**
     * Repeating a claim after a lost answer is safe. The registry recognises it.
     *
     * @return whether the registry has all of them, and so whether the checkpoint may move
     */
    public boolean record(List<CoverageClaim> claims) {
        if (binding.instance() != null) {
            try {
                for (CoverageClaim claim : claims) {
                    if (!record(claim)) {
                        return false;
                    }
                }
            } catch (IOException | RuntimeException e) {
                return retry(0, 0);
            }
        }
        failures = 0;
        return true;
    }

    private boolean record(CoverageClaim claim) throws IOException {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("from", claim.from().toString());
        body.put("to", claim.to().toString());
        body.put("reason", claim.reason() == null ? null : claim.reason().name());
        HttpURLConnection connection = connection(coverageEndpoint());
        try {
            post(connection, AuditJson.mapper().writeValueAsBytes(body));
            int status = connection.getResponseCode();
            if (status != 200) {
                if (status == 400) {
                    log.error("Ingestion refused a coverage claim. Check the clock of the source database.");
                }
                return retry(status, retryAfter(connection));
            }
            // It never takes back what it has, so this covers the claim or is not an answer to it
            return through(connection).filter(at -> !at.isBefore(claim.to())).isPresent() || retry(status, 0);
        } finally {
            connection.disconnect();
        }
    }

    private URL coverageEndpoint() throws IOException {
        return new URL(endpoint, "../source/coverage");
    }

    private static Optional<Instant> through(HttpURLConnection connection) throws IOException {
        try (var in = connection.getInputStream()) {
            // Only an explicit null means that nothing was ever recorded
            JsonNode through = AuditJson.mapper().readTree(in.readNBytes(MAX_COVERAGE)).required("confirmedThrough");
            return through.isNull() ? Optional.empty() : Optional.of(Instant.parse(through.asString()));
        }
    }

    public boolean ready() {
        return !Instant.now().isBefore(retryAt);
    }

    /** @return when each permanently refused event happened, or empty when not everything is accounted for */
    public Optional<List<Instant>> publish(List<AuditEvent> events) {
        List<Map<String, Object>> refused = new ArrayList<>();
        return ready() && deliver(events, refused)
                ? Optional.of(refused.stream().map(event -> Instant.parse((String) event.get("occurredAt"))).toList())
                : Optional.empty();
    }

    private boolean deliver(List<AuditEvent> events, List<Map<String, Object>> refused) {
        try {
            for (int i = 0; i < events.size(); i += MAX_EVENTS) {
                var batch = events.subList(i, Math.min(i + MAX_EVENTS, events.size()))
                        .stream().map(IngestionPublisher::request).toList();
                if (!send(batch, refused)) {
                    return false;
                }
            }
        } catch (IOException | RuntimeException e) {
            // An exception may include anything the server reflected.
            return retry(0, 0);
        }
        try {
            quarantine.keep(refused);
        } catch (IOException e) {
            log.error("Cannot save refused events. Check quarantine space and owner-only permissions. Checkpoint held.");
            return retry(0, 60);
        }
        return true;
    }

    private static void post(HttpURLConnection connection, byte[] json) throws IOException {
        connection.setRequestMethod("POST");
        connection.setRequestProperty("Content-Type", "application/json");
        connection.setDoOutput(true);
        connection.setFixedLengthStreamingMode(json.length);
        try (var body = connection.getOutputStream()) {
            body.write(json);
        }
    }

    private static long retryAfter(HttpURLConnection connection) {
        long seconds = connection.getHeaderFieldLong("Retry-After", -1);
        if (seconds < 0) {
            long date = connection.getHeaderFieldDate("Retry-After", 0);
            seconds = Math.max(0, (date - System.currentTimeMillis() + 999) / 1000);
        }
        return seconds;
    }

    private boolean send(List<Map<String, Object>> batch, List<Map<String, Object>> refused) throws IOException {
        byte[] json = AuditJson.mapper().writeValueAsBytes(batch);
        HttpURLConnection connection = connection(endpoint);
        try {
            post(connection, json);
            int status = connection.getResponseCode();
            if (status == 200) {
                try (var in = connection.getInputStream()) {
                    byte[] answer = in.readNBytes(MAX_RECEIPT + 1);
                    if (answer.length <= MAX_RECEIPT && receipt(answer, batch, refused)) {
                        return true;
                    }
                    return retry(status, 0);
                }
            }
            if (status != 400 && status != 413) {
                return retry(status, retryAfter(connection));
            }
        } finally {
            connection.disconnect();
        }
        // 400/413 concern the entire body. Find the smallest offending
        // records without discarding any of their valid neighbours.
        if (batch.size() == 1) {
            refused.add(batch.get(0));
            return true;
        }
        int middle = batch.size() / 2;
        return send(batch.subList(0, middle), refused) && send(batch.subList(middle, batch.size()), refused);
    }

    private static boolean receipt(byte[] answer, List<Map<String, Object>> batch,
                                   List<Map<String, Object>> refused) {
        JsonNode receipt = AuditJson.mapper().readTree(answer);
        JsonNode rejected = receipt.path("rejected");
        JsonNode accepted = receipt.path("accepted");
        if (!rejected.isArray() || !accepted.isIntegralNumber() || !accepted.canConvertToInt()
                || rejected.size() > batch.size() || accepted.asInt() != batch.size() - rejected.size()) {
            return false;
        }
        Set<Integer> seen = new HashSet<>();
        for (JsonNode rejection : rejected) {
            JsonNode index = rejection.path("index");
            if (!index.isIntegralNumber() || !index.canConvertToInt()) {
                return false;
            }
            int i = index.asInt();
            if (i < 0 || i >= batch.size() || !seen.add(i)) {
                return false;
            }
            if (rejection.hasNonNull("eventId") && !batch.get(i).get("eventId").equals(rejection.get("eventId").asString())) {
                return false;
            }
            refused.add(batch.get(i));
        }
        return true;
    }

    private boolean retry(int status, long after) {
        boolean credentials = status == 401 || status == 403;
        long seconds = Math.max(credentials ? 300 : Math.min(300, 5L << Math.min(failures, 6)), after);
        retryAt = Instant.now().plusSeconds(Math.min(seconds, 86_400));
        if (++failures == 1 || failures % 10 == 0) {
            if (credentials) {
                log.error("Ingestion returned HTTP {}. Check the token and customer id. Checkpoint held.", status);
            } else {
                log.warn("Ingestion did not confirm delivery. Checkpoint held. Retrying in {} seconds.", seconds);
            }
        }
        return false;
    }

    /** Explicit wire fields. Never serialize rawLog, tags or enrichment results into a request or quarantine. */
    private static Map<String, Object> request(AuditEvent event) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("eventId", event.getEventId());
        body.put("customerId", event.getCustomerId());
        body.put("sourceId", event.getSourceId());
        body.put("userId", event.getUserId());
        body.put("ipAddress", event.getIpAddress());
        body.put("type", event.getType().name());
        body.put("resource", event.getResource());
        body.put("action", event.getAction());
        body.put("query", SqlRedactor.MYSQL.redact(event.getQuery()));
        body.put("occurredAt", event.getTimestamp().toString());
        return body;
    }
}

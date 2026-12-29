package com.auditflow.alerting.delivery;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import software.amazon.awssdk.regions.Region;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

/**
 * The channels there are. A rule names one by the name of its bean, so
 * another channel is another bean here.
 */
@Configuration
class NotifierConfig {

    private final JdbcTemplate jdbc;

    NotifierConfig(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Bean
    Notifier slack(@Value("${audit.alerting.slack.customer-webhooks}") String customerWebhooks,
                   Environment environment) {
        boolean localTest = Arrays.equals(environment.getActiveProfiles(), new String[]{"test"});
        return new SlackNotifier(new Destinations<>("audit.alerting.slack", customerWebhooks,
                address -> webhook(address, localTest),
                (customer, uri) -> approved(customer, "slack", uri.toString())));
    }

    @Bean
    Notifier email(@Value("${audit.alerting.email.customer-recipients}") String customerRecipients,
                   @Value("${audit.alerting.email.from}") String sender,
                   @Value("${audit.alerting.email.region}") String region) {
        Destinations<List<String>> destinations =
                new Destinations<>("audit.alerting.email", customerRecipients, NotifierConfig::addresses,
                        (customer, addresses) -> approved(customer, "email", String.join(";", addresses)));
        if (sender.isBlank()) {
            return (customerId, message) -> Outcome.NO_DESTINATION;
        }
        return new EmailNotifier(EmailNotifier.client().region(Region.of(region)).build(), sender, destinations);
    }

    @Bean
    URI consoleOrigin(@Value("${audit.console.base-url}") String value,
                      @Value("${audit.alerting.log-only:false}") boolean logOnly,
                      @Value("${audit.alerting.slack.customer-webhooks}") String webhooks,
                      @Value("${audit.alerting.email.customer-recipients}") String recipients,
                      @Value("${audit.alerting.email.from}") String sender,
                      Environment environment) {
        if (logOnly || (webhooks.isBlank() && (recipients.isBlank() || sender.isBlank()))) {
            return URI.create(""); // No delivery route. The dispatcher will not construct a link.
        }
        if (value.isBlank() && Arrays.equals(environment.getActiveProfiles(), new String[]{"test"})) {
            return URI.create("http://localhost:8080");
        }
        try {
            URI origin = new URI(value);
            String host = origin.getHost();
            if ("https".equalsIgnoreCase(origin.getScheme()) && host != null
                    && !host.matches("(?i)(.*\\.)?localhost\\.?|127(\\.[0-9]+)*|\\[::1\\]")
                    && origin.getUserInfo() == null && origin.getRawQuery() == null && origin.getRawFragment() == null
                    && (origin.getRawPath().isEmpty() || origin.getRawPath().equals("/"))
                    && origin.getPort() != 0 && origin.getPort() <= 65535 && !origin.getRawAuthority().endsWith(":")) {
                return origin;
            }
        } catch (URISyntaxException ignored) {
            // A malformed URL can contain credentials. Do not quote it.
        }
        throw new IllegalArgumentException("Delivery requires AUDIT_CONSOLE_URL to be a trusted HTTPS origin");
    }

    // Only the fingerprint crosses the database boundary. An unavailable primary throws
    // before I/O and the dispatcher uses its normal bounded retry policy.
    private boolean approved(String customer, String channel, String destination) {
        try {
            String fingerprint = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(destination.getBytes(StandardCharsets.UTF_8)));
            return Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT exists (SELECT 1 FROM alert_destination_approvals
                        WHERE customer_id = ? AND channel = ? AND destination_sha256 = ?)
                    WHERE NOT pg_is_in_recovery() AND current_setting('transaction_read_only') = 'off'
                    """, Boolean.class, customer, channel, fingerprint));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /** Whoever can read the request can post to the channel, so it does not travel in the clear. */
    private static URI webhook(String address, boolean localTest) {
        try {
            URI webhook = new URI(address);
            boolean loopback = localTest && "127.0.0.1".equals(webhook.getHost()) && "http".equals(webhook.getScheme());
            if (webhook.getHost() != null && webhook.getUserInfo() == null && webhook.getFragment() == null
                    && ("https".equals(webhook.getScheme()) || loopback)) {
                return webhook;
            }
        } catch (URISyntaxException e) {
            // falls through: its message quotes the address
        }
        throw new IllegalArgumentException("not an https:// address");
    }

    /** The order of addresses is part of the approved destination. */
    private static List<String> addresses(String list) {
        List<String> addresses = Arrays.stream(list.split("[;,]")).map(String::trim).filter(a -> !a.isEmpty()).toList();
        if (addresses.isEmpty() || !addresses.stream().allMatch(address -> address.matches("[^@\\s]+@[^@\\s]+"))) {
            throw new IllegalArgumentException("not a list of e-mail addresses");
        }
        return addresses;
    }
}

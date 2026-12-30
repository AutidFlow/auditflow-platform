package com.auditflow.alerting.delivery;

import com.auditflow.alerting.testing.FakeServer;
import com.auditflow.alerting.testing.FakeServer.Answer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** The real SES client, talking to a server that answers as Amazon's does. */
class EmailNotifierTest {

    private static final AlertMessage MESSAGE = AlertMessageTest.message("Failed login", "LOGIN_FAILURE");

    static final Answer ACCEPTED = Answer.of(200, """
            <SendEmailResponse xmlns="http://ses.amazonaws.com/doc/2010-12-01/">
              <SendEmailResult><MessageId>m-1</MessageId></SendEmailResult>
            </SendEmailResponse>""");

    private final FakeServer amazon = new FakeServer().answer("/", ACCEPTED);
    private final Notifier email = notifier(amazon, "acme=soc@acme.example;ciso@acme.example");

    @AfterEach
    void close() {
        amazon.close();
    }

    static Notifier notifier(FakeServer amazon, String byCustomer) {
        return new EmailNotifier(EmailNotifier.client()
                .region(Region.US_EAST_1)
                .endpointOverride(URI.create(amazon.url("")))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
                .build(),
                "alerts@auditflow.example",
                new Destinations<>("email", byCustomer, list -> List.of(list.split(";")), (customer, to) -> true));
    }

    private static Answer error(int status, String code) {
        return Answer.of(status, """
                <ErrorResponse xmlns="http://ses.amazonaws.com/doc/2010-12-01/"><Error><Type>Sender</Type>
                <Code>%s</Code><Message>Address soc@acme.example is not verified</Message></Error></ErrorResponse>"""
                .formatted(code));
    }

    /** The form SES gets its requests in. */
    private Map<String, String> sent() {
        return Arrays.stream(amazon.requests().get(amazon.requests().size() - 1).body().split("&"))
                .map(field -> field.split("=", 2))
                .collect(Collectors.toMap(field -> field[0], field -> URLDecoder.decode(field[1], StandardCharsets.UTF_8)));
    }

    @Test
    void itMailsTheCustomersOwnAddresses() {
        assertThat(email.send("acme", MESSAGE)).isEqualTo(Outcome.SENT);

        assertThat(sent())
                .containsEntry("Action", "SendEmail")
                .containsEntry("Source", "alerts@auditflow.example")
                .containsEntry("Destination.ToAddresses.member.1", "soc@acme.example")
                .containsEntry("Destination.ToAddresses.member.2", "ciso@acme.example")
                .doesNotContainKey("Destination.ToAddresses.member.3")
                .containsEntry("Message.Subject.Data", "[AuditFlow] Failed login (HIGH risk)")
                .containsEntry("Message.Subject.Charset", "UTF-8")
                .doesNotContainKey("Message.Body.Html.Data")
                .containsEntry("Message.Body.Text.Data", """
                        [AuditFlow] Failed login (HIGH risk)

                        Customer: acme
                        Event: AUTH_EVENT LOGIN_FAILURE
                        When: 2026-07-01 10:15:30 UTC

                        https://console.example/alerts/0f8fad5b-d9cb-369f-a165-70867728950e
                        """);
    }

    @Test
    void aCustomerWithoutAddressesHasNoRecipient() {
        assertThat(email.send("globex", MESSAGE)).isEqualTo(Outcome.NO_DESTINATION);
        assertThat(amazon.requests()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "<https://evil.example|click>", "https://evil.example/login", "www.evil.example", "evil.example/reset",
            "me@evil.example", "x\r\nBcc: victim@evil.example\r\n\r\nhttps://evil.example"})
    void theOnlyLinkIsOursAndEverythingStaysOnItsLine(String hostile) {
        email.send("acme", AlertMessageTest.message(hostile, hostile));

        String body = sent().get("Message.Body.Text.Data");
        assertThat(sent().get("Message.Subject.Data")).startsWith("[AuditFlow] ").endsWith("(HIGH risk)")
                .doesNotContain("\r", "\n", "://", "evil.example");
        assertThat(body.lines()).hasSize(7);
        assertThat(body.lines().filter(line -> line.contains("://")))
                .containsExactly("https://console.example/alerts/0f8fad5b-d9cb-369f-a165-70867728950e");
        assertThat(body).doesNotContain("evil.example").contains("evil[.]example");
    }

    @Test
    void anOrdinaryNameIsLeftAsItIs() {
        email.send("acme", AlertMessageTest.message("Node 1.2: e.g. 10.0.0.1, at 10:15", "LOGIN_FAILURE"));

        assertThat(sent()).containsEntry("Message.Subject.Data", "[AuditFlow] Node 1.2: e.g. 10.0.0.1, at 10:15 (HIGH risk)");
    }

    @ParameterizedTest
    @CsvSource({
            "400,MessageRejected,REFUSED", "400,InvalidParameterValue,REFUSED",
            "400,Throttling,RETRY", "403,AccessDenied,RETRY", "500,InternalFailure,RETRY", "503,ServiceUnavailable,RETRY"})
    void theErrorSaysWhetherTryingAgainMakesSense(int status, String code, Outcome.Result result) {
        amazon.answer("/", error(status, code));

        Outcome outcome = email.send("acme", MESSAGE);

        assertThat(outcome.result()).isEqualTo(result);
        assertThat(outcome.reason()).isEqualTo("HTTP " + status);
        // when to try again is not the SDK's decision
        assertThat(amazon.requests()).hasSize(1);
    }

    @Test
    void aRedirectIsNotFollowed() {
        amazon.answer("/", Answer.of(307).with("Location", amazon.url("/elsewhere")));

        assertThat(email.send("acme", MESSAGE).result()).isNotEqualTo(Outcome.Result.SENT);
        assertThat(amazon.bodies("/elsewhere")).isEmpty();
    }

    @Test
    void anAmazonThatDoesNotAnswerIsNotWaitedFor() {
        amazon.answer("/", ACCEPTED.after(Duration.ofSeconds(8)));
        Instant start = Instant.now();

        assertThat(email.send("acme", MESSAGE)).isEqualTo(Outcome.noAnswer("ApiCallTimeoutException"));
        assertThat(Duration.between(start, Instant.now())).isBetween(Duration.ofSeconds(4), Duration.ofSeconds(7));
    }
}

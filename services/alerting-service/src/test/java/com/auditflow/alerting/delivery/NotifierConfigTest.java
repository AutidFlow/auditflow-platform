package com.auditflow.alerting.delivery;

import com.auditflow.alerting.testing.FakeServer;
import com.auditflow.alerting.testing.TestDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What the environment variables come to, read through the real application.yml and application-aws.yml. */
@Testcontainers(disabledWithoutDocker = true)
class NotifierConfigTest {

    private static final AlertMessage MESSAGE = AlertMessageTest.message("Failed login", "LOGIN_FAILURE");

    private final FakeServer server = new FakeServer().answer("/", EmailNotifierTest.ACCEPTED);
    private final ApplicationContextRunner local = new ApplicationContextRunner()
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withBean(JdbcTemplate.class, TestDatabase::sender)
            .withUserConfiguration(NotifierConfig.class);
    private final ApplicationContextRunner aws = local
            .withPropertyValues("spring.profiles.active=aws", "AUDIT_METRICS_NAMESPACE=AuditFlow/test");

    @BeforeEach
    void empty() {
        TestDatabase.empty();
    }

    @AfterEach
    void close() {
        server.close();
    }

    private static Outcome send(ApplicationContext context, String channel, String customerId) {
        return context.getBean(channel, Notifier.class).send(customerId, MESSAGE);
    }

    private static List<Throwable> causes(Throwable failure) {
        return Stream.iterate(failure, Objects::nonNull, Throwable::getCause).toList();
    }

    @Test
    void nothingIsConfiguredUnlessSomebodyDoes() {
        local.run(context -> {
            assertThat(send(context, "slack", "acme")).isEqualTo(Outcome.NO_DESTINATION);
            assertThat(send(context, "email", "acme")).isEqualTo(Outcome.NO_DESTINATION);
        });
    }

    @Test
    void requireExactApprovalForEachWebhookAndIgnoreLegacyFallback() {
        local.withPropertyValues("spring.profiles.active=test", "ALERT_SLACK_WEBHOOKS=acme=" + server.url("/acme"),
                "ALERT_SLACK_WEBHOOK_URL=" + server.url("/operator")).run(context -> {
            TestDatabase.approve("globex", "slack", server.url("/acme"));
            TestDatabase.approve("acme", "slack", server.url("/operator"));
            assertThat(send(context, "slack", "acme")).isEqualTo(Outcome.NO_DESTINATION);
            TestDatabase.approve("acme", "slack", server.url("/acme"));
            assertThat(send(context, "slack", "acme")).isEqualTo(Outcome.SENT);
            assertThat(send(context, "slack", "globex")).isEqualTo(Outcome.NO_DESTINATION);
        });

        assertThat(server.requests()).extracting(FakeServer.Request::path).containsExactly("/acme");
    }

    @Test
    void aReadOnlyApprovalSessionIsUnavailableEvenWithAnExactApproval() {
        TestDatabase.approve("acme", "slack", server.url("/acme"));
        local.withPropertyValues("spring.profiles.active=test", "ALERT_SLACK_WEBHOOKS=acme=" + server.url("/acme"))
                .run(context -> {
                    new TransactionTemplate(TestDatabase.senderTransactions()).executeWithoutResult(status -> {
                        TestDatabase.sender().execute("SET TRANSACTION READ ONLY");
                        assertThatThrownBy(() -> send(context, "slack", "acme"))
                                .isInstanceOf(DataAccessException.class);
                        assertThat(server.requests()).isEmpty();
                    });
                    assertThat(send(context, "slack", "acme")).isEqualTo(Outcome.SENT);
                    assertThat(server.requests()).hasSize(1);
                });
    }

    @Test
    void theSenderCannotAuthorizeItsOwnRouteOrSendWithoutTheApprovalStore() {
        TestDatabase.approve("acme", "slack", server.url("/acme"));
        assertThatThrownBy(() -> TestDatabase.sender().update("DELETE FROM alert_destination_approvals"))
                .isInstanceOf(DataAccessException.class);
        local.withPropertyValues("spring.profiles.active=test", "ALERT_SLACK_WEBHOOKS=acme=" + server.url("/acme"))
                .run(context -> {
                    TestDatabase.jdbc().execute("ALTER TABLE alert_destination_approvals RENAME TO approvals_offline");
                    try {
                        assertThatThrownBy(() -> send(context, "slack", "acme")).isInstanceOf(DataAccessException.class);
                        assertThat(server.requests()).isEmpty();
                    } finally {
                        TestDatabase.jdbc().execute("ALTER TABLE approvals_offline RENAME TO alert_destination_approvals");
                    }
                    assertThat(send(context, "slack", "acme")).isEqualTo(Outcome.SENT);
                    assertThat(server.requests()).hasSize(1);
                });
    }

    @Test
    void requireApprovalOfTheEntireRecipientListAndIgnoreLegacyFallback() {
        local.withPropertyValues("AUDIT_CONSOLE_URL=https://console.example", "ALERT_EMAIL_FROM=alerts@auditflow.example",
                        "ALERT_EMAILS=acme=a@acme.example;b@acme.example", "ALERT_EMAIL_TO=ops@operator.example, more@operator.example")
                .withSystemProperties("aws.endpointUrlSes=" + server.url(""),
                        "aws.accessKeyId=test", "aws.secretAccessKey=test")
                .run(context -> {
                    TestDatabase.approve("acme", "email", "a@acme.example");
                    assertThat(send(context, "email", "acme")).isEqualTo(Outcome.NO_DESTINATION);
                    TestDatabase.approve("acme", "email", "a@acme.example;b@acme.example");
                    assertThat(send(context, "email", "acme")).isEqualTo(Outcome.SENT);
                    assertThat(send(context, "email", "globex")).isEqualTo(Outcome.NO_DESTINATION);
                });

        assertThat(server.requests()).hasSize(1);
        assertThat(server.requests().get(0).body())
                .contains("member.1=a%40acme.example", "member.2=b%40acme.example").doesNotContain("operator.example");
    }

    @Test
    void enabledProductionDeliveryRequiresAnExplicitHttpsConsoleOrigin() {
        var enabled = aws.withPropertyValues("ALERT_SLACK_WEBHOOKS=acme=https://hooks.example/SECRET");
        enabled.run(context -> assertThat(context).hasFailed());
        for (String invalid : List.of("http://console.example", "https://localhost:8080",
                "https://user@console.example", "https://console.example/settings",
                "https://console.example?secret", "https://console.example#fragment", "https://console.example:99999")) {
            enabled.withPropertyValues("AUDIT_CONSOLE_URL=" + invalid)
                    .run(context -> assertThat(context).hasFailed());
        }
        aws.withPropertyValues("ALERT_EMAIL_FROM=alerts@auditflow.example", "ALERT_EMAILS=acme=a@acme.example")
                .run(context -> assertThat(context).hasFailed());
        enabled.withPropertyValues("AUDIT_CONSOLE_URL=https://console.example/")
                .run(context -> assertThat(context).hasNotFailed());
        enabled.withPropertyValues("audit.alerting.log-only=true")
                .run(context -> assertThat(context).hasNotFailed());
        assertThat(server.requests()).isEmpty();
    }

    @Test
    void onlyTheIsolatedLoopbackFixtureCanUseHttp() {
        String inTheClear = "ALERT_SLACK_WEBHOOKS=acme=http://hooks.example/SECRET";
        local.withPropertyValues(inTheClear).run(context -> assertThat(context).hasFailed());
        local.withPropertyValues("spring.profiles.active=test", inTheClear)
                .run(context -> assertThat(context).hasFailed());
        local.withPropertyValues("spring.profiles.active=test,aws", "AUDIT_METRICS_NAMESPACE=AuditFlow/test",
                        "ALERT_SLACK_WEBHOOKS=acme=" + server.url("/acme"))
                .run(context -> assertThat(context).hasFailed());
        aws.withPropertyValues("AUDIT_CONSOLE_URL=https://console.example",
                        "ALERT_SLACK_WEBHOOKS=acme=https://hooks.example/SECRET")
                .run(context -> assertThat(context).hasNotFailed());

        aws.withPropertyValues("AUDIT_CONSOLE_URL=https://console.example", inTheClear)
                .run(context -> assertThat(causes(context.getStartupFailure()))
                        .anySatisfy(cause -> assertThat(cause)
                                .hasMessage("audit.alerting.slack, entry 1 (acme): not an https:// address"))
                        .allSatisfy(cause -> assertThat(cause.toString()).doesNotContain("SECRET")));
        for (String unusable : List.of("hooks.example/SECRET", "https:///SECRET", "file:///SECRET", "https://ho oks/SECRET")) {
            local.withPropertyValues("AUDIT_CONSOLE_URL=https://console.example", "ALERT_SLACK_WEBHOOKS=acme=" + unusable)
                    .run(context -> assertThat(causes(context.getStartupFailure()))
                            .anySatisfy(cause -> assertThat(cause)
                                    .hasMessage("audit.alerting.slack, entry 1 (acme): not an https:// address"))
                            .allSatisfy(cause -> assertThat(cause.toString()).doesNotContain("SECRET")));
        }
    }

    @Test
    void anAddressThatIsNoneStopsTheStart() {
        for (String unusable : List.of("acme=nobody", "acme=;", "acme=a@b@c", "acme=a b@acme.example")) {
            local.withPropertyValues("ALERT_EMAILS=" + unusable)
                    .run(context -> assertThat(causes(context.getStartupFailure())).anySatisfy(cause -> assertThat(cause)
                            .hasMessage("audit.alerting.email, entry 1 (acme): not a list of e-mail addresses")));
        }
    }

    @Test
    void diagnosticsAreOffByDefault() {
        local.run(context -> assertThat(context.getEnvironment().getProperty("audit.alerting.log-only")).isEqualTo("false"));
        aws.run(context -> assertThat(context.getEnvironment().getProperty("audit.alerting.log-only")).isEqualTo("false"));
    }
}

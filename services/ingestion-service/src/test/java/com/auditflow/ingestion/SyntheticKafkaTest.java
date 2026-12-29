package com.auditflow.ingestion;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringApplication;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers(disabledWithoutDocker = true)
class SyntheticKafkaTest {

    @Container
    static final KafkaContainer ORDINARY = new KafkaContainer("apache/kafka:3.7.1");

    @ParameterizedTest
    @ValueSource(strings = {"--audit.ingestion.allow-open=true", "--audit.ingestion.tokens=acme=tok-a"})
    void refusesAnOrdinaryLocalBrokerBeforeCreatingTheTopic(String intake) throws Exception {
        String bootstrap = ORDINARY.getBootstrapServers();
        expectRefusal(bootstrap, intake, "--audit.ingestion.topic=audit-events",
                "Local intake requires the synthetic Kafka cluster");
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            assertThat(admin.listTopics().names().get(10, TimeUnit.SECONDS)).isEmpty();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "localhost:1, --audit.ingestion.topic=elsewhere",
            "'localhost:1,localhost:2', --audit.kafka.msk-iam=false",
            "localhost:1, --audit.kafka.msk-iam=true",
            "kafka:9092, --audit.kafka.msk-iam=false",
            "kafka.invalid:19092, --audit.kafka.msk-iam=false"
    })
    void refusesIncompatibleSettingsBeforeConnecting(String bootstrap, String option) {
        expectRefusal(bootstrap, "--audit.ingestion.allow-open=true", option, "Invalid synthetic Kafka destination");
    }

    private static void expectRefusal(String bootstrap, String intake, String option, String reason) {
        assertThatThrownBy(() -> {
            try (var app = SpringApplication.run(IngestionServiceApplication.class,
                    "--server.port=0", "--spring.profiles.active=local", intake, option,
                    "--spring.datasource.url=", "--spring.datasource.username=", "--spring.datasource.password=",
                    "--spring.main.lazy-initialization=true", "--logging.level.org.springframework.boot.SpringApplication=off",
                    "--spring.kafka.bootstrap-servers=" + bootstrap)) {
                // Close even an unexpectedly successful launch.
            }
        }).rootCause().hasMessageContaining(reason);
    }
}

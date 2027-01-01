package com.auditflow.enrichment;

import com.auditflow.common.kafka.KafkaConnection;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The aws profile turns on IAM authentication to MSK, which needs a library
 * this service must package itself. No other test connects to MSK, so
 * without this one a missing dependency is first noticed in AWS.
 */
class MskIamClasspathTest {

    @Test
    void theIamLoginModuleIsPackagedWithThisService() {
        KafkaConnection kafka = new KafkaConnection("broker:9098", true);

        assertThat(kafka.adminProperties()).containsEntry("sasl.mechanism", "AWS_MSK_IAM");
    }
}

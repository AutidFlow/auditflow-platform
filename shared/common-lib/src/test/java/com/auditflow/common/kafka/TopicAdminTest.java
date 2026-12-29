package com.auditflow.common.kafka;

import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The services' own tests ask a broker. Each of theirs gives topics an ID. */
class TopicAdminTest {

    @Test
    void withoutAnIdEverythingThatNeedsOneWaits() {
        Uuid id = Uuid.randomUuid();
        assertThat(TopicAdmin.id(topic(id))).isEqualTo(id.toString());
        assertThatThrownBy(() -> TopicAdmin.id(topic(Uuid.ZERO_UUID))).matches(KafkaRetries::mustHold);
    }

    private static TopicDescription topic(Uuid id) {
        return new TopicDescription("audit-events", false, List.of(), Set.of(), id);
    }
}

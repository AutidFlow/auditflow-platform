package com.auditflow.common.kafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.CancellationException;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaRetriesTest {

    @ParameterizedTest
    @ValueSource(strings = {"08006", "25006", "28000", "40P01", "53300", "55P03", "57P01", "58030"})
    void aDatabaseThatIsAwayIsNoRecordsFault(String state) {
        assertThat(KafkaRetries.mustHold(new IllegalStateException("not stored",
                new DataAccessResourceFailureException("wrapped", new SQLException("x", state))))).isTrue();
    }

    /** 54000: an indexed value was too large. One customer could stop everybody with it. */
    @ParameterizedTest
    @ValueSource(strings = {"22021", "23514", "54000", "42P01", "P0001"})
    void aRefusedValueIs(String state) {
        assertThat(KafkaRetries.mustHold(new DataIntegrityViolationException("refused", new SQLException("x", state)))).isFalse();
    }

    @Test
    void aPoolWithoutConnectionsAndAMissedDeadlineAreOutagesToo() {
        assertThat(KafkaRetries.mustHold(new IllegalStateException(new SQLTransientConnectionException("timed out")))).isTrue();
        assertThat(KafkaRetries.mustHold(new IllegalStateException(new CancellationException()))).isTrue();
        assertThat(KafkaRetries.mustHold(new KafkaRetries.Held("position"))).isTrue();
        assertThat(KafkaRetries.mustHold(new IllegalStateException("no receipt", new SQLException("no state")))).isFalse();
    }
}

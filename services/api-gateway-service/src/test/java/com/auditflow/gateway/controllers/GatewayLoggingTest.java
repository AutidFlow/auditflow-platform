package com.auditflow.gateway.controllers;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.dao.RecoverableDataAccessException;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class GatewayLoggingTest {

    @Test
    void databaseExceptionsCannotPublishRowsToServiceLogs(CapturedOutput output) {
        GatewayErrors errors = new GatewayErrors();
        String driverMessage = "bad parameter 'private@example.com'\nDETAIL: rejected confidential-row";
        errors.tooSlow(new QueryTimeoutException(driverMessage));
        errors.unusableValue(new DataIntegrityViolationException(driverMessage));
        errors.noDatabase(new DataAccessResourceFailureException(driverMessage));
        errors.databaseError(new RecoverableDataAccessException(driverMessage));

        assertThat(output.getAll()).contains("statement timed out", "database operation failed")
                .doesNotContain("private@example.com", "confidential-row");
    }
}

package com.auditflow.common.schema;

import com.auditflow.common.schema.RuntimeGuard.Workload;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** Three copies of intake and two of each other service, with a PostgreSQL server that nobody has configured. */
class ConnectionBudgetTest {

    /** max_connections and superuser_reserved_connections as PostgreSQL sets them. */
    private static final int ACCEPTED = 100 - 3;

    @Test
    void everythingTogetherFitsIntoAServerWithItsDefaultLimit() {
        assertThat(3 * 10 + 2 * 10 + 2 * 10 + 2 * 10).as("the services").isEqualTo(90);
        for (Workload service : Workload.values()) {
            assertThat(ConnectionBudget.needed(service, 10)).as("with the schema job and operators").isEqualTo(97).isLessThanOrEqualTo(ACCEPTED);
            assertThat(ConnectionBudget.needed(service, 11)).as("one more for each copy").isGreaterThan(ACCEPTED);
        }
    }

    /** A pool without a limit of its own would get the default of a library. */
    @ParameterizedTest
    @CsvSource({"GATEWAY,api-gateway-service", "ENRICHMENT,enrichment-service", "ALERTING,alerting-service"})
    void theSettingsOfEachServiceAreWhatIsAddedUp(Workload workload, String service) throws Exception {
        String settings = Files.readString(Path.of("../../services", service, "src/main/resources/application.yml"));
        assertThat(settings).containsOnlyOnce("maximum-pool-size: ${AUDIT_DATABASE_POOL:" + workload.connections + "}");
    }
}

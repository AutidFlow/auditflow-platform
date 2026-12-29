package com.auditflow.agent.collector;

import com.auditflow.agent.SourceBinding;
import com.auditflow.common.model.AuditEvent;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A server that restarts counts its sessions from the start again, also those of the collector. */
@Testcontainers(disabledWithoutDocker = true)
class MySqlRestartIntegrationTest {

    private static final int LOGINS = 20;

    @Container
    private final MySQLContainer mysql = new MySQLContainer("mysql:9")
            .withDatabaseName("shop").withUsername("test").withPassword("test")
            .withConfigurationOverride("mysql-conf");

    @TempDir
    Path directory;

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void theRowsOfAnEarlierSessionWithTheNumberOfTheCollectorAreNotItsOwn(int offset) throws Exception {
        String instance;
        try (var root = connection("root", "test")) {
            JdbcTemplate db = new JdbcTemplate(root);
            db.execute("CREATE USER agent IDENTIFIED BY 'read-only'");
            db.execute("GRANT SELECT ON mysql.general_log TO agent");
            instance = db.queryForObject("SELECT @@global.server_uuid", String.class);
        }
        try (var reader = connection("agent", "read-only")) {
            drain(reader, instance);
        }
        long before = nextSession();
        for (int i = 0; i < LOGINS; i++) {
            assertThatThrownBy(() -> DriverManager.getConnection(url(), "agent", "wrong")).isInstanceOf(SQLException.class);
            DriverManager.getConnection(url().replace("/mysql", "/shop"), "test", "test").close();
        }

        mysql.getDockerClient().restartContainerCmd(mysql.getContainerId()).exec();

        waitUntilItIsBack();
        // Up to the number of a refused login in one run of this, and of an accepted one in the other
        while (nextSession() < before + LOGINS + offset) {
            Thread.onSpinWait();
        }
        try (var reader = connection("agent", "read-only")) {
            assertThat(new JdbcTemplate(reader).queryForObject("SELECT CONNECTION_ID()", Long.class))
                    .as("a number that one of the logins had").isBetween(before + 1, before + 2 * LOGINS);
            List<AuditEvent> events = drain(reader, instance);
            assertThat(logins(events, "agent")).hasSize(LOGINS).containsOnly("LOGIN_FAILURE");
            assertThat(logins(events, "test")).hasSize(LOGINS).containsOnly("LOGIN_SUCCESS");
            assertThat(drain(reader, instance)).isEmpty();
        }
    }

    private static List<String> logins(List<AuditEvent> events, String user) {
        return events.stream().filter(event -> user.equals(event.getUserId())).map(AuditEvent::getAction)
                .filter(action -> action.startsWith("LOGIN_")).toList();
    }

    private List<AuditEvent> drain(SingleConnectionDataSource reader, String instance) {
        var collector = new MySqlGeneralLogCollector(reader, new SourceBinding("shop", "orders", instance), "shop-mysql",
                500, directory.resolve("agent.checkpoint").toString(), Duration.ZERO, Optional::empty);
        List<AuditEvent> events = new ArrayList<>();
        do {
            events.addAll(collector.collect());
            collector.commit();
        } while (collector.isBehind());
        return events;
    }

    /** Docker gives a restarted container another port. */
    private String url() {
        return mysql.getJdbcUrl().replace(":" + mysql.getMappedPort(MySQLContainer.MYSQL_PORT) + "/shop", ":" + port() + "/mysql");
    }

    private String port() {
        return mysql.getCurrentContainerInfo().getNetworkSettings().getPorts().getBindings().entrySet().stream()
                .filter(port -> port.getKey().getPort() == MySQLContainer.MYSQL_PORT && port.getValue() != null)
                .findFirst().orElseThrow().getValue()[0].getHostPortSpec();
    }

    private SingleConnectionDataSource connection(String user, String password) {
        return new SingleConnectionDataSource(url(), user, password, true);
    }

    private long nextSession() {
        try (var root = connection("root", "test")) {
            return new JdbcTemplate(root).queryForObject("SELECT CONNECTION_ID()", Long.class);
        }
    }

    private void waitUntilItIsBack() throws InterruptedException {
        for (int i = 0; ; i++) {
            try {
                nextSession();
                return;
            } catch (RuntimeException notYet) {
                if (i == 60) {
                    throw notYet;
                }
                Thread.sleep(500);
            }
        }
    }
}

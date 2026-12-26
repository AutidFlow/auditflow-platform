package com.auditflow.agent;

import com.auditflow.common.json.AuditJson;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Exercise the distributed artifact with only the privileges available at a customer site. */
@Testcontainers(disabledWithoutDocker = true)
class PackagedJarIT {

    @Container
    static final MySQLContainer MYSQL = new MySQLContainer("mysql:9")
            .withDatabaseName("shop").withUsername("test").withPassword("test")
            .withConfigurationOverride("mysql-conf");

    private static Path packagedJar() throws Exception {
        try (var files = Files.list(Path.of("target"))) {
            return files.filter(file -> file.toString().endsWith(".jar")).findFirst().orElseThrow().toAbsolutePath();
        }
    }

    @Test
    void localModeOnlyReadsAndPublishesFromTheMarkedFixture(@TempDir Path dir) throws Exception {
        checkLocalSource(MYSQL, false, dir);
        try (var marked = new MySQLContainer("mysql:9")
                .withDatabaseName("shop").withUsername("test").withPassword("test")
                .withConfigurationOverride("mysql-conf")) {
            marked.start();
            checkLocalSource(marked, true, dir);
        }
    }

    private static void checkLocalSource(MySQLContainer source, boolean marked, Path dir) throws Exception {
        String url = source.getJdbcUrl().replace("/shop", "/mysql");
        var db = new JdbcTemplate(new DriverManagerDataSource(url, "root", "test"));
        db.execute("CREATE USER fixture_reader IDENTIFIED BY 'local-test-password'");
        db.execute("GRANT SELECT ON mysql.general_log TO fixture_reader");
        db.execute("CREATE DATABASE auditflow_fixture");
        db.execute("CREATE TABLE auditflow_fixture.synthetic_source (customer_id VARCHAR(64), mysql_instance CHAR(36))");
        db.execute("GRANT SELECT ON auditflow_fixture.synthetic_source TO fixture_reader");
        if (marked) {
            db.execute("INSERT INTO auditflow_fixture.synthetic_source VALUES ('acme', @@global.server_uuid)");
        }
        db.execute("SELECT 'private-value' AS fixture_probe");
        var received = new CopyOnWriteArrayList<String>();
        HttpServer server = receiver(HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0), received);
        server.start();
        try {
            var agent = agent(dir, packagedJar(), url, "fixture_reader", server);
            agent.environment().put("SPRING_PROFILES_ACTIVE", "local");
            agent.environment().put("AGENT_STARTUP_LOOKBACK", "PT5M");
            Process process = agent.start();
            try {
                if (marked) {
                    await().atMost(Duration.ofSeconds(35)).until(() -> Files.exists(dir.resolve("checkpoint"))
                            && received.stream().anyMatch(body -> body.contains("fixture_probe")));
                    assertThat(Files.readString(dir.resolve("checkpoint"))).contains("acme", "synthetic",
                            db.queryForObject("SELECT @@global.server_uuid", String.class));
                    assertThat(String.join("", received)).contains("\"customerId\":\"acme\"", "\"sourceId\":\"synthetic\"",
                            "SELECT ? AS fixture_probe").doesNotContain("private-value");
                } else {
                    // Observe two failed polls on the server before checking for prohibited reads.
                    await().atMost(Duration.ofSeconds(35)).until(() -> db.queryForObject("""
                            SELECT count(*) FROM mysql.general_log WHERE user_host LIKE 'fixture_reader[%'
                              AND CONVERT(argument USING utf8mb4) LIKE '%auditflow_fixture.synthetic_source%'
                            """, Integer.class) >= 2);
                    assertThat(db.queryForObject("""
                            SELECT count(*) FROM mysql.general_log WHERE user_host LIKE 'fixture_reader[%'
                              AND CONVERT(argument USING utf8mb4) LIKE '%FROM mysql.general_log%'
                            """, Integer.class)).isZero();
                    assertThat(received).isEmpty();
                    assertThat(dir.resolve("checkpoint")).doesNotExist();
                }
                assertThat(process.isAlive()).isTrue();
            } finally {
                stop(process);
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void shipsRedactedEventsWithoutInstallingAnythingInTheSourceDatabase(@TempDir Path dir) throws Exception {
        Path jar = packagedJar();
        try (var archive = new JarFile(jar.toFile())) {
            List<String> entries = archive.stream().map(entry -> entry.getName()).toList();
            assertThat(entries).noneMatch(name -> name.contains("flyway-"));
            assertThat(entries).anyMatch(name -> name.contains("mysql-connector-j"));
        }

        String url = MYSQL.getJdbcUrl().replace("/shop", "/mysql");
        var db = new JdbcTemplate(new DriverManagerDataSource(url, "root", "test"));
        db.execute("CREATE USER collector IDENTIFIED BY 'local-test-password'");
        db.execute("GRANT SELECT ON mysql.general_log TO collector");
        List<String> tables = tables(db);
        var received = new CopyOnWriteArrayList<String>();
        HttpServer server = receiver(secureReceiver(dir), received);
        String instance = db.queryForObject("SELECT @@global.server_uuid", String.class);
        String token = "af1_" + "1".repeat(64);
        var approved = new java.util.concurrent.atomic.AtomicBoolean(false);
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        server.createContext("/api/v1/source/verify", exchange -> {
            try (exchange) {
                checks.incrementAndGet();
                var headers = exchange.getRequestHeaders();
                boolean valid = instance.equals(headers.getFirst("X-Audit-Instance"))
                        && "shop".equals(headers.getFirst("X-Audit-Source"))
                        && "acme".equals(headers.getFirst("X-Audit-Customer"))
                        && token.equals(headers.getFirst("X-Audit-Token"));
                exchange.sendResponseHeaders(approved.get() && valid ? 204 : 503, -1);
            }
        });
        var claims = new CopyOnWriteArrayList<String>();
        server.createContext("/api/v1/source/coverage", exchange -> {
            try (exchange) {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String through = "null";
                if (exchange.getRequestMethod().equals("POST")) {
                    claims.add(body);
                    through = AuditJson.mapper().readTree(body).get("to").toString();
                }
                byte[] answer = ("{\"confirmedThrough\":" + through + "}").getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, answer.length);
                exchange.getResponseBody().write(answer);
            }
        });
        server.start();
        Path logs = dir.resolve("agent.log");
        ProcessBuilder agent = agent(dir, jar, url, "collector", server);
        agent.command().addAll(1, List.of("-Djavax.net.ssl.trustStore=" + dir.resolve("trust.p12"),
                "-Djavax.net.ssl.trustStorePassword=fixture"));
        agent.environment().put("AGENT_SOURCE_ID", "shop");
        agent.environment().put("AGENT_MYSQL_INSTANCE", instance);
        agent.environment().put("AGENT_INGESTION_TOKEN", token);
        Process process = agent.start();
        try {
            await().atMost(Duration.ofSeconds(35)).until(() -> !process.isAlive() || checks.get() > 0);
            assertThat(received).isEmpty();
            assertThat(dir.resolve("checkpoint")).doesNotExist();
            approved.set(true);
            await().atMost(Duration.ofSeconds(35)).until(() -> !process.isAlive() || Files.exists(dir.resolve("checkpoint")));
            assertThat(process.isAlive()).isTrue();
            assertThat(claims.get(0)).contains("FIRST_ENROLLMENT");
            db.execute("SELECT 'private-value' AS customer_marker");
            await().atMost(Duration.ofSeconds(15)).until(() -> received.stream().anyMatch(body -> body.contains("customer_marker")));
            assertThat(received).allSatisfy(body -> assertThat(body).doesNotContain("private-value", "local-test-password"));
            assertThat(tables(db)).isEqualTo(tables);
            assertThat(Files.readString(logs)).doesNotContain("private-value", token, "local-test-password");
            assertThat(Files.readString(dir.resolve("checkpoint"))).contains(instance, "shop").doesNotContain(token);
        } finally {
            stop(process);
            server.stop(0);
        }
    }

    /** Trust only this test's temporary loopback certificate in the child JVM. */
    static HttpsServer secureReceiver(Path dir) throws Exception {
        char[] password = "fixture".toCharArray();
        Path keys = dir.resolve("server.p12");
        Process keytool = new ProcessBuilder("keytool", "-genkeypair", "-alias", "receiver", "-keyalg", "RSA",
                "-storetype", "PKCS12", "-keystore", keys.toString(), "-storepass", "fixture",
                "-dname", "CN=localhost", "-ext", "SAN=ip:127.0.0.1", "-validity", "1").start();
        assertThat(keytool.waitFor(20, TimeUnit.SECONDS)).isTrue();
        assertThat(keytool.exitValue()).isZero();
        var serverKeys = KeyStore.getInstance(keys.toFile(), password);
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, password);
        trust.setCertificateEntry("receiver", serverKeys.getCertificate("receiver"));
        try (var output = Files.newOutputStream(dir.resolve("trust.p12"))) {
            trust.store(output, password);
        }
        var managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        managers.init(serverKeys, password);
        var context = SSLContext.getInstance("TLS");
        context.init(managers.getKeyManagers(), null, null);
        var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(context));
        return server;
    }

    private static HttpServer receiver(HttpServer server, List<String> received) {
        server.createContext("/api/v1/events/batch", exchange -> {
            try (exchange) {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                received.add(body);
                int count = AuditJson.mapper().readTree(body).size();
                byte[] answer = ("{\"accepted\":" + count + ",\"rejected\":[]}").getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, answer.length);
                exchange.getResponseBody().write(answer);
            }
        });
        return server;
    }

    private static ProcessBuilder agent(Path dir, Path jar, String url, String reader, HttpServer server) {
        ProcessBuilder agent = new ProcessBuilder("java", "-Xmx128m", "-jar", jar.toString(), "--agent.poll-ms=250")
                .directory(dir.toFile()).redirectErrorStream(true).redirectOutput(dir.resolve("agent.log").toFile());
        agent.environment().put("AGENT_DB_URL", url);
        agent.environment().put("AGENT_DB_USERNAME", reader);
        agent.environment().put("AGENT_DB_PASSWORD", "local-test-password");
        String protocol = server instanceof HttpsServer ? "https" : "http";
        agent.environment().put("AGENT_INGESTION_URL", protocol + "://127.0.0.1:" + server.getAddress().getPort());
        agent.environment().put("AGENT_CUSTOMER_ID", "acme");
        agent.environment().put("AGENT_CHECKPOINT_FILE", dir.resolve("checkpoint").toString());
        return agent;
    }

    private static void stop(Process process) throws InterruptedException {
        process.destroy();
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
            process.destroyForcibly();
        }
    }

    private static List<String> tables(JdbcTemplate db) {
        return db.queryForList("""
                SELECT concat(s.schema_name, '.', coalesce(t.table_name, ''))
                FROM information_schema.schemata s LEFT JOIN information_schema.tables t
                  ON s.schema_name = t.table_schema
                ORDER BY 1
                """, String.class);
    }
}

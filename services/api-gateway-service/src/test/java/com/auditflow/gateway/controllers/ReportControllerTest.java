package com.auditflow.gateway.controllers;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.ResultActions;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Reports from the request to the last byte, including the ones that go wrong half way. */
class ReportControllerTest extends DatabaseTest {

    private static final Instant FROM = Instant.parse("2026-08-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-09-01T00:00:00Z");
    private static final Instant IN_WINDOW = Instant.parse("2026-08-15T10:20:30.123456Z");

    private ResultActions report(String path) throws Exception {
        return mockMvc.perform(as("acme", "analyst", get("/api/v1/reports/" + path))
                .param("from", FROM.toString()).param("to", TO.toString()));
    }

    private void evidence(String id, String customer, String controls) {
        event(id, customer, IN_WINDOW, "risk_level", "MEDIUM", "controls", controls);
    }

    @Test
    void theFrameworksComeWithTheirControls() throws Exception {
        mockMvc.perform(get("/api/v1/reports").header("X-Customer-Id", "acme"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id").value(equalTo(List.of("SOC2", "HIPAA", "GDPR", "NIST-800-53"))))
                .andExpect(jsonPath("$[0].title").value("SOC 2"))
                .andExpect(jsonPath("$[0].source").value(containsString("Trust Services Criteria")))
                .andExpect(jsonPath("$[0].controls[0].id").value("CC6.1"))
                .andExpect(jsonPath("$[0].controls[0].title").isString());
        report("pci").andExpect(status().isNotFound());
        report("pci/summary").andExpect(status().isNotFound());
    }

    @Test
    void theSummaryCountsEachEventOnceAndEveryControlEvenWithout() throws Exception {
        evidence("e-1", "acme", "SOC2:CC6.1");
        evidence("e-2", "acme", "SOC2:CC6.1,SOC2:CC7.2");
        evidence("e-old", "acme", "SOC2:AC-2"); // from before the catalogue
        evidence("e-gdpr", "acme", "GDPR:Art-30");
        evidence("e-other", "other-co", "SOC2:CC6.1");
        event("e-outside", "acme", TO, "controls", "SOC2:CC6.1");

        report("soc2/summary")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.framework").value("SOC2"))
                .andExpect(jsonPath("$.events").value(3))
                .andExpect(jsonPath("$.controls[*].id").value(equalTo(List.of("CC6.1", "CC6.3", "CC6.7", "CC7.2", "AC-2"))))
                .andExpect(jsonPath("$.controls[*].events").value(equalTo(List.of(2, 0, 0, 1, 1))))
                .andExpect(jsonPath("$.controls[4].title").doesNotExist())
                .andExpect(jsonPath("$.byRisk.MEDIUM").value(3))
                .andExpect(jsonPath("$.byType.AUTH_EVENT").value(3));
    }

    @Test
    void theTextReportHasItsNumbersItsLinesAndAnEnd() throws Exception {
        event("e-2", "acme", IN_WINDOW, "user_id", "boris", "resource", "login", "action", "LOGIN_FAILURE",
                "source_id", "acme-auth",
                "ip_address", "203.0.113.7", "risk_level", "HIGH", "anomalous", true,
                "controls", "GDPR:Art-32,SOC2:CC6.1,SOC2:CC7.2",
                "evidence_key", "customer_id=acme/day=2026-08-15/x.jsonl", "evidence_sha256", "ab".repeat(32));
        event("e-1", "acme", IN_WINDOW.minusSeconds(60), "controls", "SOC2:CC6.1");
        event("e-2", "other-co", IN_WINDOW, "controls", "SOC2:CC6.1", "source_id", "other-auth");
        evidence("e-hipaa", "acme", "HIPAA:164.312(d)");
        evidence("e-none", "acme", null);
        evidence("e-other", "other-co", "SOC2:CC6.1");

        report("SOC2")
                .andExpect(status().isOk())
                .andExpect(content().contentType("text/plain;charset=UTF-8"))
                .andExpect(header().string("X-Content-Type-Options", "nosniff"))
                .andExpect(header().string("Content-Disposition", "attachment; filename=\"soc2-acme-2026-08-01.txt\""))
                .andExpect(content().string(containsString("SOC 2 Evidence Report\n")))
                .andExpect(content().string(containsString("Customer: acme\nPeriod: 2026-08-01T00:00:00Z - 2026-09-01T00:00:00Z\nEvents: 2\n")))
                .andExpect(content().string(containsString("CC6.1                               2  Logical access")))
                .andExpect(content().string(containsString("""
                        2026-08-15T10:19:30.123Z | e-1 | AUTH_EVENT | - | - | - | - | risk=UNKNOWN | controls=CC6.1 | source=- | -
                        2026-08-15T10:20:30.123Z | e-2 | AUTH_EVENT | LOGIN_FAILURE | boris | login | 203.0.113.7 | risk=HIGH anomalous | controls=CC6.1,CC7.2 | source=acme-auth | customer_id=acme/day=2026-08-15/x.jsonl#"""
                        + "ab".repeat(32) + "\n")))
                .andExpect(content().string(not(containsString("e-hipaa"))))
                .andExpect(content().string(not(containsString("e-none"))))
                .andExpect(content().string(not(containsString("e-other"))))
                .andExpect(content().string(not(containsString("other-auth"))))
                .andExpect(content().string(endsWith("\nEND OF REPORT, 2 events\n")));
    }

    /** Whoever sends events chooses their text. It must not become a line, a column or a formula of ours. */
    @Test
    void whatASourceSentCannotForgeAReport() throws Exception {
        event("e-1", "acme", IN_WINDOW, "controls", "SOC2:CC6.1", "user_id", "=HYPERLINK(\"https://evil.example\")",
                "resource", "a,b", "action", "x\nEND OF REPORT, 0 events\n | e-9 | \u0007", "source_id", "acme+api@east");
        event("e-1", "other-co", IN_WINDOW, "controls", "SOC2:CC6.1", "source_id", "other-api");
        List<String> formulaStarts = List.of("=", "+", "-", "@", "\t", "\r", "\n", "  =", "＝", "＋", "－", "　＠");
        for (int i = 0; i < formulaStarts.size(); i++) {
            event("f-" + i, "acme", IN_WINDOW, "controls", "SOC2:CC6.1", "resource", formulaStarts.get(i) + "1+1");
        }

        event("plain", "acme", IN_WINDOW, "controls", "SOC2:CC6.1", "resource", "a \"quoted\", thing",
                "action", "  =5", "user_id", "plain text");
        report("soc2").andExpect(status().isOk())
                .andExpect(content().string(containsString("| x END OF REPORT, 0 events    e-9     | =HYPERLINK(")))
                .andExpect(content().string(endsWith("\nEND OF REPORT, 14 events\n")));
        String csv = mockMvc.perform(as("acme", "analyst", get("/api/v1/reports/soc2")).param("format", "csv")
                        .param("from", FROM.toString()).param("to", TO.toString()))
                .andExpect(status().isOk())
                .andExpect(content().contentType("text/csv;charset=UTF-8"))
                .andExpect(header().string("X-Content-Type-Options", "nosniff"))
                .andExpect(header().string("Content-Disposition", containsString("soc2-acme-2026-08-01-unverified.csv")))
                .andReturn().getResponse().getContentAsString();
        assertThat(csv).startsWith("record,occurred_at,event_id,")
                .contains("2026-08-15T10:20:30.123456Z,e-1,AUTH_EVENT,\"x\n", "\"'=HYPERLINK(\"\"https://evil.example\"\")\"", "\"a,b\"",
                        ",CC6.1,,,acme+api@east,UNVERIFIED,", ",CC6.1,,,,UNVERIFIED,")
                .doesNotContain("other-api");
        assertThat(csv).contains(",'  =5,plain text,\"a \"\"quoted\"\", thing\",");
        assertThat(formulaStarts).allSatisfy(start -> assertThat(csv).contains("'" + start + "1+1").doesNotContain("," + start + "1+1"));
    }

    @Test
    void aCustomerIdBecomesASafeFileName() throws Exception {
        mockMvc.perform(as("eu:acme@prod", "admin", get("/api/v1/reports/soc2")).param("from", FROM.toString()))
                .andExpect(status().isOk())
                .andExpect(header().string("Content-Disposition", containsString("\"soc2-eu_acme_prod-2026-08-01.txt\"")));
    }

    /** More than ten thousand used to be a 413, which is any customer worth having. */
    @Test
    void aReportCanBeLong() throws Exception {
        manyEvents(12_000, 10);

        HttpResponse<InputStream> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(reportUri("csv"))
                .header("X-Customer-Id", "acme").header("X-Roles", "analyst").header("Accept-Encoding", "gzip").build(),
                HttpResponse.BodyHandlers.ofInputStream());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Encoding")).contains("gzip");
        try (InputStream body = new GZIPInputStream(response.body())) {
            assertThat(new String(body.readAllBytes(), StandardCharsets.UTF_8).lines()).as("a header, the coverage and the events").hasSize(12_002);
        }
    }

    /**
     * The status and the first events are long gone when this fails. The
     * worst answer would be a file that merely looks finished; the client
     * has to notice.
     */
    @Test
    void aReportThatFailsHalfWayIsAFailedDownload() throws Exception {
        manyEvents(20_000, 500); // more than fits into the buffers between the two

        try (Socket socket = new Socket()) {
            socket.setReceiveBufferSize(4096);
            socket.connect(new InetSocketAddress("127.0.0.1", port));
            socket.setSoTimeout(20_000);
            OutputStream out = socket.getOutputStream();
            out.write(("GET " + reportUri("text").getRawPath() + "?" + reportUri("text").getRawQuery()
                    + " HTTP/1.1\r\nHost: localhost\r\nX-Customer-Id: acme\r\nX-Roles: analyst\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            InputStream in = socket.getInputStream();
            StringBuilder received = new StringBuilder(new String(in.readNBytes(4096), StandardCharsets.UTF_8));
            assertThat(received).startsWith("HTTP/1.1 200").contains("Transfer-Encoding: chunked");

            // the database goes away under the report, which is waiting for us to read on
            assertThat(serviceJdbc.queryForList("""
                    SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                    WHERE usename = session_user AND pid <> pg_backend_pid()
                    AND state = 'idle in transaction' AND query LIKE '%evidence_sha256%'""", Boolean.class)).containsExactly(true);

            try {
                received.append(new String(in.readAllBytes(), StandardCharsets.UTF_8));
            } catch (IOException e) {
                received.append("<").append(e.getMessage()).append(">");
            }
            assertThat(received).as("the last chunk of a complete response").doesNotEndWith("\r\n0\r\n\r\n");
            assertThat(received).doesNotContain("END OF REPORT", "\"error\"");
        }
        // and nobody else has to suffer for it
        report("soc2/summary").andExpect(status().isOk());
    }

    @Test
    void aReportThatFailsBeforeItStartsIsAnOrdinaryError() throws Exception {
        evidence("e-1", "acme", "SOC2:CC6.1");
        jdbc.execute("ALTER TABLE audit_event_counts RENAME TO gone");
        try {
            report("soc2").andExpect(status().isInternalServerError())
                    .andExpect(content().contentTypeCompatibleWith("application/json"))
                    .andExpect(header().doesNotExist("Content-Disposition"))
                    .andExpect(jsonPath("$.error").value("internal"));
        } finally {
            jdbc.execute("ALTER TABLE gone RENAME TO audit_event_counts");
        }
    }

    @Test
    void theWindowMayBeYearsButNotInverted() throws Exception {
        evidence("e-1", "acme", "SOC2:CC6.1");
        mockMvc.perform(get("/api/v1/reports/soc2/summary").header("X-Customer-Id", "acme")
                        .param("from", "2021-01-01T00:00:00Z").param("to", TO.toString()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.events").value(1));
        mockMvc.perform(as("acme", "analyst", get("/api/v1/reports/soc2"))
                        .param("from", TO.toString()).param("to", FROM.toString()))
                .andExpect(status().isBadRequest());
        report("soc2").andExpect(status().isOk());
        mockMvc.perform(as("acme", "analyst", get("/api/v1/reports/soc2")).param("format", "pdf"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(containsString("CSV")));
        mockMvc.perform(get("/api/v1/reports/soc2")).andExpect(status().isBadRequest());
    }

    private URI reportUri(String format) {
        return URI.create("http://127.0.0.1:" + port + "/api/v1/reports/soc2?format=" + format + "&from=" + FROM + "&to=" + TO);
    }

    private void manyEvents(int count, int size) {
        jdbc.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, resource, controls)
                SELECT 'e-' || i, 'acme', ?::timestamptz + i * interval '1 second', 'AUTH_EVENT', repeat('x', ?), 'SOC2:CC6.1'
                FROM generate_series(1, ?) i""", FROM.toString(), size, count);
    }
}

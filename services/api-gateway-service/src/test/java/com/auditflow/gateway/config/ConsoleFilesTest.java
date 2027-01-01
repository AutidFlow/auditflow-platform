package com.auditflow.gateway.config;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/** What a browser is told about the console's files, over a real connection. */
class ConsoleFilesTest extends DatabaseTest {

    private HttpResponse<byte[]> get(String path, String... headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path));
        if (headers.length > 0) {
            request.headers(headers);
        }
        return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static String header(HttpResponse<?> response, String name) {
        return String.join("; ", response.headers().allValues(name));
    }

    @Test
    void theBundleIsKeptForGoodAndThePageIsCheckedEveryTime() throws Exception {
        HttpResponse<byte[]> bundle = get("/assets/app-1a2b3c4d.js");
        assertThat(bundle.statusCode()).isEqualTo(200);
        assertThat(header(bundle, "Cache-Control")).isEqualTo("max-age=31536000, public, immutable");
        assertThat(header(bundle, "Content-Type")).startsWith("text/javascript");

        for (String page : new String[]{"/", "/index.html", "/alerts/al-1", "/access-log"}) {
            HttpResponse<byte[]> shell = get(page);
            assertThat(shell.statusCode()).as(page).isEqualTo(200);
            assertThat(new String(shell.body(), StandardCharsets.UTF_8)).contains("test shell");
            assertThat(header(shell, "Cache-Control")).as(page).isEqualTo("no-cache");
            assertThat(get(page, "If-None-Match", header(shell, "ETag")).statusCode()).as(page).isEqualTo(304);
            assertThat(get(page, "If-None-Match", "W/\"the previous release\"").statusCode()).as(page).isEqualTo(200);
            // Every file in the image has the same date, in every release. So a date must not decide.
            assertThat(header(shell, "Last-Modified")).as(page).isEmpty();
            assertThat(get(page, "If-Modified-Since", "Fri, 01 Jan 2100 00:00:00 GMT").statusCode()).as(page).isEqualTo(200);
        }
        // a file of the previous release: not the page with a 200, which a browser would try to run
        assertThat(get("/assets/app-00000000.js").statusCode()).isEqualTo(404);
    }

    @Test
    void nothingOfTheApiIsKept() throws Exception {
        for (String path : new String[]{"/api/v1/me", "/api/v1/alerts", "/api/v1/reports/soc2"}) {
            HttpResponse<byte[]> response = get(path, "X-Customer-Id", "acme", "X-Roles", "analyst");
            assertThat(response.statusCode()).as(path).isEqualTo(200);
            assertThat(header(response, "Cache-Control")).as(path).contains("no-store");
        }
    }

    @Test
    void whatIsWorthCompressingIs() throws Exception {
        HttpResponse<byte[]> plain = get("/assets/app-1a2b3c4d.js");
        HttpResponse<byte[]> packed = get("/assets/app-1a2b3c4d.js", "Accept-Encoding", "gzip");
        assertThat(header(packed, "Content-Encoding")).isEqualTo("gzip");
        assertThat(packed.body().length).isLessThan(plain.body().length / 5);
        assertThat(header(get("/index.html", "Accept-Encoding", "gzip"), "Content-Encoding")).as("too small").isEmpty();
    }

    @Test
    void aPageOfOursKeepsToItself() throws Exception {
        for (String path : new String[]{"/alerts", "/assets/app-1a2b3c4d.js", "/api/v1/nothing", "/config.json"}) {
            HttpResponse<byte[]> response = get(path);
            assertThat(header(response, "Content-Security-Policy")).as(path)
                    .contains("default-src 'none'", "script-src 'self'", "frame-ancestors 'none'").doesNotContain("unsafe-");
            assertThat(header(response, "X-Content-Type-Options")).as(path).isEqualTo("nosniff");
            assertThat(header(response, "X-Frame-Options")).as(path).isEqualTo("DENY");
            assertThat(header(response, "Referrer-Policy")).as(path).isEqualTo("no-referrer");
            assertThat(header(response, "Permissions-Policy")).as(path).contains("camera=()", "geolocation=()");
            assertThat(header(response, "Cross-Origin-Opener-Policy")).as(path).isEqualTo("same-origin");
            assertThat(header(response, "Cross-Origin-Resource-Policy")).as(path).isEqualTo("same-origin");
            assertThat(header(response, "Strict-Transport-Security")).as("this is local development").isEmpty();
            assertThat(header(response, "Server")).as(path).isEmpty();
        }
    }
}

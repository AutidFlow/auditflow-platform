package com.auditflow.ingestion.security;

import com.auditflow.ingestion.intake.Source;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServlet;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;

/** What this service's own settings files make of the filters, without starting the rest of it. */
class SecurityConfigTest {

    private final ApplicationContextRunner service = new ApplicationContextRunner()
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withUserConfiguration(SecurityConfig.class);

    @Test
    void defaultAndMisspelledProfilesRequireAnEnrollmentRegistry() {
        for (String profile : new String[]{"", "aws", "locla"}) {
            service.withPropertyValues("spring.profiles.active=" + profile).run(context ->
                    assertThat(context).getFailure().rootCause().hasMessageContaining("SPRING_DATASOURCE_URL"));
            service.withPropertyValues("spring.profiles.active=" + profile, "audit.ingestion.tokens=acme=tok-a")
                    .run(context -> assertThat(context).hasFailed());
        }
    }

    @Test
    void productionRefusesAnOpenModeOverrideEvenWhenTokensExist() {
        for (String tokens : new String[]{"", "acme=tok-a"}) {
            service.withPropertyValues("spring.profiles.active=aws", "audit.ingestion.allow-open=true",
                    "audit.ingestion.tokens=" + tokens).run(context ->
                    assertThat(context).getFailure().rootCause()
                            .hasMessageContaining("audit.ingestion.allow-open=true"));
        }
    }

    @Test
    void explicitLocalModeCanUseSyntheticTokens() {
        service.withPropertyValues("spring.profiles.active=local", "AUDIT_INGESTION_TOKENS=acme=tok-a").run(context -> {
            assertThat(post(context, null).getStatus()).isEqualTo(401);
            assertThat(post(context, "tok-a").getStatus()).isEqualTo(200);
        });
    }

    @Test
    void openingIntakeTakesBothAnExplicitLocalProfileAndAnExplicitOptIn() {
        for (String profile : new String[]{"", "aws", "local,aws", "local,guest", "guest", "lcoal"}) {
            service.withPropertyValues("spring.profiles.active=" + profile, "audit.ingestion.allow-open=true")
                    .run(context -> assertThat(context).hasFailed());
        }
        service.withPropertyValues("spring.profiles.active=local").run(context -> assertThat(context).hasFailed());
        service.withPropertyValues("spring.profiles.active=local", "audit.ingestion.allow-open=true",
                "spring.datasource.username=runtime").run(context -> assertThat(context).hasFailed());
        service.withPropertyValues("spring.profiles.active=local", "audit.ingestion.allow-open=true")
                .run(context -> assertThat(post(context, null).getStatus()).isEqualTo(200));
    }

    /**
     * That the limit is bound at all matters as much as where it stands.
     * With a wrong prefix nothing fails: it silently runs on its defaults.
     */
    @Test
    void guessingTokensIsLimitedToo() {
        service.withPropertyValues("spring.profiles.active=local", "audit.ingestion.tokens=acme=tok-a",
                "audit.ingestion.rate-limit.burst=2",
                "audit.ingestion.rate-limit.requests-per-second=0.001").run(context -> {
            assertThat(post(context, "guess-1").getStatus()).isEqualTo(401);
            assertThat(post(context, "guess-2").getStatus()).isEqualTo(401);

            MockHttpServletResponse limited = post(context, "guess-3");
            assertThat(limited.getStatus()).isEqualTo(429);
            assertThat(limited.getHeader("Retry-After")).isNotNull();
            assertThat(limited.getContentAsString()).startsWith("{\"error\":\"rate_limited\",\"message\":");
        });
    }

    /** One request through both filters in the order they are registered; 200 means it got past them. */
    private static MockHttpServletResponse post(AssertableApplicationContext context, String token) throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events");
        if (token != null) {
            request.addHeader(IngestTokenFilter.TOKEN_HEADER, token);
        }
        MockHttpServletResponse response = new MockHttpServletResponse();
        Filter[] filters = context.getBeanProvider(FilterRegistrationBean.class).orderedStream()
                .map(FilterRegistrationBean::getFilter).toArray(Filter[]::new);
        new MockFilterChain(new HttpServlet() {
            @Override
            public void service(jakarta.servlet.ServletRequest passed, jakarta.servlet.ServletResponse answer) {
                assertThat(passed.getAttribute(IngestTokenFilter.SOURCE_ATTRIBUTE)).isInstanceOf(Source.class);
            }
        }, filters).doFilter(request, response);
        return response;
    }
}

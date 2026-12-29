package com.auditflow.ingestion.security;

import com.auditflow.common.health.PolledHealth;
import com.auditflow.common.ratelimit.RateLimitFilter;
import com.auditflow.common.ratelimit.RateLimitSettings;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;

/**
 * What a request passes before any controller sees it, in this order: the
 * request limit of its address, then its token. The limit is first so that
 * guessing tokens is limited too. Both are about the API only: elsewhere no
 * token is looked up.
 */
@Configuration
@EnableConfigurationProperties(SecurityConfig.RateLimitProperties.class)
public class SecurityConfig {

    /**
     * Requests per source address on {@code /api/**}. Generous, because
     * sources are few and busy: the point is not to ration normal traffic
     * but to stop one that is broken or hostile from keeping the service
     * busy for everybody. The limit on events, per tenant, is in
     * {@link com.auditflow.ingestion.intake.EventIntake}.
     *
     * <p>{@code clientIpHeader} is empty and stays empty here: nothing
     * proxies to ingestion, so the socket address is the source.
     */
    @ConfigurationProperties("audit.ingestion.rate-limit")
    public record RateLimitProperties(
            boolean enabled,
            double requestsPerSecond,
            long burst,
            int maxTrackedSources,
            String clientIpHeader) {

        public RateLimitProperties {
            requestsPerSecond = requestsPerSecond > 0 ? requestsPerSecond : 200;
            burst = burst > 0 ? burst : 500;
            maxTrackedSources = maxTrackedSources > 0 ? maxTrackedSources : 1_000;
            clientIpHeader = clientIpHeader == null ? "" : clientIpHeader;
        }
    }

    @Bean
    FilterRegistrationBean<RateLimitFilter> rateLimitFilter(RateLimitProperties limits) {
        FilterRegistrationBean<RateLimitFilter> registration = new FilterRegistrationBean<>(
                new RateLimitFilter(new RateLimitSettings(limits.enabled(), limits.requestsPerSecond(), limits.burst(),
                        limits.maxTrackedSources(), limits.clientIpHeader())));
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
        return registration;
    }

    public static boolean localOnly(Environment environment) {
        String[] profiles = environment.getActiveProfiles();
        if (profiles.length == 1 && "local".equals(profiles[0])) return true;
        if (environment.matchesProfiles("local", "guest")) {
            throw new IllegalStateException("Incompatible profiles for ingestion");
        }
        return false;
    }

    @Bean
    SourceAuthority sourceAuthority(
            @Value("${audit.ingestion.tokens:}") String tokens,
            @Value("${audit.ingestion.allow-open:false}") boolean allowOpen,
            @Value("${spring.datasource.url:}") String url,
            @Value("${spring.datasource.username:}") String username,
            @Value("${spring.datasource.password:}") String password,
            Environment environment) {
        if (localOnly(environment)) {
            if (!url.isBlank() || !username.isBlank() || !password.isBlank()) {
                throw new IllegalStateException("Local synthetic mode cannot use an enrollment database");
            }
            return TenantTokens.parse(tokens, allowOpen);
        }
        if (allowOpen || !tokens.isBlank()) {
            throw new IllegalStateException("Static tokens and audit.ingestion.allow-open=true require only the local profile");
        }
        return new EnrollmentRegistry(url, username, password);
    }

    @Bean
    PolledHealth enrollmentHealthIndicator(SourceAuthority authority) {
        return new PolledHealth(() -> {
            try {
                authority.checkAvailable();
                return Health.up().build();
            } catch (java.sql.SQLException unavailable) {
                return Health.down().build();
            }
        });
    }

    @Bean
    FilterRegistrationBean<IngestTokenFilter> ingestTokenFilter(SourceAuthority authority) {
        FilterRegistrationBean<IngestTokenFilter> registration =
                new FilterRegistrationBean<>(new IngestTokenFilter(authority));
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 20);
        return registration;
    }
}

package com.auditflow.gateway.security;

import com.auditflow.common.web.RequestPaths;
import com.auditflow.gateway.security.RateLimitConfig.GatewayRateLimitProperties;
import com.nimbusds.jose.jwk.source.JWKSource;
import com.nimbusds.jose.jwk.source.JWKSourceBuilder;
import com.nimbusds.jose.proc.SecurityContext;
import com.nimbusds.jose.util.DefaultResourceRetriever;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.annotation.web.configurers.AuthorizeHttpRequestsConfigurer;
import org.springframework.security.config.annotation.web.configurers.HeadersConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.web.BearerTokenResolver;
import org.springframework.security.oauth2.server.resource.web.DefaultBearerTokenResolver;
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationFilter;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.security.web.header.writers.CrossOriginOpenerPolicyHeaderWriter.CrossOriginOpenerPolicy;
import org.springframework.security.web.header.writers.CrossOriginResourcePolicyHeaderWriter.CrossOriginResourcePolicy;
import org.springframework.security.web.header.writers.ReferrerPolicyHeaderWriter.ReferrerPolicy;
import org.springframework.security.web.util.matcher.AnyRequestMatcher;
import org.springframework.security.web.util.matcher.RequestMatcher;

import java.net.MalformedURLException;
import java.net.URL;
import java.time.Duration;
import java.util.Arrays;

/**
 * Stateless security for the gateway. The isolated guest profile replaces
 * development headers with a fixed demo identity behind a password gate.
 * Session cookies and CSRF are off in both: the API is called with a
 * bearer token (or, locally, a header), never a browser form.
 *
 * <p>The health probe has a chain of its own, {@link #probeChain}. All others
 * share one authorization table, {@link #authorize}, in this order:
 * <ul>
 *   <li>the rest of the actuator is closed;</li>
 *   <li>{@code /api/v1/operator/**} needs the operator role, then
 *       {@code /api/**} needs an identity in enforced and guest modes
 *       (local development controllers answer 400 without a customer);</li>
 *   <li>only then the console's files and its client-side routes, as open
 *       GETs - the HTML and JavaScript hold no data, every number on a page
 *       comes from {@code /api/**} with a token;</li>
 *   <li>everything else is denied.</li>
 * </ul>
 * The API rules come first on purpose: the console rule is a permit, and a
 * permit that were consulted before the API rules would have to agree with
 * them exactly on what "the API" is. {@link SpaRoutes} decides that on the
 * decoded path, the same path MVC dispatches on, so an encoded prefix
 * cannot slip between the two.
 */
@Configuration
@EnableWebSecurity
@EnableMethodSecurity
@EnableConfigurationProperties({AuthProperties.class, GatewayRateLimitProperties.class})
public class SecurityConfig {

    private static final Logger log = LoggerFactory.getLogger(SecurityConfig.class);

    SecurityConfig(Environment environment) {
        // An invalid value must not silently skip both conditional filter chains.
        String mode = environment.getProperty("audit.auth.enabled", "true");
        if (!mode.equalsIgnoreCase("true") && !mode.equalsIgnoreCase("false")) {
            throw new IllegalStateException("audit.auth.enabled must be true or false");
        }
        if (mode.equalsIgnoreCase("false") && !onlyProfile(environment, "local")
                && !onlyProfile(environment, "guest")) {
            throw new IllegalStateException("Disabling gateway authentication requires only the local or guest profile");
        }
        if (mode.equalsIgnoreCase("true") && environment.matchesProfiles("guest")) {
            throw new IllegalStateException("the synthetic guest profile cannot use Cognito");
        }
    }

    private static boolean onlyProfile(Environment environment, String profile) {
        return Arrays.equals(environment.getActiveProfiles(), new String[] {profile});
    }

    /** Files the Vite build emits and the OIDC callback route, all public. */
    static final String[] CONSOLE_FILES = {"/", "/index.html", "/theme.js", "/favicon.svg", "/config.json", "/assets/**", "/callback"};

    /** A client-side route ({@code /alerts}, {@code /rules/42}): decided on the decoded path. */
    static final RequestMatcher SPA_ROUTE = request ->
            HttpMethod.GET.matches(request.getMethod()) && SpaRoutes.isPage(request);

    static void authorize(AuthorizeHttpRequestsConfigurer<HttpSecurity>.AuthorizationManagerRequestMatcherRegistry auth,
                          boolean requireIdentity) {
        auth.requestMatchers("/actuator/**").denyAll()
                .requestMatchers("/api/v1/operator/**").hasRole(Roles.OPERATOR);
        if (requireIdentity) {
            auth.requestMatchers("/api/**").authenticated();
        } else {
            auth.requestMatchers("/api/**").permitAll();
        }
        auth.requestMatchers(HttpMethod.GET, CONSOLE_FILES).permitAll()
                .requestMatchers(SPA_ROUTE).permitAll()
                .anyRequest().denyAll();
    }

    /**
     * The internal ALB probes health and has no token. Only that path is
     * open; show-details=never keeps the body a bare {"status":"UP"}. (At the
     * edge, the infra repo routes /actuator/** through the JWT authorizer, so
     * even health is never anonymous from the internet.)
     *
     * <p>A probe is answered whatever else goes on. So a token that comes with
     * it is not looked at, which could take the database or the signing keys,
     * and its thread is no client's. {@link com.auditflow.common.health.PolledHealth} keeps it short.
     */
    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE)
    SecurityFilterChain probeChain(HttpSecurity http, AuthProperties props) throws Exception {
        return shared(http, props)
                .securityMatcher("/actuator/health", "/actuator/health/**")
                .authorizeHttpRequests(auth -> auth.anyRequest().permitAll())
                .build();
    }

    /**
     * No sessions, so nothing for CSRF to protect, and headers that keep a
     * page of the console to itself: only our own script runs
     * ({@link ConsoleCsp}), nobody frames it or shares a window with it, it
     * asks for no device, and the address of a page, which may hold a search
     * or an event id, is not passed on to other sites.
     */
    private static HttpSecurity shared(HttpSecurity http, AuthProperties props) throws Exception {
        return http
                .csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .headers(headers -> headers
                        .contentSecurityPolicy(csp -> csp.policyDirectives(ConsoleCsp.policy(props)))
                        .referrerPolicy(referrer -> referrer.policy(ReferrerPolicy.NO_REFERRER))
                        .permissionsPolicyHeader(permissions -> permissions.policy(
                                "camera=(), geolocation=(), microphone=(), payment=(), usb=()"))
                        .crossOriginOpenerPolicy(opener -> opener.policy(CrossOriginOpenerPolicy.SAME_ORIGIN))
                        .crossOriginResourcePolicy(resource -> resource.policy(CrossOriginResourcePolicy.SAME_ORIGIN)));
    }

    /**
     * Tells browsers never to try plain HTTP again. Sent on every response:
     * TLS ends at the edge, so this service never sees a secure request, and
     * Spring's default of answering only those would mean never.
     */
    private static void alwaysHttps(HeadersConfigurer<HttpSecurity> headers) {
        headers.httpStrictTransportSecurity(hsts -> hsts.requestMatcher(AnyRequestMatcher.INSTANCE)
                .includeSubDomains(false).maxAgeInSeconds(Duration.ofDays(365).toSeconds()));
    }

    @Configuration
    @ConditionalOnProperty(name = "audit.auth.enabled", havingValue = "true", matchIfMissing = true)
    static class Enforced {

        @Bean
        JwtDecoder cognitoJwtDecoder(AuthProperties props, Environment environment) throws MalformedURLException {
            props.requireComplete(onlyProfile(environment, "test"));
            // Keys are fetched from the pool's JWKS endpoint on first use and
            // cached; an unknown kid triggers one refresh (key rotation).
            // While one request does that, others with an unknown kid wait. If nothing answers, it all takes five
            // seconds at most, so the request limit keeps one address from holding every thread.
            JWKSource<SecurityContext> keys = JWKSourceBuilder.<SecurityContext>create(new URL(props.resolvedJwkSetUri()),
                            new DefaultResourceRetriever(1_000, 2_000, JWKSourceBuilder.DEFAULT_HTTP_SIZE_LIMIT))
                    .cache(JWKSourceBuilder.DEFAULT_CACHE_TIME_TO_LIVE, 2_000)
                    .refreshAheadCache(false).rateLimited(false).build();
            NimbusJwtDecoder decoder = NimbusJwtDecoder.withJwkSource(keys).build();
            decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                    JwtValidators.createDefaultWithIssuer(props.issuerUri()),
                    new CognitoTokenValidator(props.clientId())));
            return decoder;
        }

        @Bean
        SecurityFilterChain enforcedChain(HttpSecurity http, AuthProperties props, IdentityGrants grants,
                                                 GatewayRateLimitProperties limits) throws Exception {
            log.info("Gateway auth ENFORCED: Cognito ID tokens from {} for client {}",
                    props.issuerUri(), props.clientId());
            JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
            converter.setJwtGrantedAuthoritiesConverter(new CognitoGroupsConverter());
            BearerTokenResolver tokens = new DefaultBearerTokenResolver();
            return shared(http, props)
                    .headers(SecurityConfig::alwaysHttps)
                    .addFilterBefore(new BearerBoundary(), BearerTokenAuthenticationFilter.class)
                    .addFilterBefore(new GrantFilter(grants), AnonymousAuthenticationFilter.class)
                    .addFilterBefore(new ClientFilter(limits), AnonymousAuthenticationFilter.class)
                    .authorizeHttpRequests(auth -> authorize(auth, true))
                    .oauth2ResourceServer(rs -> rs
                            // Only the API needs an identity, and only there the request limit counts the look-ups
                            .bearerTokenResolver(request ->
                                    RequestPaths.isApi(RequestPaths.decoded(request)) ? tokens.resolve(request) : null)
                            .jwt(jwt -> jwt.jwtAuthenticationConverter(converter))
                            .authenticationEntryPoint(JsonAuthErrors.bearerEntryPoint())
                            .accessDeniedHandler(JsonAuthErrors.accessDeniedHandler()))
                    .exceptionHandling(e -> e
                            .authenticationEntryPoint(JsonAuthErrors.bearerEntryPoint())
                            .accessDeniedHandler(JsonAuthErrors.accessDeniedHandler()))
                    .build();
        }
    }

    @Configuration
    @ConditionalOnProperty(name = "audit.auth.enabled", havingValue = "false")
    static class Open {

        @Bean
        SecurityFilterChain openChain(HttpSecurity http, AuthProperties props, Environment environment,
                                             GatewayRateLimitProperties limits) throws Exception {
            if (environment.matchesProfiles("guest")) {
                log.warn("Synthetic guest snapshot only. Keep this gateway behind the password gate.");
                return shared(http, props)
                        .addFilterBefore(new GuestAuthenticationFilter(), AnonymousAuthenticationFilter.class)
                        .addFilterBefore(new ClientFilter(limits), AnonymousAuthenticationFilter.class)
                        .authorizeHttpRequests(auth -> authorize(auth, true))
                        .exceptionHandling(e -> e
                                .authenticationEntryPoint(JsonAuthErrors.guestEntryPoint())
                                .accessDeniedHandler(JsonAuthErrors.accessDeniedHandler()))
                        .build();
            }
            log.warn("Gateway auth DISABLED (audit.auth.enabled=false): every request is accepted and the "
                    + "customer is taken from the X-Customer-Id header. Local development only.");
            return shared(http, props)
                    .addFilterBefore(new DevHeaderAuthenticationFilter(), AnonymousAuthenticationFilter.class)
                    .addFilterBefore(new ClientFilter(limits), AnonymousAuthenticationFilter.class)
                    .authorizeHttpRequests(auth -> authorize(auth, false))
                    .exceptionHandling(e -> e
                            .authenticationEntryPoint(JsonAuthErrors.devEntryPoint())
                            .accessDeniedHandler(JsonAuthErrors.accessDeniedHandler()))
                    .build();
        }
    }
}

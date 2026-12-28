package com.auditflow.ingestion.api;

import com.auditflow.common.web.RequestThreads;
import com.auditflow.ingestion.intake.RefusedException;
import com.auditflow.ingestion.intake.Source;
import com.auditflow.ingestion.security.IngestTokenFilter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.ContentNegotiationConfigurer;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.time.Duration;

/**
 * Answers in JSON whatever a request says it accepts. If the header counted,
 * the body of an error could not be written either, and a source that sends
 * {@code Accept: text/plain} would get a 500 where it has to be told to try
 * again in five seconds.
 */
@Configuration
class WebConfig implements WebMvcConfigurer {

    @Override
    public void configureContentNegotiation(ContentNegotiationConfigurer negotiation) {
        negotiation.ignoreAcceptHeader(true).defaultContentType(MediaType.APPLICATION_JSON);
    }

    /** All sources of a customer share its threads, whatever they ask for, until each answer has left. */
    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new HandlerInterceptor() {
            @Override
            public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
                Source source = (Source) request.getAttribute(IngestTokenFilter.SOURCE_ATTRIBUTE);
                if (!RequestThreads.hold(request, source.tenant())) {
                    int events = request.getRequestURI().startsWith("/api/v1/events") ? 1 : 0;
                    throw RefusedException.notStored(events, InFlight.TOO_MANY_WAITING);
                }
                return true;
            }
        }).addPathPatterns("/api/**");
    }

    /**
     * One customer gets half of the threads, more than {@link InFlight} lets its events have.
     * Refused bodies get what is left beside all events in flight, a tenth for look-ups of
     * credentials and short answers, and a tenth that stays free.
     */
    @Bean
    static WebServerFactoryCustomizer<TomcatServletWebServerFactory> requestThreads(
            @Value("${server.tomcat.threads.max:200}") int threads,
            @Value("${audit.ingestion.max-in-flight:150}") int maxInFlight,
            @Value("${audit.ingestion.body-timeout:20s}") Duration timeout) {
        return tomcat -> {
            tomcat.addEngineValves(new RequestThreads(threads, threads / 2,
                    threads - maxInFlight - 2 * RequestThreads.tenth(threads), timeout));
            tomcat.addConnectorCustomizers(connector -> connector.setProperty("socket.txBufSize", RequestThreads.SEND_BUFFER));
        };
    }
}

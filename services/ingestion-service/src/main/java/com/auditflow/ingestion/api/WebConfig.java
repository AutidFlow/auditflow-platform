package com.auditflow.ingestion.api;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.config.annotation.ContentNegotiationConfigurer;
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

    @Bean
    static WebServerFactoryCustomizer<TomcatServletWebServerFactory> unreadBodies(
            @Value("${server.tomcat.threads.max:200}") int threads,
            @Value("${audit.ingestion.body-timeout:20s}") Duration timeout) {
        return tomcat -> tomcat.addEngineValves(new UnreadBodies(threads, timeout));
    }
}

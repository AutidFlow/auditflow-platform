package com.auditflow.gateway.config;

import com.auditflow.common.web.RequestThreads;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/** A quarter of the threads for one customer or address, a fifth for refused bodies, a tenth stays free. */
@Configuration
class ThreadsConfig {

    @Bean
    static WebServerFactoryCustomizer<TomcatServletWebServerFactory> requestThreads(
            @Value("${server.tomcat.threads.max:200}") int threads) {
        return tomcat -> {
            tomcat.addEngineValves(new RequestThreads(threads, threads / 4, threads / 5, Duration.ofSeconds(20)));
            tomcat.addConnectorCustomizers(connector -> connector.setProperty("socket.txBufSize", RequestThreads.SEND_BUFFER));
        };
    }
}

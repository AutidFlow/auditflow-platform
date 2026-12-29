package com.auditflow.gateway.security;

import com.auditflow.gateway.DatabaseTest;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The filter's behaviour is tested once, in common-lib. What is
 * service-specific is that this service's property prefix reaches it - so
 * that is all this asserts, with a burst of one so the second request is
 * refused.
 *
 * <p>Worth having because the prefix is the one thing the shared filter
 * cannot get right on its own: bind `audit.rate-limit` in ingestion or
 * `audit.ingestion.rate-limit` here and nothing fails, the limiter just
 * silently runs on defaults.
 */
@TestPropertySource(properties = {"audit.rate-limit.burst=1", "audit.rate-limit.requests-per-second=0.001"})
class RateLimitConfigTest extends DatabaseTest {

    /** The list of frameworks, because it is the one answer that takes no database. */
    @Test
    void theGatewayPrefixBindsToTheSharedFilter() throws Exception {
        mockMvc.perform(get("/api/v1/reports").header("X-Customer-Id", "acme"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/reports").header("X-Customer-Id", "acme"))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().exists("Retry-After"));
    }
}

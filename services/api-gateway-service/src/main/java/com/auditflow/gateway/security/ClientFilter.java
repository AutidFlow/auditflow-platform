package com.auditflow.gateway.security;

import com.auditflow.common.ratelimit.ClientKeyResolver;
import com.auditflow.common.web.ApiError;
import com.auditflow.common.web.RequestThreads;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/** One customer, or one address of somebody without an identity, keeps only its share of the threads. */
final class ClientFilter extends OncePerRequestFilter {

    private final CurrentCustomer customer = new CurrentCustomer();
    private final ClientKeyResolver address;

    ClientFilter(RateLimitConfig.GatewayRateLimitProperties limits) {
        this.address = new ClientKeyResolver(limits.clientIpHeader());
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String client = customer.customerId().map(id -> "customer " + id).orElseGet(() -> "address " + address.resolve(request));
        if (!RequestThreads.hold(request, client)) {
            response.setHeader("Retry-After", "1");
            ApiError.of("rate_limited", "too many requests at once; try again in a moment").send(response, 429);
            return;
        }
        chain.doFilter(request, response);
    }
}

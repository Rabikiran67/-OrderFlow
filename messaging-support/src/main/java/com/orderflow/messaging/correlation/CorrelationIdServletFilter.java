package com.orderflow.messaging.correlation;

import com.orderflow.events.Headers;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Reads {@code X-Correlation-Id} (set by the gateway) into the MDC for the duration of an HTTP request,
 * generating one when a service is called directly. The id is echoed in the response.
 */
public class CorrelationIdServletFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String incoming = request.getHeader(Headers.CORRELATION_ID);
        String correlationId = CorrelationId.isValid(incoming) ? incoming : UUID.randomUUID().toString();
        CorrelationId.set(correlationId);
        response.setHeader(Headers.CORRELATION_ID, correlationId);
        try {
            chain.doFilter(request, response);
        } finally {
            CorrelationId.clear();
        }
    }
}

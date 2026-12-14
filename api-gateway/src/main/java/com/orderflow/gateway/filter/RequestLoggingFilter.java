package com.orderflow.gateway.filter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/** One access-log line per request: method, path, status, duration and correlation id. */
@Component
public class RequestLoggingFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(RequestLoggingFilter.class);

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        long start = System.nanoTime();
        return chain.filter(exchange).doFinally(signal -> {
            HttpStatusCode status = exchange.getResponse().getStatusCode();
            long millis = (System.nanoTime() - start) / 1_000_000;
            log.info("{} {} -> {} in {} ms [correlationId={}]",
                    exchange.getRequest().getMethod(),
                    exchange.getRequest().getPath().value(),
                    status != null ? status.value() : "-",
                    millis,
                    exchange.getAttribute(CorrelationIdFilter.ATTRIBUTE));
        });
    }

    @Override
    public int getOrder() {
        // Right after the correlation id filter so the id is available when logging.
        return Ordered.HIGHEST_PRECEDENCE + 1;
    }
}

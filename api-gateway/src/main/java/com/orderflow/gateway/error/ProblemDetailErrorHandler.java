package com.orderflow.gateway.error;

import java.net.URI;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.boot.webflux.error.ErrorWebExceptionHandler;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/**
 * Renders every gateway-level error (unknown route, downstream service unavailable, ...) as an
 * RFC 9457 {@link ProblemDetail}, matching the error format of the services behind the gateway.
 */
@Component
@Order(-2) // before Spring Boot's default error handler (order -1)
public class ProblemDetailErrorHandler implements ErrorWebExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ProblemDetailErrorHandler.class);

    private final JsonMapper jsonMapper;

    public ProblemDetailErrorHandler(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
        if (exchange.getResponse().isCommitted()) {
            return Mono.error(ex);
        }
        HttpStatusCode status = ex instanceof ResponseStatusException rse
                ? rse.getStatusCode()
                : HttpStatus.INTERNAL_SERVER_ERROR;

        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detailFor(status, ex));
        problem.setInstance(URI.create(exchange.getRequest().getPath().value()));
        if (status.is5xxServerError()) {
            log.error("Gateway error for {}", exchange.getRequest().getPath(), ex);
        }

        byte[] body = jsonMapper.writeValueAsBytes(problem);
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(body);
        return exchange.getResponse().writeWith(Mono.just(buffer));
    }

    private static String detailFor(HttpStatusCode status, Throwable ex) {
        if (status.value() == HttpStatus.NOT_FOUND.value()) {
            return "No route or resource matches this path";
        }
        if (status.value() == HttpStatus.SERVICE_UNAVAILABLE.value()) {
            return "The target service is not available right now, try again later";
        }
        // Never leak internal exception messages for unexpected errors.
        return status.is5xxServerError() ? "Unexpected gateway error" : ex.getMessage();
    }
}

package com.orderflow.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

/** Routes requests to a tiny in-process HTTP stub and checks the gateway's correlation id handling. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
class GatewayRoutingTest {

    private static final AtomicReference<String> receivedCorrelationId = new AtomicReference<>();
    private static final AtomicReference<String> receivedForwardedHost = new AtomicReference<>();
    private static final HttpServer stub = startStub();

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void stubUrl(DynamicPropertyRegistry registry) {
        registry.add("stub.base-url", () -> "http://localhost:" + stub.getAddress().getPort());
    }

    @AfterAll
    static void stopStub() {
        stub.stop(0);
    }

    @BeforeEach
    void reset() {
        receivedCorrelationId.set(null);
        receivedForwardedHost.set(null);
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://localhost:" + port).build();
    }

    @Test
    void generatesCorrelationIdAndForwardsItDownstream() {
        String responseId = client().get().uri("/api/orders/ping")
                .exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.service").isEqualTo("stub")
                .returnResult()
                .getResponseHeaders().getFirst("X-Correlation-Id");

        assertThat(responseId).isNotBlank();
        assertThat(receivedCorrelationId.get()).isEqualTo(responseId);
    }

    @Test
    void keepsCorrelationIdSentByTheClient() {
        client().get().uri("/api/orders/ping")
                .header("X-Correlation-Id", "client-id-123")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Correlation-Id", "client-id-123");

        assertThat(receivedCorrelationId.get()).isEqualTo("client-id-123");
    }

    @Test
    void replacesMalformedCorrelationId() {
        client().get().uri("/api/orders/ping")
                .header("X-Correlation-Id", "bad id with spaces")
                .exchange()
                .expectStatus().isOk();

        assertThat(receivedCorrelationId.get()).isNotEqualTo("bad id with spaces").isNotBlank();
    }

    /** Services build client-facing Location headers from X-Forwarded-*, so the gateway must send them. */
    @Test
    void forwardsTheClientFacingHostToServices() {
        client().get().uri("/api/orders/ping").exchange().expectStatus().isOk();

        assertThat(receivedForwardedHost.get()).isEqualTo("localhost:" + port);
    }

    @Test
    void unknownRouteReturnsProblemDetail() {
        client().get().uri("/api/unknown")
                .exchange()
                .expectStatus().isNotFound()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                .expectHeader().exists("X-Correlation-Id")
                .expectBody()
                .jsonPath("$.status").isEqualTo(404)
                .jsonPath("$.instance").isEqualTo("/api/unknown");
    }

    private static HttpServer startStub() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/api/orders/ping", exchange -> {
                receivedCorrelationId.set(exchange.getRequestHeaders().getFirst("X-Correlation-Id"));
                receivedForwardedHost.set(exchange.getRequestHeaders().getFirst("X-Forwarded-Host"));
                byte[] body = "{\"service\":\"stub\",\"status\":\"ok\"}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException("Could not start stub server", e);
        }
    }
}

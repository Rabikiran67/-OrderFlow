package com.orderflow.order;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The REST contract of order-service over real HTTP. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class OrderControllerIT {

    private static final String VALID_ORDER = """
            {"customerId":"11111111-1111-1111-1111-111111111111","customerEmail":"me@test.com","currency":"EUR",
             "lines":[{"productId":"22222222-2222-2222-2222-222222222222","quantity":2,"unitPrice":19.99}]}
            """;

    @LocalServerPort
    int port;

    @Autowired
    JsonMapper jsonMapper;

    RestClient client;

    @BeforeEach
    void setUp() {
        client = RestClient.builder().baseUrl("http://localhost:" + port)
                .defaultStatusHandler(HttpStatusCode::isError, (request, response) -> { })
                .build();
    }

    @Test
    void createsOrderWith202AndLocation() {
        ResponseEntity<String> response = post(VALID_ORDER, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        JsonNode body = json(response);
        assertThat(body.get("status").asString()).isEqualTo("PENDING");
        assertThat(body.get("total").decimalValue()).isEqualByComparingTo("39.98");
        assertThat(response.getHeaders().getLocation()).hasPath("/api/orders/" + body.get("id").asString());
        assertThat(response.getHeaders().getFirst("X-Correlation-Id")).isNotBlank();
    }

    @Test
    void sameIdempotencyKeyReturnsSameOrder() {
        String key = "key-" + UUID.randomUUID();

        ResponseEntity<String> first = post(VALID_ORDER, key);
        ResponseEntity<String> second = post(VALID_ORDER, key);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getHeaders().getFirst("Idempotent-Replayed")).isEqualTo("true");
        assertThat(json(second).get("id")).isEqualTo(json(first).get("id"));
    }

    @Test
    void invalidBodyReturnsProblemDetailWithFieldErrors() {
        ResponseEntity<String> response = post("""
                {"customerEmail":"not-an-email","currency":"eur","lines":[{"productId":null,"quantity":0,"unitPrice":1}]}
                """, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
        JsonNode errors = json(response).get("errors");
        assertThat(errors.has("customerId")).isTrue();
        assertThat(errors.has("customerEmail")).isTrue();
        assertThat(errors.has("currency")).isTrue();
        assertThat(errors.has("lines[0].quantity")).isTrue();
    }

    @Test
    void malformedJsonReturns400() {
        assertThat(post("{broken", null).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void unknownOrderReturns404ProblemDetail() {
        ResponseEntity<String> response = get("/api/orders/" + UUID.randomUUID());

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(json(response).get("title").asString()).isEqualTo("Resource not found");
    }

    @Test
    void getsOrderHistoryAndFilteredList() {
        String id = json(post(VALID_ORDER, null)).get("id").asString();

        JsonNode history = json(get("/api/orders/" + id + "/history"));
        assertThat(history).hasSize(1);
        assertThat(history.get(0).get("toStatus").asString()).isEqualTo("PENDING");

        JsonNode page = json(get("/api/orders?customerId=11111111-1111-1111-1111-111111111111&status=PENDING&size=100"));
        assertThat(page.get("content").findValuesAsString("id")).contains(id);
    }

    @Test
    void pageSizeIsLimited() {
        assertThat(get("/api/orders?size=500").getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    private ResponseEntity<String> post(String body, String idempotencyKey) {
        RestClient.RequestBodySpec spec = client.post().uri("/api/orders").contentType(MediaType.APPLICATION_JSON);
        if (idempotencyKey != null) {
            spec = spec.header("Idempotency-Key", idempotencyKey);
        }
        return spec.body(body).retrieve().toEntity(String.class);
    }

    private ResponseEntity<String> get(String path) {
        return client.get().uri(path).retrieve().toEntity(String.class);
    }

    private JsonNode json(ResponseEntity<String> response) {
        return jsonMapper.readTree(response.getBody());
    }
}

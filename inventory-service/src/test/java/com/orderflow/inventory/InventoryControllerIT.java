package com.orderflow.inventory;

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

/** The REST contract of inventory-service over real HTTP. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class InventoryControllerIT {

    private static final String KEYBOARD = "22222222-2222-2222-2222-222222222222";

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
    void listsSeededProducts() {
        JsonNode products = json(get("/api/inventory/products"));

        assertThat(products.findValuesAsString("id")).contains(KEYBOARD, "77777777-7777-7777-7777-777777777777");
    }

    @Test
    void createsProductAndRejectsDuplicateSku() {
        String sku = "IT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        String body = """
                {"sku":"%s","name":"Laptop Stand","price":39.90,"initialQuantity":25}""".formatted(sku);

        ResponseEntity<String> created = post("/api/inventory/products", body);
        ResponseEntity<String> duplicate = post("/api/inventory/products", body);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        String id = json(created).get("id").asString();
        assertThat(created.getHeaders().getLocation()).hasPath("/api/inventory/products/" + id);
        assertThat(json(get("/api/inventory/products/" + id)).get("availableQuantity").asInt()).isEqualTo(25);
        assertThat(duplicate.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    void invalidProductReturnsFieldErrors() {
        ResponseEntity<String> response = post("/api/inventory/products",
                "{\"sku\":\"bad sku\",\"name\":\"\",\"price\":0,\"initialQuantity\":-1}");

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(json(response).get("errors").propertyNames())
                .contains("sku", "name", "price", "initialQuantity");
    }

    @Test
    void adjustsStockButNeverBelowZero() {
        String sku = "ST-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        String id = json(post("/api/inventory/products",
                "{\"sku\":\"" + sku + "\",\"name\":\"Cable\",\"price\":5,\"initialQuantity\":3}")).get("id").asString();

        ResponseEntity<String> restocked = patch("/api/inventory/products/" + id + "/stock", "{\"delta\":7}");
        ResponseEntity<String> tooMuch = patch("/api/inventory/products/" + id + "/stock", "{\"delta\":-11}");
        ResponseEntity<String> zero = patch("/api/inventory/products/" + id + "/stock", "{\"delta\":0}");

        assertThat(json(restocked).get("availableQuantity").asInt()).isEqualTo(10);
        assertThat(tooMuch.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(zero.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void unknownProductAndReservationReturn404() {
        assertThat(get("/api/inventory/products/" + UUID.randomUUID()).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(get("/api/inventory/reservations/" + UUID.randomUUID()).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void deadLetterAdminEndpointIsMountedUnderTheServicePrefix() {
        ResponseEntity<String> response = get("/api/inventory/admin/dead-letters");

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(response).has("content")).isTrue();
        assertThat(post("/api/inventory/admin/dead-letters/" + UUID.randomUUID() + "/replay", "").getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    private ResponseEntity<String> get(String path) {
        return client.get().uri(path).retrieve().toEntity(String.class);
    }

    private ResponseEntity<String> post(String path, String body) {
        return client.post().uri(path).contentType(MediaType.APPLICATION_JSON).body(body).retrieve().toEntity(String.class);
    }

    private ResponseEntity<String> patch(String path, String body) {
        return client.patch().uri(path).contentType(MediaType.APPLICATION_JSON).body(body).retrieve().toEntity(String.class);
    }

    private JsonNode json(ResponseEntity<String> response) {
        return jsonMapper.readTree(response.getBody());
    }
}

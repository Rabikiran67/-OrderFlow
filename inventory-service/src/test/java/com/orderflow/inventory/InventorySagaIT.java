package com.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.orderflow.events.InventoryRejected;
import com.orderflow.events.InventoryReleased;
import com.orderflow.events.InventoryReserved;
import com.orderflow.events.OrderLine;
import com.orderflow.events.ReleaseInventoryCommand;
import com.orderflow.events.ReserveInventoryCommand;
import com.orderflow.events.SagaMessage;
import com.orderflow.events.Topics;
import com.orderflow.inventory.domain.Product;
import com.orderflow.inventory.domain.ProductRepository;
import com.orderflow.inventory.domain.ReservationRepository;
import com.orderflow.inventory.domain.ReservationStatus;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;

/** Drives inventory-service through Kafka exactly as the saga orchestrator would. */
@SpringBootTest
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, ReplyCollector.class})
class InventorySagaIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    ProductRepository products;

    @Autowired
    ReservationRepository reservations;

    @Autowired
    ReplyCollector replies;

    @Test
    void reservesStockForAllLinesAndReplies() {
        Product keyboard = newProduct(10);
        Product mouse = newProduct(10);
        UUID orderId = UUID.randomUUID();

        send(ReserveInventoryCommand.of(orderId, List.of(
                new OrderLine(keyboard.getId(), 2), new OrderLine(mouse.getId(), 3))));

        awaitReply(orderId, InventoryReserved.class);
        assertStock(keyboard, 8, 2);
        assertStock(mouse, 7, 3);
        assertThat(reservations.findByOrderId(orderId)).get()
                .extracting(r -> r.getStatus()).isEqualTo(ReservationStatus.RESERVED);
    }

    @Test
    void rejectsWholeOrderWhenOneLineLacksStock() {
        Product plenty = newProduct(10);
        Product scarce = newProduct(1);
        UUID orderId = UUID.randomUUID();

        send(ReserveInventoryCommand.of(orderId, List.of(
                new OrderLine(plenty.getId(), 2), new OrderLine(scarce.getId(), 5))));

        InventoryRejected rejected = awaitReply(orderId, InventoryRejected.class);
        assertThat(rejected.reason()).isEqualTo("OUT_OF_STOCK");
        // All or nothing: the line that had enough stock was not touched either.
        assertStock(plenty, 10, 0);
        assertStock(scarce, 1, 0);
        assertThat(reservations.findByOrderId(orderId)).isEmpty();
    }

    @Test
    void rejectsUnknownProduct() {
        UUID orderId = UUID.randomUUID();

        send(ReserveInventoryCommand.of(orderId, List.of(new OrderLine(UUID.randomUUID(), 1))));

        assertThat(awaitReply(orderId, InventoryRejected.class).reason()).isEqualTo("UNKNOWN_PRODUCT");
    }

    @Test
    void releaseRestoresStockAndIsIdempotent() {
        Product product = newProduct(10);
        UUID orderId = UUID.randomUUID();
        send(ReserveInventoryCommand.of(orderId, List.of(new OrderLine(product.getId(), 4))));
        awaitReply(orderId, InventoryReserved.class);

        ReleaseInventoryCommand release = ReleaseInventoryCommand.of(orderId, "PAYMENT_FAILED");
        send(release);
        send(release); // redelivery of the same message
        send(ReleaseInventoryCommand.of(orderId, "TIMEOUT")); // a second, different release

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(replies.forOrder(orderId)).filteredOn(InventoryReleased.class::isInstance).hasSize(2));
        assertStock(product, 10, 0);
        assertThat(reservations.findByOrderId(orderId)).get()
                .extracting(r -> r.getStatus()).isEqualTo(ReservationStatus.RELEASED);
    }

    @Test
    void releaseWithoutReservationStillReplies() {
        UUID orderId = UUID.randomUUID();

        send(ReleaseInventoryCommand.of(orderId, "TIMEOUT"));

        awaitReply(orderId, InventoryReleased.class);
    }

    @Test
    void duplicateReserveCommandIsProcessedOnce() {
        Product product = newProduct(10);
        UUID orderId = UUID.randomUUID();
        ReserveInventoryCommand command = ReserveInventoryCommand.of(orderId, List.of(new OrderLine(product.getId(), 3)));

        send(command);
        send(command);

        awaitReply(orderId, InventoryReserved.class);
        await().pollDelay(Duration.ofSeconds(1)).atMost(TIMEOUT).untilAsserted(() -> assertStock(product, 7, 3));
        assertThat(replies.forOrder(orderId)).hasSize(1);
    }

    private Product newProduct(int quantity) {
        String sku = "T-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        return products.save(new Product(sku, "Test product " + sku, new BigDecimal("10.00"), quantity));
    }

    private void send(SagaMessage message) {
        kafkaTemplate.send(Topics.INVENTORY_COMMANDS, message.orderId().toString(), message).join();
    }

    private <T extends SagaMessage> T awaitReply(UUID orderId, Class<T> type) {
        return await().atMost(TIMEOUT).until(() -> replies.forOrder(orderId).stream()
                        .filter(type::isInstance).map(type::cast).findFirst(),
                Optional::isPresent).orElseThrow();
    }

    private void assertStock(Product product, int available, int reserved) {
        await().atMost(TIMEOUT).untilAsserted(() -> {
            Product reloaded = products.findById(product.getId()).orElseThrow();
            assertThat(reloaded.getAvailableQuantity()).as("available").isEqualTo(available);
            assertThat(reloaded.getReservedQuantity()).as("reserved").isEqualTo(reserved);
        });
    }
}

package com.orderflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.orderflow.events.InventoryRejected;
import com.orderflow.events.InventoryReleased;
import com.orderflow.events.InventoryReserved;
import com.orderflow.events.OrderCancelled;
import com.orderflow.events.OrderConfirmed;
import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.PaymentFailed;
import com.orderflow.events.ProcessPaymentCommand;
import com.orderflow.events.ReleaseInventoryCommand;
import com.orderflow.events.ReserveInventoryCommand;
import com.orderflow.order.api.OrderResponse;
import com.orderflow.order.api.StatusChangeResponse;
import com.orderflow.order.domain.CancelReason;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.domain.SagaStep;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

/** The test plays inventory-service and payment-service by producing their replies on Kafka. */
@SpringBootTest
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, MessageCollector.class})
class OrderSagaIT extends SagaTestSupport {

    @Test
    void happyPathConfirmsOrder() {
        UUID orderId = placeOrder();
        ReserveInventoryCommand reserve = collector.await(orderId, ReserveInventoryCommand.class);
        assertThat(reserve.lines()).singleElement().satisfies(line -> {
            assertThat(line.productId()).isEqualTo(PRODUCT);
            assertThat(line.quantity()).isEqualTo(2);
        });

        replyFromInventory(InventoryReserved.of(orderId));
        ProcessPaymentCommand payment = collector.await(orderId, ProcessPaymentCommand.class);
        assertThat(payment.amount()).isEqualByComparingTo("39.98");
        assertThat(payment.customerId()).isEqualTo(CUSTOMER);
        assertThat(awaitStatus(orderId, OrderStatus.INVENTORY_RESERVED).sagaStep()).isEqualTo(SagaStep.PROCESSING_PAYMENT);

        replyFromPayment(PaymentCompleted.of(orderId, UUID.randomUUID()));

        OrderResponse confirmed = awaitStatus(orderId, OrderStatus.CONFIRMED);
        assertThat(confirmed.sagaStep()).isEqualTo(SagaStep.COMPLETED);
        assertThat(confirmed.lastEventAt()).isNotNull();
        assertThat(collector.await(orderId, OrderConfirmed.class).total()).isEqualByComparingTo(new BigDecimal("39.98"));
        assertThat(orderService.getHistory(orderId)).extracting(StatusChangeResponse::toStatus)
                .containsExactly(OrderStatus.PENDING, OrderStatus.INVENTORY_RESERVED, OrderStatus.CONFIRMED);
    }

    @Test
    void outOfStockCancelsOrder() {
        UUID orderId = placeOrder();
        collector.await(orderId, ReserveInventoryCommand.class);

        replyFromInventory(InventoryRejected.of(orderId, "OUT_OF_STOCK"));

        assertThat(awaitStatus(orderId, OrderStatus.CANCELLED).cancelReason()).isEqualTo(CancelReason.OUT_OF_STOCK);
        assertThat(collector.await(orderId, OrderCancelled.class).reason()).isEqualTo("OUT_OF_STOCK");
        assertThat(collector.all(orderId, ProcessPaymentCommand.class)).isEmpty();
    }

    @Test
    void paymentFailureReleasesStockBeforeCancelling() {
        UUID orderId = placeOrder();
        replyFromInventory(InventoryReserved.of(orderId));
        collector.await(orderId, ProcessPaymentCommand.class);

        replyFromPayment(PaymentFailed.of(orderId, "INSUFFICIENT_FUNDS", false));

        // Compensation: the stock must be released before the order may be cancelled.
        assertThat(collector.await(orderId, ReleaseInventoryCommand.class).reason()).isEqualTo("INSUFFICIENT_FUNDS");
        await().atMost(Duration.ofSeconds(20))
                .until(() -> orderService.getOrder(orderId).sagaStep() == SagaStep.RELEASING_INVENTORY);
        assertThat(orderService.getOrder(orderId).status()).isEqualTo(OrderStatus.INVENTORY_RESERVED);

        replyFromInventory(InventoryReleased.of(orderId));

        assertThat(awaitStatus(orderId, OrderStatus.CANCELLED).cancelReason()).isEqualTo(CancelReason.PAYMENT_FAILED);
        assertThat(collector.await(orderId, OrderCancelled.class).reason()).isEqualTo("PAYMENT_FAILED");
    }

    @Test
    void duplicateReplyIsProcessedOnce() {
        UUID orderId = placeOrder();
        InventoryReserved reserved = InventoryReserved.of(orderId);

        replyFromInventory(reserved);
        replyFromInventory(reserved);
        awaitStatus(orderId, OrderStatus.INVENTORY_RESERVED);
        // A sentinel sent after the duplicate: once it is processed, the duplicate was too.
        replyFromPayment(PaymentCompleted.of(orderId, UUID.randomUUID()));
        awaitStatus(orderId, OrderStatus.CONFIRMED);
        collector.await(orderId, OrderConfirmed.class);

        assertThat(collector.all(orderId, ProcessPaymentCommand.class)).hasSize(1);
        assertThat(orderService.getHistory(orderId)).hasSize(3);
    }

    @Test
    void replyForUnknownOrderIsSkipped() {
        UUID unknown = UUID.randomUUID();
        replyFromInventory(InventoryReserved.of(unknown));

        // The listener keeps working afterwards.
        happyPathConfirmsOrder();
    }
}

package com.orderflow.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.orderflow.events.InventoryReserved;
import com.orderflow.events.OrderCancelled;
import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.PaymentFailed;
import com.orderflow.events.ProcessPaymentCommand;
import com.orderflow.events.RefundPaymentCommand;
import com.orderflow.events.ReleaseInventoryCommand;
import com.orderflow.events.ReserveInventoryCommand;
import com.orderflow.order.domain.CancelReason;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.saga.OrderSagaOrchestrator;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = "orderflow.saga.timeout=1s")
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, MessageCollector.class})
class SagaTimeoutJobIT extends SagaTestSupport {

    @Autowired
    OrderSagaOrchestrator orchestrator;

    @Test
    void pendingOrderTimesOutAndReleasesStock() {
        UUID orderId = placeOrder();
        collector.await(orderId, ReserveInventoryCommand.class);

        cancelAfterTimeout();

        assertThat(awaitStatus(orderId, OrderStatus.CANCELLED).cancelReason()).isEqualTo(CancelReason.TIMEOUT);
        assertThat(collector.await(orderId, ReleaseInventoryCommand.class).reason()).isEqualTo("TIMEOUT");
        assertThat(collector.await(orderId, OrderCancelled.class).reason()).isEqualTo("TIMEOUT");
    }

    @Test
    void stuckCompensationKeepsItsRealReason() {
        UUID orderId = placeOrder();
        replyFromInventory(InventoryReserved.of(orderId));
        collector.await(orderId, ProcessPaymentCommand.class);
        replyFromPayment(PaymentFailed.of(orderId, "INSUFFICIENT_FUNDS", false));
        collector.await(orderId, ReleaseInventoryCommand.class);
        // inventory-service never answers the release...

        cancelAfterTimeout();

        assertThat(awaitStatus(orderId, OrderStatus.CANCELLED).cancelReason()).isEqualTo(CancelReason.PAYMENT_FAILED);
    }

    @Test
    void latePaymentAfterTimeoutIsRefunded() {
        UUID orderId = placeOrder();
        replyFromInventory(InventoryReserved.of(orderId));
        collector.await(orderId, ProcessPaymentCommand.class);
        awaitStatus(orderId, OrderStatus.INVENTORY_RESERVED);

        cancelAfterTimeout(); // payment-service was down long enough for the saga to give up
        awaitStatus(orderId, OrderStatus.CANCELLED);

        replyFromPayment(PaymentCompleted.of(orderId, UUID.randomUUID())); // ...and then it came back

        assertThat(collector.await(orderId, RefundPaymentCommand.class).orderId()).isEqualTo(orderId);
        assertThat(orderService.getOrder(orderId).status()).isEqualTo(OrderStatus.CANCELLED);
    }

    @Test
    void recentOrdersAreNotTouched() {
        await().pollDelay(Duration.ofMillis(1200)).until(() -> true);
        orchestrator.cancelTimedOutOrders(); // clear anything left by other tests

        UUID orderId = placeOrder();
        assertThat(orchestrator.cancelTimedOutOrders()).isZero();
        assertThat(orderService.getOrder(orderId).status()).isEqualTo(OrderStatus.PENDING);
    }

    private void cancelAfterTimeout() {
        await().pollDelay(Duration.ofMillis(1200)).until(() -> true); // older than the 1s timeout
        assertThat(orchestrator.cancelTimedOutOrders()).isPositive();
    }
}

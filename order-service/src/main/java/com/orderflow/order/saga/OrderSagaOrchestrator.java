package com.orderflow.order.saga;

import com.orderflow.events.InventoryRejected;
import com.orderflow.events.InventoryReleased;
import com.orderflow.events.InventoryReserved;
import com.orderflow.events.OrderCancelled;
import com.orderflow.events.OrderConfirmed;
import com.orderflow.events.PaymentCompleted;
import com.orderflow.events.PaymentFailed;
import com.orderflow.events.ProcessPaymentCommand;
import com.orderflow.events.RefundPaymentCommand;
import com.orderflow.events.ReleaseInventoryCommand;
import com.orderflow.events.SagaMessage;
import com.orderflow.events.Topics;
import com.orderflow.messaging.correlation.CorrelationId;
import com.orderflow.messaging.idempotency.IdempotencyGuard;
import com.orderflow.messaging.outbox.OutboxPublisher;
import com.orderflow.order.domain.CancelReason;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderRepository;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.metrics.OrderMetrics;
import java.time.Instant;
import java.util.List;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * The saga orchestrator. Every reply is handled in one transaction: de-duplicate, load the order,
 * apply the transition (which also writes a history row) and put the next message in the outbox.
 * The whole flow is in this class; see the state diagram in docs/saga.md.
 */
@Component
public class OrderSagaOrchestrator {

    static final String CONSUMER = "order-service";

    private static final Logger log = LoggerFactory.getLogger(OrderSagaOrchestrator.class);

    private final OrderRepository orders;
    private final IdempotencyGuard idempotencyGuard;
    private final OutboxPublisher outbox;
    private final SagaProperties properties;
    private final OrderMetrics metrics;

    public OrderSagaOrchestrator(OrderRepository orders, IdempotencyGuard idempotencyGuard, OutboxPublisher outbox,
                                 SagaProperties properties, OrderMetrics metrics) {
        this.orders = orders;
        this.idempotencyGuard = idempotencyGuard;
        this.outbox = outbox;
        this.properties = properties;
        this.metrics = metrics;
    }

    /** Step 2: stock is held, now charge the customer. */
    @Transactional
    public void onInventoryReserved(InventoryReserved reply) {
        handle(reply, order -> {
            if (order.getStatus() != OrderStatus.PENDING) {
                // E.g. the order timed out first. The release sent at timeout comes after this reservation
                // on the same partition, so the stock is given back without any action here.
                ignoreLateReply(order, reply);
                return;
            }
            order.markInventoryReserved();
            outbox.publish(Topics.PAYMENT_COMMANDS, ProcessPaymentCommand.of(order.getId(), order.getCustomerId(),
                    order.getTotal(), order.getCurrency()));
        });
    }

    /** Nothing was reserved, so there is nothing to compensate. */
    @Transactional
    public void onInventoryRejected(InventoryRejected reply) {
        handle(reply, order -> {
            if (order.getStatus() != OrderStatus.PENDING) {
                ignoreLateReply(order, reply);
                return;
            }
            log.info("Order {} rejected by inventory: {}", order.getId(), reply.reason());
            cancel(order, CancelReason.OUT_OF_STOCK);
        });
    }

    /** Step 3: paid, the saga is done. */
    @Transactional
    public void onPaymentCompleted(PaymentCompleted reply) {
        handle(reply, order -> {
            if (order.getStatus() == OrderStatus.INVENTORY_RESERVED && !order.isCompensating()) {
                order.confirm();
                metrics.orderConfirmed(order.getCreatedAt());
                outbox.publish(Topics.ORDER_EVENTS,
                        OrderConfirmed.of(order.getId(), order.getCustomerEmail(), order.getTotal()));
                return;
            }
            if (order.getStatus() == OrderStatus.CANCELLED) {
                // Late success: the saga already gave up on this order (usually a timeout while
                // payment-service was slow or down) and released the stock. The customer has now been
                // charged for an order that will not ship, so the money must go back. Ignoring this
                // reply would silently keep the customer's money.
                log.warn("Payment completed for cancelled order {} ({}); requesting a refund",
                        order.getId(), order.getCancelReason());
                outbox.publish(Topics.PAYMENT_COMMANDS, RefundPaymentCommand.of(order.getId(), "ORDER_CANCELLED"));
                return;
            }
            ignoreLateReply(order, reply);
        });
    }

    /** Payment declined after stock was reserved: compensate by releasing the stock first. */
    @Transactional
    public void onPaymentFailed(PaymentFailed reply) {
        handle(reply, order -> {
            if (order.getStatus() != OrderStatus.INVENTORY_RESERVED || order.isCompensating()) {
                ignoreLateReply(order, reply);
                return;
            }
            log.info("Payment for order {} failed ({}), releasing stock", order.getId(), reply.reason());
            order.startCompensation(CancelReason.PAYMENT_FAILED);
            outbox.publish(Topics.INVENTORY_COMMANDS, ReleaseInventoryCommand.of(order.getId(), reply.reason()));
        });
    }

    /** Compensation finished: now the order can be cancelled. */
    @Transactional
    public void onInventoryReleased(InventoryReleased reply) {
        handle(reply, order -> {
            if (!order.isCompensating()) {
                // Expected after a timeout: the order was cancelled immediately and this confirms the release.
                ignoreLateReply(order, reply);
                return;
            }
            order.completeCompensation();
            publishCancelled(order);
        });
    }

    /**
     * Cancels orders that have been stuck in PENDING or INVENTORY_RESERVED for longer than the saga
     * timeout (a service was down, a message is in a DLT, ...). Releasing is always sent: it is safe
     * even if nothing was reserved, because inventory-service answers release commands idempotently.
     *
     * @return the number of cancelled orders
     */
    @Transactional
    public int cancelTimedOutOrders() {
        Instant cutoff = Instant.now().minus(properties.timeout());
        List<Order> stuck = orders.lockStuckOrders(cutoff, properties.timeoutBatchSize());
        for (Order order : stuck) {
            CorrelationId.set("timeout-" + order.getId());
            try {
                log.warn("Order {} timed out in status {} (step {}), cancelling and releasing stock",
                        order.getId(), order.getStatus(), order.getSagaStep());
                order.cancelAfterTimeout();
                outbox.publish(Topics.INVENTORY_COMMANDS,
                        ReleaseInventoryCommand.of(order.getId(), order.getCancelReason().name()));
                publishCancelled(order);
            } finally {
                CorrelationId.clear();
            }
        }
        return stuck.size();
    }

    private void handle(SagaMessage reply, Consumer<Order> action) {
        if (!idempotencyGuard.firstTime(reply.eventId(), CONSUMER)) {
            log.info("Duplicate {} {} for order {} skipped", reply.type(), reply.eventId(), reply.orderId());
            return;
        }
        orders.findById(reply.orderId()).ifPresentOrElse(order -> {
            order.recordSagaEvent(reply.occurredAt());
            action.accept(order);
        }, () -> log.warn("{} for unknown order {} skipped", reply.type(), reply.orderId()));
    }

    private void cancel(Order order, CancelReason reason) {
        order.cancel(reason);
        publishCancelled(order);
    }

    private void publishCancelled(Order order) {
        metrics.orderCancelled(order.getCancelReason(), order.getCreatedAt());
        outbox.publish(Topics.ORDER_EVENTS, OrderCancelled.of(order.getId(), order.getCustomerEmail(),
                order.getCancelReason().name()));
        log.info("Order {} cancelled: {}", order.getId(), order.getCancelReason());
    }

    private static void ignoreLateReply(Order order, SagaMessage reply) {
        log.warn("Ignoring {} for order {} in status {} (step {})", reply.type(), order.getId(),
                order.getStatus(), order.getSagaStep());
    }
}

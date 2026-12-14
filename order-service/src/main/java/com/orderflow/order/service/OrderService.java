package com.orderflow.order.service;

import com.orderflow.events.OrderLine;
import com.orderflow.events.ReserveInventoryCommand;
import com.orderflow.events.Topics;
import com.orderflow.messaging.outbox.OutboxPublisher;
import com.orderflow.order.api.CreateOrderRequest;
import com.orderflow.order.api.OrderResponse;
import com.orderflow.order.api.OrderSummaryResponse;
import com.orderflow.order.api.StatusChangeResponse;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderRepository;
import com.orderflow.order.domain.OrderSpecifications;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.domain.OrderStatusHistoryRepository;
import com.orderflow.order.metrics.OrderMetrics;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final OrderStatusHistoryRepository history;
    private final OutboxPublisher outbox;
    private final TransactionTemplate transactionTemplate;
    private final OrderMetrics metrics;

    public OrderService(OrderRepository orders, OrderStatusHistoryRepository history, OutboxPublisher outbox,
                        PlatformTransactionManager transactionManager, OrderMetrics metrics) {
        this.orders = orders;
        this.history = history;
        this.outbox = outbox;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.metrics = metrics;
    }

    /**
     * Places an order and starts the saga. With an idempotency key, a retried request returns the order
     * created by the first one instead of creating a duplicate.
     */
    public CreateOrderResult placeOrder(CreateOrderRequest request, String idempotencyKey) {
        if (idempotencyKey != null) {
            Optional<OrderResponse> existing = findByIdempotencyKey(idempotencyKey);
            if (existing.isPresent()) {
                return new CreateOrderResult(existing.get(), false);
            }
        }
        try {
            return new CreateOrderResult(transactionTemplate.execute(status -> create(request, idempotencyKey)), true);
        } catch (DataIntegrityViolationException e) {
            // Two requests with the same key raced past the lookup; the unique constraint let only one win.
            if (idempotencyKey == null) {
                throw e;
            }
            log.info("Concurrent request with idempotency key {} lost the race, returning the existing order",
                    idempotencyKey);
            OrderResponse existing = findByIdempotencyKey(idempotencyKey).orElseThrow(() -> e);
            return new CreateOrderResult(existing, false);
        }
    }

    private OrderResponse create(CreateOrderRequest request, String idempotencyKey) {
        Order order = Order.place(request.customerId(), request.customerEmail(), request.currency(), idempotencyKey,
                request.lines().stream()
                        .map(l -> new Order.NewOrderLine(l.productId(), l.quantity(), l.unitPrice()))
                        .toList());
        orders.saveAndFlush(order);

        List<OrderLine> lines = order.getLines().stream()
                .map(l -> new OrderLine(l.getProductId(), l.getQuantity()))
                .toList();
        // Same transaction as the insert: either both the order and the command exist, or neither.
        outbox.publish(Topics.INVENTORY_COMMANDS, ReserveInventoryCommand.of(order.getId(), lines));
        metrics.orderCreated();
        log.info("Order {} placed for customer {}, total {} {}", order.getId(), order.getCustomerId(),
                order.getTotal(), order.getCurrency());
        return OrderMapper.toResponse(order);
    }

    private Optional<OrderResponse> findByIdempotencyKey(String key) {
        return transactionTemplate.execute(status -> orders.findByIdempotencyKey(key).map(OrderMapper::toResponse));
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID id) {
        return orders.findWithLinesById(id)
                .map(OrderMapper::toResponse)
                .orElseThrow(() -> new OrderNotFoundException(id));
    }

    @Transactional(readOnly = true)
    public Page<OrderSummaryResponse> listOrders(UUID customerId, OrderStatus status, Pageable pageable) {
        return orders.findAll(OrderSpecifications.filter(customerId, status), pageable)
                .map(OrderMapper::toSummary);
    }

    @Transactional(readOnly = true)
    public List<StatusChangeResponse> getHistory(UUID orderId) {
        if (!orders.existsById(orderId)) {
            throw new OrderNotFoundException(orderId);
        }
        return history.findByOrderIdOrderByOccurredAtAsc(orderId).stream()
                .map(OrderMapper::toStatusChange)
                .toList();
    }
}

package com.orderflow.inventory.service;

import com.orderflow.events.InventoryRejected;
import com.orderflow.events.InventoryReleased;
import com.orderflow.events.InventoryReserved;
import com.orderflow.events.OrderLine;
import com.orderflow.events.ReleaseInventoryCommand;
import com.orderflow.events.ReserveInventoryCommand;
import com.orderflow.events.Topics;
import com.orderflow.inventory.domain.Product;
import com.orderflow.inventory.domain.ProductRepository;
import com.orderflow.inventory.domain.Reservation;
import com.orderflow.inventory.domain.ReservationLine;
import com.orderflow.inventory.domain.ReservationRepository;
import com.orderflow.messaging.idempotency.IdempotencyGuard;
import com.orderflow.messaging.outbox.OutboxPublisher;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Handles the saga's inventory commands. Each method is one transaction: dedup, stock change and reply. */
@Service
public class InventoryService {

    static final String CONSUMER = "inventory-service";
    static final String OUT_OF_STOCK = "OUT_OF_STOCK";
    static final String UNKNOWN_PRODUCT = "UNKNOWN_PRODUCT";

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final ProductRepository products;
    private final ReservationRepository reservations;
    private final IdempotencyGuard idempotencyGuard;
    private final OutboxPublisher outbox;

    public InventoryService(ProductRepository products, ReservationRepository reservations,
                            IdempotencyGuard idempotencyGuard, OutboxPublisher outbox) {
        this.products = products;
        this.reservations = reservations;
        this.idempotencyGuard = idempotencyGuard;
        this.outbox = outbox;
    }

    /**
     * Reserves every line or nothing. Concurrent reservations of the same product are serialized by
     * optimistic locking: the losing transaction fails and its message is retried.
     */
    @Transactional
    public void reserve(ReserveInventoryCommand command) {
        UUID orderId = command.orderId();
        if (!idempotencyGuard.firstTime(command.eventId(), CONSUMER)) {
            log.info("Duplicate ReserveInventoryCommand {} for order {} skipped", command.eventId(), orderId);
            return;
        }
        Optional<Reservation> existing = reservations.findByOrderId(orderId);
        if (existing.isPresent()) {
            // Same order sent again with a new eventId: answer the same way as the first time.
            log.info("Order {} already has a {} reservation", orderId, existing.get().getStatus());
            outbox.publish(Topics.INVENTORY_REPLIES, existing.get().isReserved()
                    ? InventoryReserved.of(orderId)
                    : InventoryRejected.of(orderId, "ALREADY_RELEASED"));
            return;
        }

        Map<UUID, Integer> requested = command.lines().stream()
                .collect(Collectors.toMap(OrderLine::productId, OrderLine::quantity, Integer::sum, LinkedHashMap::new));
        Map<UUID, Product> found = products.findAllById(requested.keySet()).stream()
                .collect(Collectors.toMap(Product::getId, Function.identity()));

        String rejection = rejectionReason(requested, found);
        if (rejection != null) {
            log.info("Reservation for order {} rejected: {}", orderId, rejection);
            outbox.publish(Topics.INVENTORY_REPLIES, InventoryRejected.of(orderId, rejection));
            return;
        }

        requested.forEach((productId, quantity) -> found.get(productId).reserve(quantity));
        List<ReservationLine> lines = requested.entrySet().stream()
                .map(e -> new ReservationLine(e.getKey(), e.getValue()))
                .toList();
        reservations.save(new Reservation(orderId, lines));
        outbox.publish(Topics.INVENTORY_REPLIES, InventoryReserved.of(orderId));
        log.info("Reserved {} product line(s) for order {}", lines.size(), orderId);
    }

    /**
     * Compensation. Always replies {@link InventoryReleased}, even when there is nothing to release
     * (never reserved, or already released), so the saga can always finish.
     */
    @Transactional
    public void release(ReleaseInventoryCommand command) {
        UUID orderId = command.orderId();
        if (!idempotencyGuard.firstTime(command.eventId(), CONSUMER)) {
            log.info("Duplicate ReleaseInventoryCommand {} for order {} skipped", command.eventId(), orderId);
            return;
        }
        reservations.findByOrderId(orderId)
                .filter(Reservation::isReserved)
                .ifPresentOrElse(reservation -> {
                    Map<UUID, Product> found = products.findAllById(
                                    reservation.getLines().stream().map(ReservationLine::productId).toList())
                            .stream()
                            .collect(Collectors.toMap(Product::getId, Function.identity()));
                    reservation.getLines().forEach(line -> found.get(line.productId()).release(line.quantity()));
                    reservation.markReleased();
                    log.info("Released reservation of order {} (reason {})", orderId, command.reason());
                }, () -> log.info("Nothing to release for order {}", orderId));
        outbox.publish(Topics.INVENTORY_REPLIES, InventoryReleased.of(orderId));
    }

    private static String rejectionReason(Map<UUID, Integer> requested, Map<UUID, Product> found) {
        if (found.size() != requested.size()) {
            return UNKNOWN_PRODUCT;
        }
        boolean allAvailable = requested.entrySet().stream()
                .allMatch(e -> found.get(e.getKey()).canReserve(e.getValue()));
        return allAvailable ? null : OUT_OF_STOCK;
    }
}

package com.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.events.OrderLine;
import com.orderflow.events.ReserveInventoryCommand;
import com.orderflow.inventory.domain.Product;
import com.orderflow.inventory.domain.ProductRepository;
import com.orderflow.inventory.domain.ReservationRepository;
import com.orderflow.inventory.service.InventoryService;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.test.context.ActiveProfiles;

/** Many orders racing for the last items: optimistic locking must never oversell. */
@SpringBootTest
@ActiveProfiles("test")
@Import(TestcontainersConfiguration.class)
class ConcurrentReservationIT {

    private static final int STOCK = 5;
    private static final int ORDERS = 10;

    @Autowired
    InventoryService inventoryService;

    @Autowired
    ProductRepository products;

    @Autowired
    ReservationRepository reservations;

    @Test
    void parallelReservationsNeverOversell() throws Exception {
        Product product = products.save(new Product("RACE-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                "Last items", new BigDecimal("5.00"), STOCK));
        List<UUID> orderIds = new ArrayList<>();
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < ORDERS; i++) {
            UUID orderId = UUID.randomUUID();
            orderIds.add(orderId);
            ReserveInventoryCommand command = ReserveInventoryCommand.of(orderId, List.of(new OrderLine(product.getId(), 1)));
            tasks.add(() -> {
                reserveRetryingOnConflict(command);
                return null;
            });
        }

        try (ExecutorService pool = Executors.newFixedThreadPool(ORDERS)) {
            for (Future<Void> future : pool.invokeAll(tasks)) {
                future.get();
            }
        }

        Product reloaded = products.findById(product.getId()).orElseThrow();
        assertThat(reloaded.getAvailableQuantity()).isZero();
        assertThat(reloaded.getReservedQuantity()).isEqualTo(STOCK);
        long reservedOrders = orderIds.stream().filter(id -> reservations.findByOrderId(id).isPresent()).count();
        assertThat(reservedOrders).isEqualTo(STOCK);
    }

    /** Mimics the Kafka retry topics: a transaction that lost the optimistic lock race is simply run again. */
    private void reserveRetryingOnConflict(ReserveInventoryCommand command) {
        for (int attempt = 1; ; attempt++) {
            try {
                inventoryService.reserve(command);
                return;
            } catch (OptimisticLockingFailureException e) {
                if (attempt == 20) {
                    throw e;
                }
            }
        }
    }
}

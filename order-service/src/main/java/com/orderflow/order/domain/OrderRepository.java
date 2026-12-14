package com.orderflow.order.domain;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OrderRepository extends JpaRepository<Order, UUID>, JpaSpecificationExecutor<Order> {

    /** Loads the order with its lines in one query (no N+1 when mapping the response). */
    @EntityGraph(attributePaths = "lines")
    @Query("SELECT o FROM CustomerOrder o WHERE o.id = :id")
    Optional<Order> findWithLinesById(@Param("id") UUID id);

    @EntityGraph(attributePaths = "lines")
    Optional<Order> findByIdempotencyKey(String idempotencyKey);

    /**
     * Locks orders whose saga has not moved since {@code cutoff}. {@code SKIP LOCKED} lets several
     * instances run the timeout job without blocking each other or handling the same order twice.
     */
    @Query(value = """
            SELECT * FROM customer_order
            WHERE status IN ('PENDING', 'INVENTORY_RESERVED') AND updated_at < :cutoff
            ORDER BY updated_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Order> lockStuckOrders(@Param("cutoff") Instant cutoff, @Param("limit") int limit);
}

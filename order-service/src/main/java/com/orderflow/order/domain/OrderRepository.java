package com.orderflow.order.domain;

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
}

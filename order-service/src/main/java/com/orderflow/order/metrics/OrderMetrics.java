package com.orderflow.order.metrics;

import com.orderflow.order.domain.CancelReason;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.Instant;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Business metrics of the saga. Recorded only after the surrounding transaction commits, so a
 * listener attempt that rolls back (and is retried) is not counted twice.
 */
@Component
public class OrderMetrics {

    private final MeterRegistry registry;
    private final Counter created;
    private final Counter confirmed;

    public OrderMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.created = Counter.builder("orderflow.orders.created").description("Orders placed").register(registry);
        this.confirmed = Counter.builder("orderflow.orders.confirmed").description("Orders confirmed").register(registry);
    }

    public void orderCreated() {
        afterCommit(created::increment);
    }

    public void orderConfirmed(Instant createdAt) {
        afterCommit(() -> {
            confirmed.increment();
            sagaDuration("CONFIRMED").record(Duration.between(createdAt, Instant.now()));
        });
    }

    public void orderCancelled(CancelReason reason, Instant createdAt) {
        afterCommit(() -> {
            Counter.builder("orderflow.orders.cancelled").description("Orders cancelled, by reason")
                    .tag("reason", reason.name()).register(registry).increment();
            sagaDuration("CANCELLED").record(Duration.between(createdAt, Instant.now()));
        });
    }

    private Timer sagaDuration(String outcome) {
        return Timer.builder("orderflow.saga.duration")
                .description("Time from order creation to the end of its saga")
                .tag("outcome", outcome)
                .publishPercentileHistogram()
                .register(registry);
    }

    private static void afterCommit(Runnable action) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }
}

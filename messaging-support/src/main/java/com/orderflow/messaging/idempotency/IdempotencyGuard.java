package com.orderflow.messaging.idempotency;

import java.time.Instant;
import java.util.UUID;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * De-duplicates Kafka deliveries. Call it first, inside the listener's transaction: the marker row
 * commits together with the business change. If processing fails, the marker rolls back too and a
 * retry is processed normally.
 */
public class IdempotencyGuard {

    private final ProcessedMessageRepository repository;

    public IdempotencyGuard(ProcessedMessageRepository repository) {
        this.repository = repository;
    }

    /** Returns {@code true} the first time {@code consumer} sees {@code eventId}, {@code false} for duplicates. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean firstTime(UUID eventId, String consumer) {
        return repository.insertIfAbsent(eventId, consumer, Instant.now()) == 1;
    }
}

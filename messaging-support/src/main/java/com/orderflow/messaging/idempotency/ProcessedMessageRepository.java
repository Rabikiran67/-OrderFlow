package com.orderflow.messaging.idempotency;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProcessedMessageRepository extends JpaRepository<ProcessedMessage, ProcessedMessageId> {

    /**
     * Inserts the marker unless it already exists and returns the number of inserted rows (0 or 1).
     * {@code ON CONFLICT DO NOTHING} is used instead of catching a duplicate-key exception, because in
     * PostgreSQL a failed statement aborts the whole transaction.
     */
    @Modifying
    @Query(value = """
            INSERT INTO processed_message (event_id, consumer, processed_at)
            VALUES (:eventId, :consumer, :processedAt)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") UUID eventId, @Param("consumer") String consumer,
                       @Param("processedAt") Instant processedAt);
}

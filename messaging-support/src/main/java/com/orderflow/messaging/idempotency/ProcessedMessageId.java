package com.orderflow.messaging.idempotency;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import java.util.UUID;

@Embeddable
public record ProcessedMessageId(
        @Column(name = "event_id") UUID eventId,
        @Column(name = "consumer") String consumer) {
}

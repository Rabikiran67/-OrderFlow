package com.orderflow.notification.api;

import com.orderflow.notification.domain.NotificationStatus;
import com.orderflow.notification.domain.NotificationType;
import java.time.Instant;
import java.util.UUID;

public record NotificationResponse(UUID id, UUID orderId, NotificationType type, String recipient, String subject,
                                   String body, NotificationStatus status, Instant sentAt) {
}

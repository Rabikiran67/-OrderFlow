package com.orderflow.notification.service;

import com.orderflow.messaging.web.ResourceNotFoundException;
import com.orderflow.notification.api.NotificationResponse;
import com.orderflow.notification.domain.Notification;
import com.orderflow.notification.domain.NotificationRepository;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Read side of the notification REST API. */
@Service
@Transactional(readOnly = true)
public class NotificationQueryService {

    private final NotificationRepository notifications;

    public NotificationQueryService(NotificationRepository notifications) {
        this.notifications = notifications;
    }

    public Page<NotificationResponse> list(UUID orderId, Pageable pageable) {
        Page<Notification> page = orderId == null
                ? notifications.findAll(pageable)
                : notifications.findByOrderId(orderId, pageable);
        return page.map(NotificationQueryService::toResponse);
    }

    public NotificationResponse get(UUID id) {
        return notifications.findById(id).map(NotificationQueryService::toResponse)
                .orElseThrow(() -> new NotificationNotFoundException(id));
    }

    private static NotificationResponse toResponse(Notification n) {
        return new NotificationResponse(n.getId(), n.getOrderId(), n.getType(), n.getRecipient(), n.getSubject(),
                n.getBody(), n.getStatus(), n.getSentAt());
    }

    static class NotificationNotFoundException extends ResourceNotFoundException {

        NotificationNotFoundException(UUID id) {
            super("Notification " + id + " not found");
        }
    }
}

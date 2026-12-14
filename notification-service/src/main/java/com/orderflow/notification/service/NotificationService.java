package com.orderflow.notification.service;

import com.orderflow.events.OrderCancelled;
import com.orderflow.events.OrderConfirmed;
import com.orderflow.events.SagaMessage;
import com.orderflow.messaging.idempotency.IdempotencyGuard;
import com.orderflow.notification.domain.Notification;
import com.orderflow.notification.domain.NotificationRepository;
import com.orderflow.notification.domain.NotificationStatus;
import com.orderflow.notification.domain.NotificationType;
import jakarta.mail.MessagingException;
import jakarta.mail.internet.MimeMessage;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.mail.MailParseException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Turns order outcome events into emails.
 *
 * <p>A mail server outage throws {@code MailSendException}, which rolls back and is retried through
 * the retry topics. An address that can never work is logged as a FAILED notification instead. The
 * email is sent before the transaction commits, so a crash in between can send it twice: emails are
 * at-least-once, like the messages themselves.
 */
@Service
public class NotificationService {

    static final String CONSUMER = "notification-service";

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationRepository notifications;
    private final IdempotencyGuard idempotencyGuard;
    private final JavaMailSender mailSender;
    private final NotificationProperties properties;

    public NotificationService(NotificationRepository notifications, IdempotencyGuard idempotencyGuard,
                               JavaMailSender mailSender, NotificationProperties properties) {
        this.notifications = notifications;
        this.idempotencyGuard = idempotencyGuard;
        this.mailSender = mailSender;
        this.properties = properties;
    }

    @Transactional
    public void onOrderConfirmed(OrderConfirmed event) {
        if (isFirstDelivery(event)) {
            notify(event.orderId(), NotificationType.ORDER_CONFIRMED, event.customerEmail(),
                    EmailTemplates.confirmed(event));
        }
    }

    @Transactional
    public void onOrderCancelled(OrderCancelled event) {
        if (isFirstDelivery(event)) {
            notify(event.orderId(), NotificationType.ORDER_CANCELLED, event.customerEmail(),
                    EmailTemplates.cancelled(event));
        }
    }

    private boolean isFirstDelivery(SagaMessage event) {
        boolean first = idempotencyGuard.firstTime(event.eventId(), CONSUMER);
        if (!first) {
            log.info("Duplicate {} {} for order {} skipped", event.type(), event.eventId(), event.orderId());
        }
        return first;
    }

    private void notify(UUID orderId, NotificationType type, String recipient, EmailTemplates.Email email) {
        NotificationStatus status = NotificationStatus.SENT;
        try {
            mailSender.send(toMimeMessage(recipient, email));
            log.info("Sent {} email for order {}", type, orderId);
        } catch (MailParseException e) {
            status = NotificationStatus.FAILED;
            log.warn("Invalid recipient for order {}, email not sent: {}", orderId, e.getMessage());
        }
        notifications.save(new Notification(orderId, type, recipient, email.subject(), email.html(), status));
    }

    private MimeMessage toMimeMessage(String recipient, EmailTemplates.Email email) {
        MimeMessage message = mailSender.createMimeMessage();
        try {
            MimeMessageHelper helper = new MimeMessageHelper(message, StandardCharsets.UTF_8.name());
            helper.setFrom(properties.from());
            helper.setTo(recipient);
            helper.setSubject(email.subject());
            helper.setText(email.html(), true);
        } catch (MessagingException e) {
            throw new MailParseException(e);
        }
        return message;
    }
}

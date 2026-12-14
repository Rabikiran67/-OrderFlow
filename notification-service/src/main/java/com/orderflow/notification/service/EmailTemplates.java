package com.orderflow.notification.service;

import com.orderflow.events.OrderCancelled;
import com.orderflow.events.OrderConfirmed;
import java.util.Map;
import org.springframework.web.util.HtmlUtils;

/**
 * Builds the HTML emails. Every value inserted into the HTML is escaped, so text coming from other
 * services can never inject markup into an email.
 */
final class EmailTemplates {

    record Email(String subject, String html) {
    }

    private static final Map<String, String> CANCEL_EXPLANATIONS = Map.of(
            "OUT_OF_STOCK", "one or more items are out of stock",
            "PAYMENT_FAILED", "the payment was declined",
            "TIMEOUT", "we could not complete it in time");

    private static final String LAYOUT = """
            <!DOCTYPE html>
            <html><body style="font-family: Arial, sans-serif; color: #1f2937;">
              <h2>%s</h2>
              <p>%s</p>
              <p style="color: #6b7280; font-size: 12px;">Order reference: %s</p>
            </body></html>
            """;

    private EmailTemplates() {
    }

    static Email confirmed(OrderConfirmed event) {
        String subject = "Your order is confirmed";
        String message = "Thank you! We received your payment of " + escape(event.total().toPlainString())
                + " and your order is on its way.";
        return new Email(subject, LAYOUT.formatted(escape(subject), message, escape(event.orderId().toString())));
    }

    static Email cancelled(OrderCancelled event) {
        String explanation = CANCEL_EXPLANATIONS.getOrDefault(event.reason(), "it could not be completed");
        String subject = "PAYMENT_FAILED".equals(event.reason())
                ? "Payment declined, order cancelled"
                : "Your order was cancelled";
        String message = "Unfortunately your order was cancelled because " + escape(explanation)
                + ". You have not been charged.";
        return new Email(subject, LAYOUT.formatted(escape(subject), message, escape(event.orderId().toString())));
    }

    private static String escape(String value) {
        return HtmlUtils.htmlEscape(value);
    }
}

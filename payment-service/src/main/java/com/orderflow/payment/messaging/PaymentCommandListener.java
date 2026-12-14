package com.orderflow.payment.messaging;

import com.orderflow.events.ProcessPaymentCommand;
import com.orderflow.events.RefundPaymentCommand;
import com.orderflow.events.Topics;
import com.orderflow.messaging.kafka.NonRetryableMessageException;
import com.orderflow.payment.service.PaymentService;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Entry point for the saga's payment commands; the type header selects the handler method. */
@Component
@KafkaListener(topics = Topics.PAYMENT_COMMANDS, groupId = "payment-service")
class PaymentCommandListener {

    private final PaymentService paymentService;

    PaymentCommandListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaHandler
    void onProcessPayment(ProcessPaymentCommand command) {
        paymentService.process(command);
    }

    @KafkaHandler
    void onRefund(RefundPaymentCommand command) {
        paymentService.refund(command);
    }

    @KafkaHandler(isDefault = true)
    void onUnexpected(Object payload) {
        throw new NonRetryableMessageException("Unexpected message on " + Topics.PAYMENT_COMMANDS + ": "
                + payload.getClass().getSimpleName());
    }
}

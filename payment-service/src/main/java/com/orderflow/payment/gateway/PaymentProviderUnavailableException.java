package com.orderflow.payment.gateway;

/** Technical failure of the payment provider (timeout, outage). Retried, unlike a declined payment. */
public class PaymentProviderUnavailableException extends RuntimeException {

    public PaymentProviderUnavailableException(String message) {
        super(message);
    }
}

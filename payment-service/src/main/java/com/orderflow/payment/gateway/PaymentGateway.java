package com.orderflow.payment.gateway;

import java.math.BigDecimal;
import java.util.UUID;

/** Port to the payment provider. A real implementation would call Stripe, Adyen, ... */
public interface PaymentGateway {

    /**
     * Charges the customer.
     *
     * @return approved or declined (business outcome, final)
     * @throws PaymentProviderUnavailableException if the provider could not be reached (worth retrying)
     */
    ChargeResult charge(UUID customerId, BigDecimal amount, String currency);

    /** Gives a completed charge back to the customer. */
    void refund(UUID customerId, BigDecimal amount, String currency);
}

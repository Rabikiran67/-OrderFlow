package com.orderflow.payment.gateway;

/** Outcome of a charge that reached the provider: approved, or declined for a business reason. */
public record ChargeResult(boolean approved, String declineReason) {

    public static ChargeResult approve() {
        return new ChargeResult(true, null);
    }

    public static ChargeResult decline(String reason) {
        return new ChargeResult(false, reason);
    }
}

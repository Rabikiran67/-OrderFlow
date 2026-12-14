package com.orderflow.payment.gateway;

import org.springframework.stereotype.Component;

/** Runtime-adjustable failure rate of the fake provider, for demonstrating retries and dead letters. */
@Component
public class ChaosSettings {

    private volatile double failureRate;

    public ChaosSettings(PaymentProperties properties) {
        setFailureRate(properties.chaos().failureRate());
    }

    public double getFailureRate() {
        return failureRate;
    }

    public void setFailureRate(double failureRate) {
        if (failureRate < 0.0 || failureRate > 1.0) {
            throw new IllegalArgumentException("failureRate must be between 0.0 and 1.0");
        }
        this.failureRate = failureRate;
    }
}

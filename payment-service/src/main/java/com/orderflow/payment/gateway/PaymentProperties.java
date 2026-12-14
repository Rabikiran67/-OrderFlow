package com.orderflow.payment.gateway;

import java.math.BigDecimal;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param maxAmount single payments above this are declined with LIMIT_EXCEEDED
 * @param chaos initial chaos settings (can be changed at runtime through the admin API)
 */
@ConfigurationProperties("orderflow.payment")
public record PaymentProperties(@DefaultValue("5000") BigDecimal maxAmount, @DefaultValue Chaos chaos) {

    /** @param failureRate probability (0.0 to 1.0) that the provider is "unavailable" for a call */
    public record Chaos(@DefaultValue("0.0") double failureRate) {
    }
}

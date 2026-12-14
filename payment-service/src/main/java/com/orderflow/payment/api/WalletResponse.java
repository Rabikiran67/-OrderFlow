package com.orderflow.payment.api;

import java.math.BigDecimal;
import java.util.UUID;

public record WalletResponse(UUID customerId, BigDecimal balance) {
}

package com.orderflow.payment.gateway;

import com.orderflow.payment.domain.CustomerWallet;
import com.orderflow.payment.domain.CustomerWalletRepository;
import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Simulated provider backed by the customer_wallet table. It runs inside the caller's transaction, so a
 * debit and the payment row are committed together.
 */
@Component
class FakePaymentGateway implements PaymentGateway {

    static final String INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS";
    static final String LIMIT_EXCEEDED = "LIMIT_EXCEEDED";
    static final String UNKNOWN_CUSTOMER = "UNKNOWN_CUSTOMER";

    private final CustomerWalletRepository wallets;
    private final ChaosSettings chaos;
    private final PaymentProperties properties;

    FakePaymentGateway(CustomerWalletRepository wallets, ChaosSettings chaos, PaymentProperties properties) {
        this.wallets = wallets;
        this.chaos = chaos;
        this.properties = properties;
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public ChargeResult charge(UUID customerId, BigDecimal amount, String currency) {
        if (ThreadLocalRandom.current().nextDouble() < chaos.getFailureRate()) {
            throw new PaymentProviderUnavailableException("Payment provider unavailable (chaos mode)");
        }
        if (amount.compareTo(properties.maxAmount()) > 0) {
            return ChargeResult.decline(LIMIT_EXCEEDED);
        }
        CustomerWallet wallet = wallets.findById(customerId).orElse(null);
        if (wallet == null) {
            return ChargeResult.decline(UNKNOWN_CUSTOMER);
        }
        if (!wallet.canPay(amount)) {
            return ChargeResult.decline(INSUFFICIENT_FUNDS);
        }
        wallet.debit(amount);
        return ChargeResult.approve();
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void refund(UUID customerId, BigDecimal amount, String currency) {
        wallets.findById(customerId)
                .orElseThrow(() -> new IllegalStateException("No wallet for customer " + customerId))
                .credit(amount);
    }
}
